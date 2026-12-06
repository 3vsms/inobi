// Package engine implements the core detection engine streaming logic, event
// processing, logging, and metrics.
package engine

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/oschwald/geoip2-golang/v2"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/3vsms/inobi/internal/config"
	"github.com/3vsms/inobi/internal/litefunc"
	"github.com/3vsms/inobi/internal/ruleset"
	"github.com/3vsms/inobi/internal/scopeset"
	"github.com/3vsms/inobi/internal/state"
	"github.com/3vsms/inobi/internal/streams"
	"github.com/3vsms/inobi/internal/streams/flow"
	"github.com/3vsms/inobi/udf"
)

type DetectionEngine struct {
	matchRules           []engineRule
	compositePartsByRule map[ruleset.RuleID][]*engineRule
	compositeEngineRules map[ruleset.RuleID][]engineRule
	rules                map[ruleset.RuleID]*ruleset.Rule

	// inputQuiet reports whether a checkpointed source has nothing more to read
	inputQuiet func() bool
	// checkpointer checkpoints state with Kafka offsets under at-least-once delivery
	checkpointer *checkpointer

	scopeRouter       *scopeset.Router
	activeScopeSet    map[string]struct{}
	matchRulesByScope map[string][]engineRule

	config     config.Config
	metrics    *metrics
	metricsReg prometheus.Registerer
	state      *state.DB
	geoip      *geoip2.Reader
	udf        *udf.UDF
	liteFuncs  *litefunc.Registry
	riskEngine *riskEngine

	eventSeq atomic.Int64

	version string
	Logger  *extendedLogger
	logs    *logLimiter
}

func NewDetectionEngine(cfg config.Config, rules map[ruleset.RuleID]*ruleset.Rule, version string) (*DetectionEngine, error) {
	logger, err := newLogger(cfg.Logging)
	if err != nil {
		return nil, err
	}

	var reg prometheus.Registerer
	if cfg.Metrics.Port != 0 {
		reg = prometheus.DefaultRegisterer
	}
	metrics := newMetrics(reg)
	var geoIP *geoip2.Reader
	if cfg.GeoIP.Path != "" {
		geoIP, err = geoip2.Open(cfg.GeoIP.Path)
		if err != nil {
			return nil, fmt.Errorf("failed to open GeoIP database: %w", err)
		}
	}
	de := &DetectionEngine{
		config:     cfg,
		version:    version,
		Logger:     logger,
		logs:       newLogLimiter(logger),
		metrics:    metrics,
		metricsReg: reg,
		geoip:      geoIP,
		udf:        &udf.UDF{},
	}
	de.eventSeq.Store(time.Now().UnixNano())
	de.state, err = state.Open(state.Options{
		Dir:           cfg.State.Directory,
		InMemory:      cfg.State.InMemory,
		FlushInterval: cfg.State.FlushInterval,
		ManualCommit:  cfg.AtLeastOnce(),
		Logger:        logger.Logger,
		Operations:    metrics.kvOperations,
		LargeValues:   metrics.stateLargeValues,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to open state database: %w", err)
	}
	if cfg.Scopes.Directory != "" {
		router, err := scopeset.Load(cfg.Scopes.Directory)
		if err != nil {
			return nil, fmt.Errorf("failed to load scopes: %w", err)
		}
		de.scopeRouter = router
	}
	if cfg.Functions.Directory != "" {
		reg, err := litefunc.Load(cfg.Functions.Directory)
		if err != nil {
			return nil, err
		}
		if err := reg.ValidateConflicts(de.registeredSymbolNames()); err != nil {
			return nil, err
		}
		de.liteFuncs = reg
	}
	if err := de.loadRules(rules); err != nil {
		return nil, fmt.Errorf("failed to load rules: %w", err)
	}
	if cfg.Risk.Enabled() {
		de.riskEngine = &riskEngine{
			ledger:        &riskLedger{store: de.state.Risk()},
			alertsEnabled: cfg.Risk.AlertsEnabled(),
			thresholds:    cfg.Risk.Thresholds,
			rules:         rules,
			logger:        logger,
			metrics:       metrics,
		}
	}
	return de, nil
}

// Lifecycle separates stopping ingest from aborting delivery: once Ingest is
// cancelled the pipeline drains, and Delivery is cancelled only if draining
// outlasts the shutdown timeout.
type Lifecycle struct {
	Ingest        context.Context
	StopIngest    context.CancelFunc
	Delivery      context.Context
	AbortDelivery context.CancelFunc
	closed        chan struct{}
}

func (de *DetectionEngine) NewLifecycle(ctx context.Context) *Lifecycle {
	ingest, stopIngest := context.WithCancel(ctx)
	delivery, abortDelivery := context.WithCancel(context.WithoutCancel(ctx))
	lc := &Lifecycle{
		Ingest:        ingest,
		StopIngest:    stopIngest,
		Delivery:      delivery,
		AbortDelivery: abortDelivery,
		closed:        make(chan struct{}),
	}
	timeout := de.config.ShutdownTimeout
	if timeout <= 0 {
		timeout = config.DefaultShutdownTimeout
	}
	go func() {
		select {
		case <-ingest.Done():
		case <-lc.closed:
			return
		}
		timer := time.NewTimer(timeout)
		defer timer.Stop()
		select {
		case <-timer.C:
			de.Logger.Warn("shutdown timeout reached, abandoning undelivered output", "timeout", timeout)
			abortDelivery()
		case <-lc.closed:
		}
	}()
	return lc
}

func (lc *Lifecycle) Close() {
	close(lc.closed)
	lc.StopIngest()
	lc.AbortDelivery()
}

func (de *DetectionEngine) Run(ctx context.Context) error {
	lc := de.NewLifecycle(ctx)
	defer lc.Close()
	source, err := de.newSource(lc.Ingest)
	if err != nil {
		return err
	}
	sinks, err := de.newSinks(lc.Delivery, lc.StopIngest)
	if err != nil {
		return err
	}
	return de.RunWithSourceSinks(lc, source, sinks)
}

func (de *DetectionEngine) RunWithSourceSinks(lc *Lifecycle, source streams.Source, sinks []streams.Sink) error {
	servicesCtx, stopServices := context.WithCancel(context.WithoutCancel(lc.Ingest))
	defer stopServices()
	var services sync.WaitGroup
	de.runBackgroundServices(servicesCtx, &services)
	de.Logger.Operational("engine started", "pid", os.Getpid(), "version", de.version, "config", de.config)
	if err := de.udf.Init(servicesCtx, &services); err != nil {
		return fmt.Errorf("init call to UDF failed: %w", err)
	}
	de.logLoadedUDFs()
	de.logLoadedLiteFuncs()
	de.logLoadedRules()

	ingest, err := de.buildIngestPipeline(source)
	if err != nil {
		return err
	}
	ps, checkpoints := source.(pausableSource)
	checkpoints = checkpoints && de.checkpointer != nil
	if checkpoints {
		de.inputQuiet = ps.CaughtUp
	}
	match := de.buildMatchPipeline(ingest)
	aggregation, err := de.buildAggregationPipeline(match[routeAgg])
	if err != nil {
		return err
	}
	merged := flow.Merge(match[routeEvent], aggregation)
	nonComposite, composite := de.buildCompositePipeline(merged)
	output := flow.Merge(nonComposite, composite)
	alert := de.buildAlertPipeline(output)
	var pipeline sync.WaitGroup
	de.buildSinkPipeline(lc, &pipeline, alert, sinks)
	if checkpoints {
		go de.checkpointer.run(ps)
	}

	pipeline.Wait()
	if checkpoints {
		de.checkpointer.halt()
	}
	stopServices()
	services.Wait()
	de.Logger.Operational("engine stopped", "pid", os.Getpid())
	return de.shutdown()
}

func (de *DetectionEngine) runBackgroundServices(ctx context.Context, wg *sync.WaitGroup) {
	wg.Go(func() {
		de.state.RunGC(ctx)
	})
	wg.Go(func() {
		if de.config.Logging.Level != config.LoggingDisabled {
			de.logMetrics(ctx)
		}
	})
	wg.Go(func() {
		de.logs.run(ctx)
	})
	wg.Go(func() {
		if de.config.Metrics.Port != 0 {
			de.serveMetrics(ctx)
		}
	})
}

func (de *DetectionEngine) shutdown() error {
	var errs []error
	if err := de.state.Close(); err != nil {
		de.Logger.Error("failed to close state database", "error", err)
		errs = append(errs, err)
	}
	if de.geoip != nil {
		if err := de.geoip.Close(); err != nil {
			de.Logger.Error("failed to close GeoIP DB", "error", err)
			errs = append(errs, err)
		}
	}
	if err := de.Logger.Close(); err != nil {
		fmt.Fprintf(os.Stderr, "failed to close logger: %s", err)
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}
