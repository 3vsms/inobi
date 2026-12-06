package engine

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	dto "github.com/prometheus/client_model/go"

	"github.com/3vsms/inobi/internal/ruleset"
)

const (
	eventsProcessedTotal        = "inobi_events_processed_total"
	alertsGeneratedTotal        = "inobi_alerts_generated_total"
	alertsSuppressedTotal       = "inobi_alerts_suppressed_total"
	groupByProcessedTotal       = "inobi_group_by_groupings_processed_total"
	eventsParsingFailedTotal    = "inobi_events_parsing_failed_total"
	exprEvaluationFailedTotal   = "inobi_expr_evaluation_failed_total"
	exprNonBoolResultsTotal     = "inobi_expr_non_bool_results_total"
	eventTimeParsingFailedTotal = "inobi_event_time_parsing_failed_total"
	kvOperationsTotal           = "inobi_kv_operations_total"
	bufferMessagesDroppedTotal  = "inobi_buffer_messages_dropped_total"
	sinkConnectionFailuresTotal = "inobi_sink_connection_failures_total"
	sinkMessagesDeliveredTotal  = "inobi_sink_messages_delivered_total"
	riskInvalidEntityValueTotal = "inobi_risk_invalid_entity_value_total"
	sinkMessagesRejectedTotal   = "inobi_sink_messages_rejected_total"
	sourceLinesDroppedTotal     = "inobi_source_lines_dropped_total"
	lateEventsDroppedTotal      = "inobi_late_events_dropped_total"
	stateLargeValuesTotal       = "inobi_state_large_values_total"
	checkpointPauseSeconds      = "inobi_checkpoint_pause_seconds"
	checkpointsFailedTotal      = "inobi_checkpoints_failed_total"
)

type metrics struct {
	eventsProcessed        prometheus.Counter
	alertsGenerated        prometheus.Counter
	alertsSuppressed       prometheus.Counter
	groupByProcessed       *prometheus.CounterVec
	eventsParsingFailed    prometheus.Counter
	exprEvaluationFailed   *prometheus.CounterVec
	exprNonBoolResult      *prometheus.CounterVec
	eventTimeParsingFailed *prometheus.CounterVec
	lateEventsDropped      *prometheus.CounterVec
	kvOperations           *prometheus.CounterVec
	stateLargeValues       *prometheus.CounterVec
	checkpointPause        prometheus.Histogram
	checkpointsFailed      prometheus.Counter

	riskInvalidEntityValue *prometheus.CounterVec

	bufferMessagesDropped  *prometheus.CounterVec
	sinkConnectionFailures *prometheus.CounterVec
	sinkMessagesDelivered  *prometheus.CounterVec
	sinkMessagesRejected   *prometheus.CounterVec

	sourceLinesDropped *prometheus.CounterVec
}

func newMetrics(reg prometheus.Registerer) *metrics {
	if reg == nil {
		reg = prometheus.NewRegistry()
	}
	return &metrics{
		eventsProcessed: promauto.With(reg).NewCounter(prometheus.CounterOpts{
			Name: eventsProcessedTotal,
			Help: "Total events processed",
		}),
		alertsGenerated: promauto.With(reg).NewCounter(
			prometheus.CounterOpts{
				Name: alertsGeneratedTotal,
				Help: "Total alerts generated",
			},
		),
		alertsSuppressed: promauto.With(reg).NewCounter(
			prometheus.CounterOpts{
				Name: alertsSuppressedTotal,
				Help: "Total alerts suppressed",
			},
		),
		groupByProcessed: promauto.With(reg).NewCounterVec(
			prometheus.CounterOpts{
				Name: groupByProcessedTotal,
				Help: "Total group_by groups processed per rule",
			},
			[]string{"rule_id", "rule_type"},
		),
		eventsParsingFailed: promauto.With(reg).NewCounter(
			prometheus.CounterOpts{
				Name: eventsParsingFailedTotal,
				Help: "Total event JSON parsing failures",
			},
		),
		exprEvaluationFailed: promauto.With(reg).NewCounterVec(
			prometheus.CounterOpts{
				Name: exprEvaluationFailedTotal,
				Help: "Total expr expression execution failures per rule",
			},
			[]string{"rule_id"},
		),
		exprNonBoolResult: promauto.With(reg).NewCounterVec(
			prometheus.CounterOpts{
				Name: exprNonBoolResultsTotal,
				Help: "Total expr evaluations per rule that returned a non-bool value",
			},
			[]string{"rule_id"},
		),
		eventTimeParsingFailed: promauto.With(reg).NewCounterVec(
			prometheus.CounterOpts{
				Name: eventTimeParsingFailedTotal,
				Help: "Total event timestamp parsing failures per rule",
			},
			[]string{"rule_id", "reason"},
		),
		lateEventsDropped: promauto.With(reg).NewCounterVec(
			prometheus.CounterOpts{
				Name: lateEventsDroppedTotal,
				Help: "Total events discarded per rule because they arrived after the watermark passed their timestamp",
			},
			[]string{"rule_id"},
		),
		kvOperations: promauto.With(reg).NewCounterVec(
			prometheus.CounterOpts{
				Name: kvOperationsTotal,
				Help: "Total key-value operations",
			},
			[]string{"operation", "status"},
		),
		stateLargeValues: promauto.With(reg).NewCounterVec(
			prometheus.CounterOpts{
				Name: stateLargeValuesTotal,
				Help: "Total state values over 1 MB written to disk per rule",
			},
			[]string{"rule_id"},
		),
		checkpointPause: promauto.With(reg).NewHistogram(
			prometheus.HistogramOpts{
				Name:    checkpointPauseSeconds,
				Help:    "How long each checkpoint paused intake, under at-least-once delivery",
				Buckets: []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30},
			},
		),
		checkpointsFailed: promauto.With(reg).NewCounter(
			prometheus.CounterOpts{
				Name: checkpointsFailedTotal,
				Help: "Checkpoints that failed, under at-least-once delivery, such as while an output is failing",
			},
		),
		riskInvalidEntityValue: promauto.With(reg).NewCounterVec(
			prometheus.CounterOpts{
				Name: riskInvalidEntityValueTotal,
				Help: "Total risk entity value extractions that produced an invalid type",
			},
			[]string{"rule_id", "entity_type", "value_type"},
		),
		bufferMessagesDropped: promauto.With(reg).NewCounterVec(
			prometheus.CounterOpts{
				Name: bufferMessagesDroppedTotal,
				Help: "Total messages dropped from buffer due to overflow",
			},
			[]string{"type", "target"},
		),
		sinkConnectionFailures: promauto.With(reg).NewCounterVec(
			prometheus.CounterOpts{
				Name: sinkConnectionFailuresTotal,
				Help: "Total sink connection failures",
			},
			[]string{"type", "target"},
		),
		sinkMessagesDelivered: promauto.With(reg).NewCounterVec(
			prometheus.CounterOpts{
				Name: sinkMessagesDeliveredTotal,
				Help: "Total messages successfully delivered by sinks",
			},
			[]string{"type", "target"},
		),
		sinkMessagesRejected: promauto.With(reg).NewCounterVec(
			prometheus.CounterOpts{
				Name: sinkMessagesRejectedTotal,
				Help: "Total messages rejected by sinks (poison messages)",
			},
			[]string{"type", "target", "reason"},
		),
		sourceLinesDropped: promauto.With(reg).NewCounterVec(
			prometheus.CounterOpts{
				Name: sourceLinesDroppedTotal,
				Help: "Total input lines dropped by the source before parsing",
			},
			[]string{"type", "reason"},
		),
	}
}

func (de *DetectionEngine) serveMetrics(ctx context.Context) {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	server := &http.Server{
		Addr:              fmt.Sprintf(":%d", de.config.Metrics.Port),
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		err := server.ListenAndServe()
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			de.Logger.Error("failed to start metrics server", "error", err)
		}
	}()
	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		de.Logger.Error("failed to shutdown metrics server", "error", err)
	}
}

func getCounterValue(counter prometheus.Counter) float64 {
	dto := &dto.Metric{}
	if err := counter.Write(dto); err != nil {
		return 0
	}
	return dto.GetCounter().GetValue()
}

func sumCounterVec(vec *prometheus.CounterVec) float64 {
	ch := make(chan prometheus.Metric)
	go func() {
		vec.Collect(ch)
		close(ch)
	}()
	var sum float64
	for m := range ch {
		d := &dto.Metric{}
		if err := m.Write(d); err == nil {
			sum += d.GetCounter().GetValue()
		}
	}
	return sum
}

func ruleLabel(rid ruleset.RuleID) string {
	return strconv.Itoa(int(rid))
}
