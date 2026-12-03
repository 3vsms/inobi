package engine

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/3vsms/inobi/internal/config"
	"github.com/3vsms/inobi/udf"
)

const (
	// levelOperational sets a custom level above slog.LevelError (8).
	levelOperational = slog.Level(12)
)

type extendedLogger struct {
	*slog.Logger

	file *os.File
}

func (el *extendedLogger) Close() error {
	if el.file != nil {
		return el.file.Close()
	}
	return nil
}

// Logged regardless of configured logging level (unless LoggingDisabled).
func (el *extendedLogger) Operational(msg string, args ...any) {
	el.Log(context.Background(), levelOperational, msg, args...)
}

func newLogger(lc config.LoggingConfig) (*extendedLogger, error) {
	var level slog.Level
	switch lc.Level {
	case config.LoggingDebug:
		level = slog.LevelDebug
	case config.LoggingInfo:
		level = slog.LevelInfo
	case config.LoggingWarn:
		level = slog.LevelWarn
	case config.LoggingError:
		level = slog.LevelError
	case config.LoggingDisabled:
		level = slog.Level(100)
	default:
		return nil, fmt.Errorf("unknown logging level: %s", lc.Level)
	}
	// Replace level text for the custom LevelOperational
	opts := &slog.HandlerOptions{
		Level: level,
		ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
			if a.Key == slog.LevelKey {
				if levelValue, ok := a.Value.Any().(slog.Level); ok {
					if levelValue == levelOperational {
						a.Value = slog.StringValue("OPERATIONAL")
					}
				}
			}
			return a
		},
	}
	if lc.Writer != nil {
		return &extendedLogger{slog.New(slog.NewJSONHandler(lc.Writer, opts)), nil}, nil
	}
	switch lc.Type {
	case config.LoggingFile:
		file, err := os.OpenFile(lc.Path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
		if err != nil {
			return nil, fmt.Errorf("failed to initialize logger: %w", err)
		}
		return &extendedLogger{slog.New(slog.NewJSONHandler(file, opts)), file}, nil
	case config.LoggingStdout:
		return &extendedLogger{slog.New(slog.NewJSONHandler(os.Stdout, opts)), nil}, nil
	}
	return nil, fmt.Errorf("failed to initialize logger: invalid type: %v", lc.Type)
}

func (de *DetectionEngine) logLoadedUDFs() {
	t := reflect.TypeFor[*udf.UDF]()
	names := make([]string, 0, t.NumMethod())
	for m := range t.Methods() {
		if m.Name != "Init" {
			names = append(names, m.Name)
		}
	}
	slices.Sort(names)
	de.Logger.Operational("udfs loaded", "count", len(names), "functions", names)
	for _, name := range names {
		m, _ := t.MethodByName(name)
		de.Logger.Debug("loaded udf", "signature", udfSignature(m))
	}
}

func udfSignature(m reflect.Method) string {
	mt := m.Type
	ins := make([]reflect.Type, mt.NumIn()-1) // skip receiver
	for i := range ins {
		ins[i] = mt.In(i + 1)
	}
	outs := make([]reflect.Type, mt.NumOut())
	for i := range outs {
		outs[i] = mt.Out(i)
	}
	sig := reflect.FuncOf(ins, outs, mt.IsVariadic()).String()
	return "udf." + m.Name + strings.TrimPrefix(sig, "func")
}

func (de *DetectionEngine) logLoadedLiteFuncs() {
	if de.liteFuncs == nil {
		return
	}
	names := de.liteFuncs.Names()
	de.Logger.Operational("lite functions loaded", "count", len(names), "functions", de.liteFuncs.Summary())
}

func (de *DetectionEngine) logLoadedRules() {
	count := len(de.rules)
	rids := slices.Sorted(maps.Keys(de.rules))
	de.Logger.Operational("rules loaded", "count", count, "rule_ids", rids)
	for _, rid := range rids {
		rule := de.rules[rid]
		de.Logger.Info("loaded rule",
			"id", rid,
			"title", rule.Title,
			"type", rule.Type,
			"status", rule.Status,
			"file", rule.File,
		)
	}
}

func (de *DetectionEngine) logMetrics(ctx context.Context) {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			de.logMetricsSummary()
		case <-ctx.Done():
			return
		}
	}
}

func (de *DetectionEngine) logMetricsSummary() {
	de.Logger.Operational("metrics_summary",
		eventsProcessedTotal, getCounterValue(de.metrics.eventsProcessed),
		alertsGeneratedTotal, getCounterValue(de.metrics.alertsGenerated),
		alertsSuppressedTotal, getCounterValue(de.metrics.alertsSuppressed),
		eventsParsingFailedTotal, getCounterValue(de.metrics.eventsParsingFailed),
		exprEvaluationFailedTotal, sumCounterVec(de.metrics.exprEvaluationFailed),
		exprNonBoolResultsTotal, sumCounterVec(de.metrics.exprNonBoolResult),
	)
}
