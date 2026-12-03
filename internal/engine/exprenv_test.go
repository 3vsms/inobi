package engine

import (
	"bytes"
	"log/slog"
	"slices"
	"testing"

	"github.com/expr-lang/expr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestToFloat64(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		v    any
		want float64
	}{
		{"float64", 3.14, 3.14},
		{"int", 42, 42.0},
		{"int64", int64(100), 100.0},
		{"string returns zero", "hello", 0.0},
		{"nil returns zero", nil, 0.0},
		{"bool returns zero", true, 0.0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.InDelta(t, tt.want, toFloat64(tt.v), 0.001)
		})
	}
}

func TestNamesFromOpts(t *testing.T) {
	t.Parallel()
	names := namesFromOpts(
		expr.Function("foo", func(_ ...any) (any, error) { return 0, nil }, new(func() any)),
		expr.Function("bar", func(_ ...any) (any, error) { return 0, nil }, new(func() any)),
	)
	slices.Sort(names)
	assert.Equal(t, []string{"bar", "foo"}, names)
}

func TestNamesFromOpts_Empty(t *testing.T) {
	t.Parallel()
	assert.Empty(t, namesFromOpts())
}

func TestNamesFromOpts_AllOptGroups(t *testing.T) {
	t.Parallel()
	de := &DetectionEngine{}
	groups := []struct {
		label    string
		opts     []expr.Option
		contains []string
	}{
		{"logOpts", de.logOpts(), []string{"logDebug"}},
		{"caseOpts", caseOpts(), []string{"iEqual", "iContains"}},
		{"ipOpts", ipOpts(), []string{"isValidIP", "ipInCIDRs"}},
		{"geoOpts", geoOpts(), []string{"geoDistance"}},
		{"engineOpts", de.engineOpts(), []string{"geoIP", "riskLevel"}},
		{"parseOpts", parseOpts(), []string{"parsePath", "parseURL"}},
		{"strOpts", strOpts(), []string{"strFormat", "strDist"}},
		{"kvOpts", de.kvOpts(0), []string{"kvGet", "kvSet", "kvDelete"}},
	}
	for _, g := range groups {
		t.Run(g.label, func(t *testing.T) {
			t.Parallel()
			names := namesFromOpts(g.opts...)
			assert.NotEmpty(t, names, "namesFromOpts returned nothing - expr-lang conf.Config API may have changed")
			for _, want := range g.contains {
				assert.Contains(t, names, want)
			}
		})
	}
}

func TestEnvVarNames(t *testing.T) {
	t.Parallel()
	names := envVarNames()
	assert.NotEmpty(t, names, "envVarNames returned nothing - env struct tags may have changed")

	set := make(map[string]struct{}, len(names))
	for _, n := range names {
		set[n] = struct{}{}
	}
	for _, want := range []string{"event", "events", "local", "udf", "project", "setLocal", "value"} {
		assert.Contains(t, set, want, "%q missing from envVarNames", want)
	}
}

func TestDetectionEngine_RegisteredSymbolNames_Complete(t *testing.T) {
	t.Parallel()
	de := &DetectionEngine{}
	names := de.registeredSymbolNames()

	set := make(map[string]struct{}, len(names))
	for _, n := range names {
		set[n] = struct{}{}
	}

	for _, want := range []string{
		"logDebug", "iEqual", "isValidIP", "geoDistance", "geoIP",
		"parsePath", "strFormat", "kvGet", "event", "events",
	} {
		assert.Contains(t, set, want, "%q missing from registeredSymbolNames", want)
	}
}

func TestLogOpts(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		level slog.Level
		ex    string
		want  string
	}{
		{"debug level logs", slog.LevelDebug, `logDebug("x=%v", 1)`, `level=DEBUG msg="x=1"` + "\n"},
		{"info level skips", slog.LevelInfo, `logDebug("x=%v", 1)`, ""},
		{"chains in boolean", slog.LevelDebug, `logDebug("a") && 1 > 0`, "level=DEBUG msg=a\n"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var buf bytes.Buffer
			de := &DetectionEngine{Logger: &extendedLogger{Logger: slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{
				Level: tt.level,
				ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
					if a.Key == slog.TimeKey {
						return slog.Attr{}
					}
					return a
				},
			}))}}
			prog, err := expr.Compile(tt.ex, append([]expr.Option{expr.AsBool()}, de.logOpts()...)...)
			require.NoError(t, err)
			got, err := expr.Run(prog, nil)
			require.NoError(t, err)
			assert.Equal(t, true, got)
			assert.Equal(t, tt.want, buf.String())
		})
	}
}
