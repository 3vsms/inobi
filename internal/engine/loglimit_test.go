package engine

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/3vsms/inobi/internal/config"
)

func TestLogLimiter(t *testing.T) {
	t.Parallel()
	a := logKey{msg: "a", ruleID: 1}
	b := logKey{msg: "a", ruleID: 2}
	tests := []struct {
		name        string
		steps       string
		wantAllowed string
		wantSummary []float64
	}{
		{"first logs in full", "a", "y", nil},
		{"repeats are suppressed", "aaa", "ynn", nil},
		{"flush summarises suppressed", "aaaf", "ynn", []float64{2}},
		{"no summary without suppressed", "af", "y", nil},
		{"busy intervals stay disarmed", "aafaf", "ynn", []float64{1, 1}},
		{"quiet interval re-arms", "aaffa", "yny", []float64{1}},
		{"first interval counts as busy", "afa", "yn", nil},
		{"keys are independent", "abab", "yynn", nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var buf bytes.Buffer
			logger, err := newLogger(config.LoggingConfig{Level: config.LoggingInfo, Writer: &buf})
			require.NoError(t, err)
			l := newLogLimiter(logger)

			var allowed strings.Builder
			for _, step := range tt.steps {
				switch step {
				case 'f':
					l.flush()
				default:
					k := a
					if step == 'b' {
						k = b
					}
					if l.allow(slog.LevelError, k, errors.New("boom")) {
						allowed.WriteByte('y')
					} else {
						allowed.WriteByte('n')
					}
				}
			}
			assert.Equal(t, tt.wantAllowed, allowed.String())

			var summaries []float64
			for line := range strings.Lines(buf.String()) {
				var rec map[string]any
				require.NoError(t, json.Unmarshal([]byte(line), &rec))
				assert.Equal(t, "boom", rec["sample_error"])
				summaries = append(summaries, rec["suppressed"].(float64))
			}
			assert.Equal(t, tt.wantSummary, summaries)
		})
	}
}

func TestLogLimiterNilAllows(t *testing.T) {
	t.Parallel()
	var l *logLimiter
	assert.True(t, l.allow(slog.LevelError, logKey{}, nil))
	assert.True(t, l.allow(slog.LevelError, logKey{}, nil))
}
