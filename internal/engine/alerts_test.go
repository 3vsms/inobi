package engine

import (
	"testing"
	"time"

	"github.com/3vsms/inobi/internal/ruleset"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGetTimeoutParams(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		alert       alert
		wantTimeout time.Duration
		wantEmit    bool
		wantGroup   string
		wantErr     bool
	}{
		{
			name: "event rule with timeout",
			alert: alert{
				Rule: &ruleset.Rule{
					ID:   1,
					Type: ruleset.TypeEvent,
					EventDtx: &ruleset.EventDtx{
						Timeout:        5 * time.Minute,
						TimeoutBy:      [][]string{{"src_ip"}},
						EmitSuppressed: true,
					},
				},
				Event: map[string]any{"src_ip": "10.0.0.1"},
			},
			wantTimeout: 5 * time.Minute,
			wantEmit:    true,
			wantGroup:   "10.0.0.1",
		},
		{
			name: "event rule without timeout",
			alert: alert{
				Rule: &ruleset.Rule{
					ID:   2,
					Type: ruleset.TypeEvent,
					EventDtx: &ruleset.EventDtx{
						Timeout: 0,
					},
				},
				Event: map[string]any{},
			},
			wantTimeout: 0,
		},
		{
			name: "aggregation rule with timeout",
			alert: alert{
				Rule: &ruleset.Rule{
					ID:   3,
					Type: ruleset.TypeAggregation,
					AggDtx: &ruleset.AggDtx{
						Timeout: 10 * time.Minute,
						GroupBy: [][]string{{"user"}},
					},
				},
				Event: map[string]any{"user": "alice"},
			},
			wantTimeout: 10 * time.Minute,
			wantGroup:   "alice",
		},
		{
			name: "composite rule with timeout",
			alert: alert{
				Rule: &ruleset.Rule{
					ID:   4,
					Type: ruleset.TypeComposite,
					CompositeDtx: &ruleset.CompositeDtx{
						Timeout: 15 * time.Minute,
					},
				},
				Event: map[string]any{compositeKeyField: "group1"},
			},
			wantTimeout: 15 * time.Minute,
			wantGroup:   "group1",
		},
		{
			name: "composite rule with wrong composite_key type",
			alert: alert{
				Rule: &ruleset.Rule{
					ID:   5,
					Type: ruleset.TypeComposite,
					CompositeDtx: &ruleset.CompositeDtx{
						Timeout: 5 * time.Minute,
					},
				},
				Event: map[string]any{compositeKeyField: 12345},
			},
			wantErr: true,
		},
		{
			name: "risk rule returns zero timeout",
			alert: alert{
				Rule: &ruleset.Rule{
					ID:   6,
					Type: ruleset.TypeRisk,
				},
				Event: map[string]any{},
			},
			wantTimeout: 0,
		},
		{
			name: "event rule with timeout but missing key field",
			alert: alert{
				Rule: &ruleset.Rule{
					ID:   7,
					Type: ruleset.TypeEvent,
					EventDtx: &ruleset.EventDtx{
						Timeout:   5 * time.Minute,
						TimeoutBy: [][]string{{"host"}, {"missing_field"}},
					},
				},
				Event: map[string]any{"host": "srv1"},
			},
			wantErr: true,
		},
		{
			name: "unknown rule type",
			alert: alert{
				Rule: &ruleset.Rule{
					ID:   8,
					Type: "unknown",
				},
				Event: map[string]any{},
			},
			wantErr: true,
		},
		{
			name: "aggregation emit_suppressed propagates",
			alert: alert{
				Rule: &ruleset.Rule{
					ID:   9,
					Type: ruleset.TypeAggregation,
					AggDtx: &ruleset.AggDtx{
						Timeout:        time.Minute,
						GroupBy:        [][]string{{"host"}},
						EmitSuppressed: true,
					},
				},
				Event: map[string]any{"host": "srv1"},
			},
			wantTimeout: time.Minute,
			wantEmit:    true,
		},
		{
			name: "composite emit_suppressed propagates",
			alert: alert{
				Rule: &ruleset.Rule{
					ID:   10,
					Type: ruleset.TypeComposite,
					CompositeDtx: &ruleset.CompositeDtx{
						Timeout:        2 * time.Minute,
						EmitSuppressed: true,
					},
				},
				Event: map[string]any{compositeKeyField: "key1"},
			},
			wantTimeout: 2 * time.Minute,
			wantEmit:    true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			p, err := getTimeoutParams(tt.alert)
			if tt.wantErr {
				assert.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.wantTimeout, p.timeout)
			if tt.wantTimeout != 0 {
				assert.Equal(t, tt.wantEmit, p.emitSuppressed)
				if tt.wantGroup != "" {
					assert.Equal(t, tt.wantGroup, p.group)
				}
			}
		})
	}
}

func TestGetTimeoutParams_GroupFormat(t *testing.T) {
	t.Parallel()

	a := alert{
		Rule: &ruleset.Rule{
			ID:   42,
			Type: ruleset.TypeEvent,
			EventDtx: &ruleset.EventDtx{
				Timeout:   time.Minute,
				TimeoutBy: [][]string{{"user"}, {"host"}},
			},
		},
		Event: map[string]any{"user": "alice", "host": "srv1"},
	}
	p, err := getTimeoutParams(a)
	require.NoError(t, err)
	assert.Equal(t, "alice:srv1", p.group)
}
