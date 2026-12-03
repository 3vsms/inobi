package engine

import (
	"testing"
	"time"

	"github.com/3vsms/inobi/internal/config"
	"github.com/3vsms/inobi/internal/ruleset"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newTestRiskEngine(t *testing.T, rules map[ruleset.RuleID]*ruleset.Rule,
	thresholds map[string]config.RiskThresholds) (*DetectionEngine, func()) {
	t.Helper()
	cfg := config.NewTestConfig("", nil)
	cfg.Risk = &config.RiskConfig{
		Thresholds: thresholds,
		Defaults: config.RiskDefaults{
			TTL:   time.Hour,
			Decay: config.RiskDecayNone,
		},
	}
	de, err := NewDetectionEngine(cfg, rules, "")
	require.NoError(t, err)
	return de, func() { require.NoError(t, de.state.Close()) }
}

func TestRiskProcessorAlertFalseFiltered(t *testing.T) {
	t.Parallel()
	rules := map[ruleset.RuleID]*ruleset.Rule{
		1: {
			ID:    1,
			Title: "Risk Only Rule",
			Type:  ruleset.TypeEvent,
			Level: ruleset.LevelInfo,
			Alert: new(false),
			Risk: []ruleset.RiskEntry{
				{
					EntityType: "user",
					RawField:   "username",
					Score:      10,
					Field:      []string{"username"},
				},
			},
			EventDtx: &ruleset.EventDtx{
				Match: `event.action == "login"`,
			},
		},
	}

	de, cleanup := newTestRiskEngine(t, rules, nil)
	defer cleanup()

	processor := de.newRiskProcessor()
	_ = processor

	a := alert{
		Event: map[string]any{"username": "jsmith", "action": "login"},
	}

	re := de.riskEngine
	require.NotNil(t, re)

	// Manually test entity extraction
	er := de.findEngineRule(1, ruleset.TypeEvent)
	require.NotNil(t, er)
	require.Len(t, er.riskEntries, 1)
	assert.False(t, er.alertEnabled)

	val := re.extractEntityValue(a.Event, er.riskEntries[0], 1)
	assert.Equal(t, "jsmith", val)
}

func TestRiskProcessorThresholdAlert(t *testing.T) {
	t.Parallel()
	rules := map[ruleset.RuleID]*ruleset.Rule{
		1: {
			ID:    1,
			Title: "Test Rule",
			Type:  ruleset.TypeEvent,
			Level: ruleset.LevelHigh,
			Risk: []ruleset.RiskEntry{
				{
					EntityType: "user",
					RawField:   "username",
					Score:      30,
					Field:      []string{"username"},
				},
			},
			EventDtx: &ruleset.EventDtx{
				Match: `event.action == "login"`,
			},
		},
	}

	thresholds := map[string]config.RiskThresholds{
		"user": {Low: 25, Medium: 50, High: 75, Critical: 90},
	}

	de, cleanup := newTestRiskEngine(t, rules, thresholds)
	defer cleanup()

	re := de.riskEngine
	require.NotNil(t, re)

	now := time.Now()
	err := re.ledger.contribute("user", "jsmith", riskContribution{
		RuleID: 1, EntityIndex: 0, Score: 30, Scaling: 1.0,
		TTLSeconds: 3600, Decay: "none", CreatedAt: now.Unix(),
	})
	require.NoError(t, err)

	riskAlert := re.checkThreshold("user", "jsmith", now)
	require.NotNil(t, riskAlert)
	assert.Equal(t, "low", riskAlert.Event["level"])
	assert.Equal(t, "user", riskAlert.Event["entity_type"])
	assert.Equal(t, "jsmith", riskAlert.Event["entity_value"])
	score, ok := riskAlert.Event["total_score"].(float64)
	require.True(t, ok)
	assert.InDelta(t, 30.0, score, 0.01)
}

func TestRiskThresholdDedup(t *testing.T) {
	t.Parallel()
	rules := map[ruleset.RuleID]*ruleset.Rule{
		1: {ID: 1, Title: "Test Rule", Type: ruleset.TypeEvent, Level: ruleset.LevelHigh,
			Risk:     []ruleset.RiskEntry{{EntityType: "user", RawField: "username", Score: 30, Field: []string{"username"}}},
			EventDtx: &ruleset.EventDtx{Match: "true"}},
	}
	thresholds := map[string]config.RiskThresholds{
		"user": {Low: 25, Medium: 50, High: 75, Critical: 90},
	}

	de, cleanup := newTestRiskEngine(t, rules, thresholds)
	defer cleanup()
	re := de.riskEngine
	now := time.Now()

	require.NoError(t, re.ledger.contribute("user", "alice", riskContribution{
		RuleID: 1, EntityIndex: 0, Score: 30, Scaling: 1.0,
		TTLSeconds: 3600, Decay: "none", CreatedAt: now.Unix(),
	}))
	a1 := re.checkThreshold("user", "alice", now)
	require.NotNil(t, a1)
	assert.Equal(t, "low", a1.Event["level"])

	require.NoError(t, re.ledger.contribute("user", "alice", riskContribution{
		RuleID: 1, EntityIndex: 0, Score: 5, Scaling: 1.0,
		TTLSeconds: 3600, Decay: "none", CreatedAt: now.Unix() + 1,
	}))
	a2 := re.checkThreshold("user", "alice", now)
	assert.Nil(t, a2)

	require.NoError(t, re.ledger.contribute("user", "alice", riskContribution{
		RuleID: 1, EntityIndex: 0, Score: 20, Scaling: 1.0,
		TTLSeconds: 3600, Decay: "none", CreatedAt: now.Unix() + 2,
	}))
	a3 := re.checkThreshold("user", "alice", now)
	require.NotNil(t, a3)
	assert.Equal(t, "medium", a3.Event["level"])
}

func TestRiskThresholdReescalation(t *testing.T) {
	t.Parallel()
	rules := map[ruleset.RuleID]*ruleset.Rule{
		1: {ID: 1, Title: "Rule One"},
		2: {ID: 2, Title: "Rule Two"},
	}
	thresholds := map[string]config.RiskThresholds{
		"user": {Low: 25, Medium: 50, High: 75, Critical: 90},
	}

	de, cleanup := newTestRiskEngine(t, rules, thresholds)
	defer cleanup()
	re := de.riskEngine
	now := time.Now()

	require.NoError(t, re.ledger.contribute("user", "bob", riskContribution{
		RuleID: 1, EntityIndex: 0, Score: 80, Scaling: 0,
		TTLSeconds: 3600, Decay: "none", CreatedAt: now.Unix(),
	}))
	a1 := re.checkThreshold("user", "bob", now)
	require.NotNil(t, a1)
	assert.Equal(t, "high", a1.Event["level"])

	require.NoError(t, re.ledger.contribute("user", "bob", riskContribution{
		RuleID: 1, EntityIndex: 0, Score: 30, Scaling: 0,
		TTLSeconds: 3600, Decay: "none", CreatedAt: now.Unix() + 1,
	}))
	a2 := re.checkThreshold("user", "bob", now)
	assert.Nil(t, a2, "de-escalation should not alert")

	require.NoError(t, re.ledger.contribute("user", "bob", riskContribution{
		RuleID: 2, EntityIndex: 0, Score: 25, Scaling: 0,
		TTLSeconds: 3600, Decay: "none", CreatedAt: now.Unix() + 2,
	}))
	a3 := re.checkThreshold("user", "bob", now)
	require.NotNil(t, a3, "re-escalation past de-escalated level should alert")
	assert.Equal(t, "medium", a3.Event["level"])

	require.NoError(t, re.ledger.contribute("user", "bob", riskContribution{
		RuleID: 2, EntityIndex: 0, Score: 26, Scaling: 0,
		TTLSeconds: 3600, Decay: "none", CreatedAt: now.Unix() + 3,
	}))
	a4 := re.checkThreshold("user", "bob", now)
	assert.Nil(t, a4, "same level should not re-alert")
}

func TestRiskProcessorNormalize(t *testing.T) {
	t.Parallel()
	rules := map[ruleset.RuleID]*ruleset.Rule{
		1: {
			ID:    1,
			Title: "Normalize Test",
			Type:  ruleset.TypeEvent,
			Level: ruleset.LevelInfo,
			Risk: []ruleset.RiskEntry{
				{
					EntityType: "device",
					RawField:   "hostname",
					Score:      10,
					Normalize:  `lower(value)`,
					Field:      []string{"hostname"},
				},
			},
			EventDtx: &ruleset.EventDtx{
				Match: "true",
			},
		},
	}

	de, cleanup := newTestRiskEngine(t, rules, nil)
	defer cleanup()

	er := de.findEngineRule(1, ruleset.TypeEvent)
	require.NotNil(t, er)
	require.NotNil(t, er.riskEntries[0].normalize)

	val := de.riskEngine.extractEntityValue(
		map[string]any{"hostname": "WORKSTATION01"},
		er.riskEntries[0],
		1,
	)
	assert.Equal(t, "workstation01", val)
}

func TestRiskProcessorNoThresholdCrossing(t *testing.T) {
	t.Parallel()
	rules := map[ruleset.RuleID]*ruleset.Rule{
		1: {ID: 1, Title: "Test Rule"},
	}

	thresholds := map[string]config.RiskThresholds{
		"user": {Low: 25, Medium: 50, High: 75, Critical: 90},
	}

	de, cleanup := newTestRiskEngine(t, rules, thresholds)
	defer cleanup()

	re := de.riskEngine
	now := time.Now()

	err := re.ledger.contribute("user", "lowrisk", riskContribution{
		RuleID: 1, EntityIndex: 0, Score: 10, Scaling: 1.0,
		TTLSeconds: 3600, Decay: "none", CreatedAt: now.Unix(),
	})
	require.NoError(t, err)

	riskAlert := re.checkThreshold("user", "lowrisk", now)
	assert.Nil(t, riskAlert)
}

func TestSinkMessageTypes(t *testing.T) {
	t.Parallel()
	alertMsg := sinkMessage{
		Type:  config.EventTypeAlerts,
		Alert: &alert{Timestamp: "2024-01-01T00:00:00Z"},
	}
	riskMsg := sinkMessage{
		Type: config.EventTypeRiskEvents,
		RiskEvent: &riskEvent{
			Timestamp:   "2024-01-01T00:00:00Z",
			Type:        "risk_contribution",
			RuleID:      1,
			EntityType:  "user",
			EntityValue: "jsmith",
			Score:       10,
		},
	}

	assert.Equal(t, config.EventTypeAlerts, alertMsg.Type)
	assert.NotNil(t, alertMsg.Alert)
	assert.Nil(t, alertMsg.RiskEvent)

	assert.Equal(t, config.EventTypeRiskEvents, riskMsg.Type)
	assert.Nil(t, riskMsg.Alert)
	assert.NotNil(t, riskMsg.RiskEvent)
}

func TestDetectionEngine_FindEngineRule(t *testing.T) {
	t.Parallel()

	eventRule := ruleset.Rule{
		ID:   1,
		Type: ruleset.TypeEvent,
		EventDtx: &ruleset.EventDtx{
			Match: `event.x == 1`,
		},
	}
	aggRule := ruleset.Rule{
		ID:   2,
		Type: ruleset.TypeAggregation,
		AggDtx: &ruleset.AggDtx{
			Match:       `event.x == 1`,
			Aggregation: `len(events) > 0`,
			RawGroupBy:  []string{"x"},
			GroupBy:     [][]string{{"x"}},
			Timespan:    time.Minute,
		},
	}
	compositeRule := ruleset.Rule{
		ID:   3,
		Type: ruleset.TypeComposite,
		CompositeDtx: &ruleset.CompositeDtx{
			Timespan: 10 * time.Second,
			TTL:      time.Minute,
			Parts: []ruleset.Part{
				{Name: "a", Rule: 1, GroupBy: [][]string{{"x"}}},
				{Name: "b", Rule: 2, GroupBy: [][]string{{"x"}}},
			},
		},
	}

	rules := map[ruleset.RuleID]*ruleset.Rule{
		1: &eventRule,
		2: &aggRule,
		3: &compositeRule,
	}
	de, err := newTestEngine(rules)
	require.NoError(t, err)
	defer func() { require.NoError(t, de.state.Close()) }()

	tests := []struct {
		name     string
		id       ruleset.RuleID
		ruleType ruleset.RuleType
		wantNil  bool
	}{
		{"find event rule", 1, ruleset.TypeEvent, false},
		{"find aggregation rule", 2, ruleset.TypeAggregation, false},
		{"find composite rule", 3, ruleset.TypeComposite, false},
		{"unknown event rule", 99, ruleset.TypeEvent, true},
		{"unknown composite rule", 99, ruleset.TypeComposite, true},
		{"risk type always nil", 1, ruleset.TypeRisk, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := de.findEngineRule(tt.id, tt.ruleType)
			if tt.wantNil {
				assert.Nil(t, got)
			} else {
				require.NotNil(t, got)
				assert.Equal(t, tt.id, got.id)
			}
		})
	}
}

func TestDetectionEngine_BuildRiskEntries(t *testing.T) {
	t.Parallel()
	cfg := config.NewTestConfig("", nil)
	cfg.Risk = &config.RiskConfig{
		Defaults: config.RiskDefaults{
			TTL:   2 * time.Hour,
			Decay: config.RiskDecayLinear,
		},
	}

	rule := &ruleset.Rule{
		ID:    1,
		Title: "Test",
		Type:  ruleset.TypeEvent,
		Level: ruleset.LevelInfo,
		Risk: []ruleset.RiskEntry{
			{
				EntityType: "user",
				RawField:   "username",
				Score:      20,
				Scaling:    new(0.5),
				Field:      []string{"username"},
			},
			{
				EntityType: "device",
				RawField:   "hostname",
				Score:      10,
				TTL:        30 * time.Minute,
				Decay:      ruleset.DecayNone,
				Field:      []string{"hostname"},
			},
		},
		EventDtx: &ruleset.EventDtx{Match: "true"},
	}

	de, err := NewDetectionEngine(cfg, map[ruleset.RuleID]*ruleset.Rule{1: rule}, "")
	require.NoError(t, err)
	defer func() { require.NoError(t, de.state.Close()) }()

	er := de.findEngineRule(1, ruleset.TypeEvent)
	require.NotNil(t, er)
	require.Len(t, er.riskEntries, 2)

	assert.Equal(t, "user", er.riskEntries[0].entityType)
	assert.InDelta(t, 20.0, er.riskEntries[0].score, 0.01)  //nolint:testifylint
	assert.InDelta(t, 0.5, er.riskEntries[0].scaling, 0.01) //nolint:testifylint
	assert.Equal(t, int64(7200), er.riskEntries[0].ttlSeconds)
	assert.Equal(t, "linear", er.riskEntries[0].decay)

	assert.Equal(t, "device", er.riskEntries[1].entityType)
	assert.InDelta(t, 10.0, er.riskEntries[1].score, 0.01)  //nolint:testifylint
	assert.InDelta(t, 1.0, er.riskEntries[1].scaling, 0.01) //nolint:testifylint
	assert.Equal(t, int64(1800), er.riskEntries[1].ttlSeconds)
	assert.Equal(t, "none", er.riskEntries[1].decay)
}
