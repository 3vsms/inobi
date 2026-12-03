package engine

import (
	"testing"
	"time"

	"github.com/3vsms/inobi/internal/config"
	"github.com/3vsms/inobi/internal/ruleset"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newTestRiskLedger(t *testing.T) (*riskLedger, func()) {
	t.Helper()
	de, err := newTestEngine(nil)
	require.NoError(t, err)
	return &riskLedger{store: de.state.Risk()}, func() {
		require.NoError(t, de.state.Close())
	}
}

func TestCalcEffectiveScore(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		c        riskContribution
		isLatest bool
		elapsed  int64
		want     float64
	}{
		{
			name:     "full score no decay",
			c:        riskContribution{Score: 20, Scaling: 0.1, TTLSeconds: 3600, Decay: "none"},
			isLatest: true,
			elapsed:  0,
			want:     20,
		},
		{
			name:     "scaled score no decay",
			c:        riskContribution{Score: 20, Scaling: 0.1, TTLSeconds: 3600, Decay: "none"},
			isLatest: false,
			elapsed:  0,
			want:     2, // 20 * 0.1
		},
		{
			name:     "full score linear decay halfway",
			c:        riskContribution{Score: 20, Scaling: 0.1, TTLSeconds: 100, Decay: "linear"},
			isLatest: true,
			elapsed:  50,
			want:     10, // 20 * 0.5
		},
		{
			name:     "scaled score linear decay halfway",
			c:        riskContribution{Score: 20, Scaling: 0.1, TTLSeconds: 100, Decay: "linear"},
			isLatest: false,
			elapsed:  50,
			want:     1, // 20 * 0.1 * 0.5
		},
		{
			name:     "linear decay at TTL boundary",
			c:        riskContribution{Score: 20, Scaling: 1.0, TTLSeconds: 100, Decay: "linear"},
			isLatest: true,
			elapsed:  100,
			want:     0,
		},
		{
			name:     "no decay expired",
			c:        riskContribution{Score: 20, Scaling: 1.0, TTLSeconds: 100, Decay: "none"},
			isLatest: true,
			elapsed:  100,
			want:     0,
		},
		{
			name:     "scaling 0 latest still gets full score",
			c:        riskContribution{Score: 30, Scaling: 0, TTLSeconds: 3600, Decay: "none"},
			isLatest: true,
			elapsed:  0,
			want:     30,
		},
		{
			name:     "scaling 0 not latest gets zero",
			c:        riskContribution{Score: 30, Scaling: 0, TTLSeconds: 3600, Decay: "none"},
			isLatest: false,
			elapsed:  0,
			want:     0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			now := time.Now()
			tt.c.CreatedAt = now.Unix() - tt.elapsed
			got := calcEffectiveScore(tt.c, tt.isLatest, now)
			assert.InDelta(t, tt.want, got, 0.01)
		})
	}
}

func TestRiskLedgerContributeAndScore(t *testing.T) {
	t.Parallel()
	rl, cleanup := newTestRiskLedger(t)
	defer cleanup()

	rules := map[ruleset.RuleID]*ruleset.Rule{
		1: {ID: 1, Title: "Rule One"},
		2: {ID: 2, Title: "Rule Two"},
	}

	now := time.Now()

	// First contribution
	err := rl.contribute("user", "jsmith", riskContribution{
		RuleID: 1, EntityIndex: 0, Score: 20, Scaling: 1.0,
		TTLSeconds: 3600, Decay: "none", CreatedAt: now.Unix(),
	})
	require.NoError(t, err)

	result, err := rl.score("user", "jsmith", rules)
	require.NoError(t, err)
	assert.InDelta(t, 20.0, result.Total, 0.01)
	assert.Len(t, result.Contributions, 1)
	assert.Equal(t, "Rule One", result.Contributions[0].RuleTitle)

	// Second contribution from different rule
	err = rl.contribute("user", "jsmith", riskContribution{
		RuleID: 2, EntityIndex: 0, Score: 15, Scaling: 1.0,
		TTLSeconds: 3600, Decay: "none", CreatedAt: now.Unix(),
	})
	require.NoError(t, err)

	result, err = rl.score("user", "jsmith", rules)
	require.NoError(t, err)
	assert.InDelta(t, 35.0, result.Total, 0.01)
	assert.Len(t, result.Contributions, 2)
}

func TestRiskLedgerScalingSameTimestamp(t *testing.T) {
	t.Parallel()
	rl, cleanup := newTestRiskLedger(t)
	defer cleanup()

	rules := map[ruleset.RuleID]*ruleset.Rule{
		1: {ID: 1, Title: "Test Rule"},
	}

	now := time.Now()
	ts := now.Unix()

	for range 5 {
		err := rl.contribute("user", "alice", riskContribution{
			RuleID: 1, EntityIndex: 0, Score: 10, Scaling: 0.1,
			TTLSeconds: 3600, Decay: "none", CreatedAt: ts,
		})
		require.NoError(t, err)
	}

	result, err := rl.score("user", "alice", rules)
	require.NoError(t, err)

	// Only one entry should get full score
	assert.InDelta(t, 14.0, result.Total, 0.01)
	assert.Len(t, result.Contributions, 5)
}

//nolint:dupl
func TestRiskLedgerScaling(t *testing.T) {
	t.Parallel()
	rl, cleanup := newTestRiskLedger(t)
	defer cleanup()

	rules := map[ruleset.RuleID]*ruleset.Rule{
		1: {ID: 1, Title: "Test Rule"},
	}

	now := time.Now()

	// First contribution at full score
	err := rl.contribute("user", "alice", riskContribution{
		RuleID: 1, EntityIndex: 0, Score: 20, Scaling: 0.1,
		TTLSeconds: 3600, Decay: "none", CreatedAt: now.Unix() - 10,
	})
	require.NoError(t, err)

	// Second contribution
	err = rl.contribute("user", "alice", riskContribution{
		RuleID: 1, EntityIndex: 0, Score: 20, Scaling: 0.1,
		TTLSeconds: 3600, Decay: "none", CreatedAt: now.Unix(),
	})
	require.NoError(t, err)

	result, err := rl.score("user", "alice", rules)
	require.NoError(t, err)

	// Latest gets full 20
	assert.InDelta(t, 22.0, result.Total, 0.01)
	assert.Len(t, result.Contributions, 2)
}

//nolint:dupl
func TestRiskLedgerDedup(t *testing.T) {
	t.Parallel()
	rl, cleanup := newTestRiskLedger(t)
	defer cleanup()

	rules := map[ruleset.RuleID]*ruleset.Rule{
		1: {ID: 1, Title: "Test Rule"},
	}

	now := time.Now()

	// First contribution
	err := rl.contribute("user", "bob", riskContribution{
		RuleID: 1, EntityIndex: 0, Score: 25, Scaling: 0,
		TTLSeconds: 3600, Decay: "none", CreatedAt: now.Unix() - 10,
	})
	require.NoError(t, err)

	// Second contribution with scaling=0
	err = rl.contribute("user", "bob", riskContribution{
		RuleID: 1, EntityIndex: 0, Score: 25, Scaling: 0,
		TTLSeconds: 3600, Decay: "none", CreatedAt: now.Unix(),
	})
	require.NoError(t, err)

	result, err := rl.score("user", "bob", rules)
	require.NoError(t, err)
	assert.InDelta(t, 25.0, result.Total, 0.01)
	assert.Len(t, result.Contributions, 1)
}

func TestRiskLedgerExpiry(t *testing.T) {
	t.Parallel()
	rl, cleanup := newTestRiskLedger(t)
	defer cleanup()

	rules := map[ruleset.RuleID]*ruleset.Rule{
		1: {ID: 1, Title: "Test Rule"},
	}

	now := time.Now()

	// Contribution that's already expired
	err := rl.contribute("user", "expired", riskContribution{
		RuleID: 1, EntityIndex: 0, Score: 50, Scaling: 1.0,
		TTLSeconds: 60, Decay: "none", CreatedAt: now.Unix() - 120,
	})
	require.NoError(t, err)

	result, err := rl.score("user", "expired", rules)
	require.NoError(t, err)
	assert.InDelta(t, 0.0, result.Total, 0.01)
	assert.Empty(t, result.Contributions)
}

func TestResolveLevel(t *testing.T) {
	t.Parallel()
	thresholds := config.RiskThresholds{
		Low:      25,
		Medium:   50,
		High:     75,
		Critical: 90,
	}

	tests := []struct {
		score float64
		want  string
	}{
		{0, ""},
		{10, ""},
		{24.9, ""},
		{25, "low"},
		{49, "low"},
		{50, "medium"},
		{74.9, "medium"},
		{75, "high"},
		{89.9, "high"},
		{90, "critical"},
		{100, "critical"},
	}

	for _, tt := range tests {
		t.Run("", func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, resolveLevel(tt.score, thresholds))
		})
	}
}

func TestResolveLevelAlertLevel(t *testing.T) {
	t.Parallel()
	thresholds := config.RiskThresholds{
		Low:        25,
		Medium:     50,
		High:       75,
		Critical:   90,
		AlertLevel: "medium",
	}

	tests := []struct {
		score     float64
		wantRaw   string
		wantAlert string
	}{
		{24.9, "", ""},
		{25, "low", ""},
		{49, "low", ""},
		{50, "medium", "medium"},
		{75, "high", "high"},
		{90, "critical", "critical"},
	}

	for _, tt := range tests {
		t.Run("", func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.wantRaw, resolveLevelRaw(tt.score, thresholds))
			assert.Equal(t, tt.wantAlert, resolveLevel(tt.score, thresholds))
		})
	}
}

func TestRiskLedgerMultipleEntityTypes(t *testing.T) {
	t.Parallel()
	rl, cleanup := newTestRiskLedger(t)
	defer cleanup()

	rules := map[ruleset.RuleID]*ruleset.Rule{
		1: {ID: 1, Title: "Test Rule"},
	}

	now := time.Now()

	// Same rule contributes to different entity types
	err := rl.contribute("user", "jsmith", riskContribution{
		RuleID: 1, EntityIndex: 0, Score: 30, Scaling: 1.0,
		TTLSeconds: 3600, Decay: "none", CreatedAt: now.Unix(),
	})
	require.NoError(t, err)

	err = rl.contribute("device", "10.0.0.1", riskContribution{
		RuleID: 1, EntityIndex: 1, Score: 10, Scaling: 1.0,
		TTLSeconds: 3600, Decay: "none", CreatedAt: now.Unix(),
	})
	require.NoError(t, err)

	userResult, err := rl.score("user", "jsmith", rules)
	require.NoError(t, err)
	assert.InDelta(t, 30.0, userResult.Total, 0.01)

	deviceResult, err := rl.score("device", "10.0.0.1", rules)
	require.NoError(t, err)
	assert.InDelta(t, 10.0, deviceResult.Total, 0.01)
}

func TestRiskLedgerLinearDecay(t *testing.T) {
	t.Parallel()
	rl, cleanup := newTestRiskLedger(t)
	defer cleanup()

	rules := map[ruleset.RuleID]*ruleset.Rule{
		1: {ID: 1, Title: "Test Rule"},
	}

	now := time.Now()

	// Contribution with linear decay
	err := rl.contribute("user", "decay_test", riskContribution{
		RuleID: 1, EntityIndex: 0, Score: 40, Scaling: 1.0,
		TTLSeconds: 100, Decay: "linear", CreatedAt: now.Unix() - 25,
	})
	require.NoError(t, err)

	result, err := rl.score("user", "decay_test", rules)
	require.NoError(t, err)

	// 40 * (1 - 25/100) = 40 * 0.75 = 30
	assert.InDelta(t, 30.0, result.Total, 1.0)
}

func TestRiskLedgerContributionCap(t *testing.T) {
	t.Parallel()
	rl, cleanup := newTestRiskLedger(t)
	defer cleanup()

	rules := map[ruleset.RuleID]*ruleset.Rule{
		1: {ID: 1, Title: "Test Rule"},
	}

	now := time.Now()

	// Add 15 contributions from the same rule, only 10 should be retained
	for i := range 15 {
		err := rl.contribute("user", "bruteforce", riskContribution{
			RuleID: 1, EntityIndex: 0, Score: 10, Scaling: 1.0,
			TTLSeconds: 3600, Decay: "none", CreatedAt: now.Unix() + int64(i),
		})
		require.NoError(t, err)
	}

	result, err := rl.score("user", "bruteforce", rules)
	require.NoError(t, err)
	assert.Len(t, result.Contributions, maxContribsPerGroup)

	assert.InDelta(t, 100.0, result.Total, 0.01)

	for _, c := range result.Contributions {
		assert.GreaterOrEqual(t, c.CreatedAt.Unix(), now.Unix()+5)
	}
}

func TestRiskLedgerCapDoesNotAffectOtherGroups(t *testing.T) {
	t.Parallel()
	rl, cleanup := newTestRiskLedger(t)
	defer cleanup()

	rules := map[ruleset.RuleID]*ruleset.Rule{
		1: {ID: 1, Title: "Rule One"},
		2: {ID: 2, Title: "Rule Two"},
	}

	now := time.Now()

	for i := range 12 {
		err := rl.contribute("user", "mixed", riskContribution{
			RuleID: 1, EntityIndex: 0, Score: 5, Scaling: 1.0,
			TTLSeconds: 3600, Decay: "none", CreatedAt: now.Unix() + int64(i),
		})
		require.NoError(t, err)
	}

	err := rl.contribute("user", "mixed", riskContribution{
		RuleID: 2, EntityIndex: 0, Score: 20, Scaling: 1.0,
		TTLSeconds: 3600, Decay: "none", CreatedAt: now.Unix(),
	})
	require.NoError(t, err)

	result, err := rl.score("user", "mixed", rules)
	require.NoError(t, err)

	assert.Len(t, result.Contributions, 11)
}
