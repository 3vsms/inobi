package engine

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/3vsms/inobi/internal/config"
	"github.com/3vsms/inobi/internal/litefunc"
	"github.com/3vsms/inobi/internal/ruleset"
	"github.com/3vsms/inobi/internal/scopeset"
	"github.com/3vsms/inobi/internal/state"
	"github.com/expr-lang/expr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func writeScopeFile(t *testing.T, dir, name, content string) {
	t.Helper()
	err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600)
	require.NoError(t, err)
}

func TestDetectionEngine_ValidateRuleScopes(t *testing.T) {
	t.Parallel()

	scopeDir := t.TempDir()
	writeScopeFile(t, scopeDir, "scopes.yaml", `
scopes:
  - name: windows
    field: source
    equals: windows
`)
	router, err := scopeset.Load(scopeDir)
	require.NoError(t, err)

	tests := []struct {
		name    string
		rule    *ruleset.Rule
		wantErr bool
	}{
		{
			name: "valid scope",
			rule: &ruleset.Rule{
				ID:     1,
				File:   "test.yml",
				Scopes: []string{"windows"},
			},
		},
		{
			name: "unknown scope",
			rule: &ruleset.Rule{
				ID:     2,
				File:   "test.yml",
				Scopes: []string{"macos"},
			},
			wantErr: true,
		},
		{
			name: "no scopes defined",
			rule: &ruleset.Rule{
				ID:   3,
				File: "test.yml",
			},
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			de := &DetectionEngine{scopeRouter: router}
			err := de.validateRuleScopes(tt.rule)
			if tt.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestDetectionEngine_BuildRuleScopeMaps(t *testing.T) {
	t.Parallel()

	scopeDir := t.TempDir()
	writeScopeFile(t, scopeDir, "scopes.yaml", `
scopes:
  - name: windows
    field: source
    equals: windows
  - name: linux
    field: source
    equals: linux
`)

	rules := map[ruleset.RuleID]*ruleset.Rule{
		1: {
			ID:     1,
			Type:   ruleset.TypeEvent,
			Scopes: []string{"windows"},
			EventDtx: &ruleset.EventDtx{
				Match: `event.x == 1`,
			},
		},
		2: {
			ID:     2,
			Type:   ruleset.TypeEvent,
			Scopes: []string{"windows", "linux"},
			EventDtx: &ruleset.EventDtx{
				Match: `event.x == 2`,
			},
		},
	}

	cfg := config.NewTestConfig("", nil)
	cfg.Scopes.Directory = scopeDir
	de, err := NewDetectionEngine(cfg, rules, "")
	require.NoError(t, err)
	defer func() { require.NoError(t, de.state.Close()) }()

	assert.Contains(t, de.matchRulesByScope, "windows")
	assert.Contains(t, de.matchRulesByScope, "linux")
	assert.Len(t, de.matchRulesByScope["windows"], 2)
	assert.Len(t, de.matchRulesByScope["linux"], 1)

	assert.Contains(t, de.activeScopeSet, "windows")
	assert.Contains(t, de.activeScopeSet, "linux")
}

func TestDetectionEngine_BuildRuleScopeMaps_NoRouter(t *testing.T) {
	t.Parallel()
	de := &DetectionEngine{
		matchRules: []engineRule{
			{id: 1, scopes: []string{"a"}},
		},
	}
	de.buildRuleScopeMaps()
	assert.Nil(t, de.matchRulesByScope)
}

func TestDetectionEngine_BuildCompositeRules(t *testing.T) {
	t.Parallel()

	de, err := newTestEngine(nil)
	require.NoError(t, err)
	defer func() { require.NoError(t, de.state.Close()) }()

	tests := []struct {
		name      string
		rule      *ruleset.Rule
		wantParts int
	}{
		{
			name: "two parts",
			rule: &ruleset.Rule{
				ID:   10,
				Type: ruleset.TypeComposite,
				CompositeDtx: &ruleset.CompositeDtx{
					Timespan: 10 * time.Second,
					TTL:      time.Minute,
					Parts: []ruleset.Part{
						{Name: "a", GroupBy: [][]string{{"user"}}},
						{Name: "b", GroupBy: [][]string{{"user"}}},
					},
				},
			},
			wantParts: 2,
		},
		{
			name: "three parts with ordering",
			rule: &ruleset.Rule{
				ID:   11,
				Type: ruleset.TypeComposite,
				CompositeDtx: &ruleset.CompositeDtx{
					Timespan: 30 * time.Second,
					TTL:      2 * time.Minute,
					Ordered:  true,
					Parts: []ruleset.Part{
						{Name: "step1", GroupBy: [][]string{{"ip"}}},
						{Name: "step2", GroupBy: [][]string{{"ip"}}},
						{Name: "step3", GroupBy: [][]string{{"ip"}}},
					},
				},
			},
			wantParts: 3,
		},
		{
			name: "parts with event time",
			rule: &ruleset.Rule{
				ID:   12,
				Type: ruleset.TypeComposite,
				CompositeDtx: &ruleset.CompositeDtx{
					Timespan:        10 * time.Second,
					TTL:             time.Minute,
					AllowedLateness: 5 * time.Second,
					Parts: []ruleset.Part{
						{
							Name:    "a",
							GroupBy: [][]string{{"user"}},
							EventTime: &ruleset.CompositeEventTime{
								Field:  []string{"ts"},
								Layout: time.RFC3339,
							},
						},
						{
							Name:    "b",
							GroupBy: [][]string{{"user"}},
						},
					},
				},
			},
			wantParts: 2,
		},
		{
			name: "parts with store fields",
			rule: &ruleset.Rule{
				ID:   13,
				Type: ruleset.TypeComposite,
				CompositeDtx: &ruleset.CompositeDtx{
					Timespan: 10 * time.Second,
					TTL:      time.Minute,
					Parts: []ruleset.Part{
						{Name: "a", GroupBy: [][]string{{"user"}}, Store: [][]string{{"action"}, {"src", "ip"}}},
						{Name: "b", GroupBy: [][]string{{"user"}}},
					},
				},
			},
			wantParts: 2,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ers, err := de.buildCompositeRules(tt.rule)
			require.NoError(t, err)
			assert.Len(t, ers, tt.wantParts)

			for i, er := range ers {
				assert.Equal(t, tt.rule.ID, er.id)
				assert.Equal(t, ruleset.RuleType("composite"), er.ruleType)
				assert.Equal(t, i, er.partIdx)
				assert.Equal(t, tt.wantParts, er.partCount)
				assert.Equal(t, tt.rule.CompositeDtx.Ordered, er.ordered)
				assert.Equal(t, tt.rule.CompositeDtx.Timespan, er.timespan)
				assert.Equal(t, tt.rule.CompositeDtx.TTL, er.ttl)
			}

			if et := tt.rule.CompositeDtx.Parts[0].EventTime; et != nil {
				require.NotNil(t, ers[0].eventTime)
				assert.Equal(t, et.Field, ers[0].eventTime.field)
				assert.Equal(t, tt.rule.CompositeDtx.AllowedLateness, ers[0].eventTime.allowedLateness)
			}

			if store := tt.rule.CompositeDtx.Parts[0].Store; len(store) > 0 {
				assert.Equal(t, store, ers[0].store)
			}
		})
	}
}

func TestDetectionEngine_CompileAggregation(t *testing.T) {
	t.Parallel()

	de, err := newTestEngine(nil)
	require.NoError(t, err)
	defer func() { require.NoError(t, de.state.Close()) }()

	tests := []struct {
		name    string
		raw     string
		events  []map[string]any
		want    bool
		wantErr bool
	}{
		{
			name:   "valid expression evaluates true",
			raw:    `len(events) >= 3`,
			events: []map[string]any{{}, {}, {}},
			want:   true,
		},
		{
			name:   "valid expression evaluates false",
			raw:    `len(events) >= 5`,
			events: []map[string]any{{}, {}},
			want:   false,
		},
		{
			name:    "invalid expression fails compilation",
			raw:     `invalid syntax !!!`,
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			prog, err := de.compileAggregation(tt.raw)
			if tt.wantErr {
				assert.Error(t, err)
				return
			}
			require.NoError(t, err)

			env := aggregationEnv{Events: tt.events}
			result, err := expr.Run(prog, env)
			require.NoError(t, err)
			assert.Equal(t, tt.want, result)
		})
	}
}

func loadLiteFuncs(t *testing.T, yaml string) *litefunc.Registry {
	t.Helper()
	reg, err := litefunc.LoadBytes([]byte(yaml))
	require.NoError(t, err)
	return reg
}

func TestLiteFunc_WrongEnvironmentFailsCompile(t *testing.T) {
	t.Parallel()
	reg := loadLiteFuncs(t, `
matchOnly:
    args: [x]
    environments: [match]
    expr: 'x == "test"'
`)
	cfg := config.NewTestConfig("", nil)
	rules := map[ruleset.RuleID]*ruleset.Rule{
		1: {
			ID:   1,
			Type: ruleset.TypeEvent,
			EventDtx: &ruleset.EventDtx{
				Match:    `true`,
				ExtMatch: []string{`matchOnly(event.field)`},
			},
		},
	}

	de := &DetectionEngine{config: cfg, liteFuncs: reg}
	st, err := state.Open(state.Options{InMemory: true})
	require.NoError(t, err)
	de.state = st
	defer func() { require.NoError(t, st.Close()) }()

	err = de.loadRules(rules)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "matchOnly")
}

func TestLiteFunc_ValidateRulesWithLiteFuncs(t *testing.T) {
	t.Parallel()
	reg := loadLiteFuncs(t, `
isService:
    args: [name]
    environments: [match]
    expr: 'name startsWith "svc-"'
`)
	rules := map[ruleset.RuleID]*ruleset.Rule{
		1: {
			ID:   1,
			Type: ruleset.TypeEvent,
			EventDtx: &ruleset.EventDtx{
				Match: `isService(event.name)`,
			},
		},
	}
	assert.NoError(t, ValidateRules(rules, reg))
}

func TestLiteFunc_ValidateRulesNilRegistry(t *testing.T) {
	t.Parallel()
	rules := map[ruleset.RuleID]*ruleset.Rule{
		1: {
			ID:   1,
			Type: ruleset.TypeEvent,
			EventDtx: &ruleset.EventDtx{
				Match: `event.field == "test"`,
			},
		},
	}
	assert.NoError(t, ValidateRules(rules, nil))
}

func TestLiteFunc_ConflictDetection(t *testing.T) {
	t.Parallel()
	de := &DetectionEngine{}

	t.Run("custom function conflict", func(t *testing.T) {
		t.Parallel()
		reg := loadLiteFuncs(t, `
isPrivateIP:
    args: [ip]
    environments: [match]
    expr: 'ip startsWith "10."'
`)
		err := reg.ValidateConflicts(de.registeredSymbolNames())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "isPrivateIP")
	})

	t.Run("env variable conflict", func(t *testing.T) {
		t.Parallel()
		reg := loadLiteFuncs(t, `
event:
    args: [x]
    environments: [match]
    expr: 'x == "test"'
`)
		err := reg.ValidateConflicts(de.registeredSymbolNames())
		require.Error(t, err)
		assert.Contains(t, err.Error(), `"event" conflicts`)
	})

	t.Run("no conflict", func(t *testing.T) {
		t.Parallel()
		reg := loadLiteFuncs(t, `
isServiceAccount:
    args: [x]
    environments: [match]
    expr: 'x startsWith "svc-"'
`)
		err := reg.ValidateConflicts(de.registeredSymbolNames())
		assert.NoError(t, err)
	})
}

func TestDetectionEngine_CompileProjections(t *testing.T) {
	t.Parallel()

	de, err := newTestEngine(nil)
	require.NoError(t, err)
	defer func() { require.NoError(t, de.state.Close()) }()

	tests := []struct {
		name    string
		raw     map[string]string
		events  []map[string]any
		want    map[string]any
		wantErr bool
	}{
		{
			name:   "single projection",
			raw:    map[string]string{"total": `len(events)`},
			events: []map[string]any{{"a": 1}, {"a": 2}},
			want:   map[string]any{"total": 2},
		},
		{
			name:    "invalid expression fails compilation",
			raw:     map[string]string{"bad": `!!!invalid`},
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			progs, err := de.compileProjections(tt.raw)
			if tt.wantErr {
				assert.Error(t, err)
				return
			}
			require.NoError(t, err)

			env := projectionEnv{Events: tt.events}
			for field, prog := range progs {
				result, err := expr.Run(prog, env)
				require.NoError(t, err)
				assert.Equal(t, tt.want[field], result, "field %q", field)
			}
		})
	}
}
