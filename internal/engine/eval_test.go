package engine

import (
	"testing"
	"time"

	"github.com/3vsms/inobi/internal/config"
	"github.com/3vsms/inobi/internal/ruleset"
	"github.com/3vsms/inobi/internal/state"
	"github.com/expr-lang/expr"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newTestEngine(rules map[ruleset.RuleID]*ruleset.Rule) (*DetectionEngine, error) {
	cfg := config.NewTestConfig("", nil)
	return NewDetectionEngine(cfg, rules, "")
}

func extractMatches(events []event) []event {
	extracted := make([]event, 0, len(events))
	for _, e := range events {
		extracted = append(extracted, event{rule: &engineRule{id: e.rule.id}})
	}
	return extracted
}

func TestEvalMatch(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		event event
		rules []ruleset.Rule
		want  []event
	}{
		{
			name:  "single rule matches",
			event: event{data: map[string]any{"field": "value"}},
			rules: []ruleset.Rule{
				{
					ID:   ruleset.RuleID(4),
					Type: ruleset.TypeEvent,
					EventDtx: &ruleset.EventDtx{
						Match: "event.field == \"value\"",
					},
				},
				{
					ID:   ruleset.RuleID(2),
					Type: ruleset.TypeEvent,
					EventDtx: &ruleset.EventDtx{
						Match: "event.field == \"invalid_value\"",
					},
				},
			},
			want: []event{{rule: &engineRule{id: ruleset.RuleID(4)}}},
		},
		{
			name:  "multiple rules match",
			event: event{data: map[string]any{"field": "value", "other_field": 5}},
			rules: []ruleset.Rule{
				{
					ID:   ruleset.RuleID(4),
					Type: ruleset.TypeEvent,
					EventDtx: &ruleset.EventDtx{
						Match: "event.field == \"value\"",
					},
				},
				{
					ID:   ruleset.RuleID(2),
					Type: ruleset.TypeEvent,
					EventDtx: &ruleset.EventDtx{
						Match: "event.field == \"invalid_value\"",
					},
				},
				{
					ID:   ruleset.RuleID(11),
					Type: ruleset.TypeAggregation,
					AggDtx: &ruleset.AggDtx{
						Match: "event.other_field == 5",
					},
				},
			},
			want: []event{
				{rule: &engineRule{id: ruleset.RuleID(4)}},
				{rule: &engineRule{id: ruleset.RuleID(11)}},
			},
		},
		{
			name:  "no rules matched",
			event: event{data: map[string]any{"field": "value"}},
			rules: []ruleset.Rule{
				{
					ID:   ruleset.RuleID(4),
					Type: ruleset.TypeEvent,
					EventDtx: &ruleset.EventDtx{
						Match: "event.field != \"value\"",
					},
				},
			},
			want: []event{},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			rules := make(map[ruleset.RuleID]*ruleset.Rule)
			for i := range tt.rules {
				rules[tt.rules[i].ID] = &tt.rules[i]
			}
			de, err := newTestEngine(rules)
			if err != nil {
				t.Fatalf("could not construct receiver type: %v", err)
			}
			got := de.evalMatchDirect(tt.event)
			if err := de.state.Close(); err != nil {
				t.Errorf("failed to close KV: %s", err)
			}
			matches := extractMatches(got)
			assert.ElementsMatch(t, tt.want, matches)
		})
	}
}

func TestLiteFunc_MatchEnvironment(t *testing.T) {
	t.Parallel()
	reg := loadLiteFuncs(t, `
isServiceAccount:
    args: [username]
    environments: [match]
    expr: 'username startsWith "svc-" or username endsWith "$"'
`)
	cfg := config.NewTestConfig("", nil)
	rules := map[ruleset.RuleID]*ruleset.Rule{
		1: {
			ID:   1,
			Type: ruleset.TypeEvent,
			EventDtx: &ruleset.EventDtx{
				Match: `isServiceAccount(event.user.name)`,
			},
		},
	}

	de := &DetectionEngine{config: cfg, liteFuncs: reg}
	st, err := state.Open(state.Options{InMemory: true})
	require.NoError(t, err)
	de.state = st
	defer func() { require.NoError(t, st.Close()) }()

	require.NoError(t, de.loadRules(rules))

	got := de.evalMatchDirect(event{data: map[string]any{"user": map[string]any{"name": "svc-myapp"}}})
	assert.Len(t, got, 1)

	got = de.evalMatchDirect(event{data: map[string]any{"user": map[string]any{"name": "john"}}})
	assert.Empty(t, got)
}

func TestLiteFunc_ExtendedMatchEnvironment(t *testing.T) {
	t.Parallel()
	reg := loadLiteFuncs(t, `
isServiceAccount:
    args: [username]
    environments: [extended_match]
    expr: 'username startsWith "svc-" or username endsWith "$"'
`)
	cfg := config.NewTestConfig("", nil)
	rules := map[ruleset.RuleID]*ruleset.Rule{
		1: {
			ID:   1,
			Type: ruleset.TypeEvent,
			EventDtx: &ruleset.EventDtx{
				Match:    `true`,
				ExtMatch: []string{`isServiceAccount(event.user.name)`},
			},
		},
	}

	de := &DetectionEngine{config: cfg, liteFuncs: reg}
	st, err := state.Open(state.Options{InMemory: true})
	require.NoError(t, err)
	de.state = st
	defer func() { require.NoError(t, st.Close()) }()

	require.NoError(t, de.loadRules(rules))

	matched := de.evalMatchDirect(event{data: map[string]any{"user": map[string]any{"name": "svc-app"}}})
	require.Len(t, matched, 1)

	extResult := de.evalExtMatch(matched[0])
	assert.Len(t, extResult, 1)

	matched = de.evalMatchDirect(event{data: map[string]any{"user": map[string]any{"name": "john"}}})
	require.Len(t, matched, 1)
	extResult = de.evalExtMatch(matched[0])
	assert.Empty(t, extResult)
}

func TestDetectionEngine_EvalAggregation(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		events    []map[string]any
		raw       string
		wantMatch bool
		wantErr   bool
	}{
		{
			name:      "no match",
			raw:       `len(uniq(map(events, .some_field))) > 3`,
			events:    []map[string]any{{"some_field": "test1"}, {"some_field": "test2"}},
			wantMatch: false,
		},
		{
			name:      "match",
			raw:       `len(uniq(map(events, .some_field))) > 1`,
			events:    []map[string]any{{"some_field": "test1"}, {"some_field": "test2"}},
			wantMatch: true,
		},
		{
			name:      "sum match",
			raw:       `sum(map(events, .some_field)) > 20`,
			events:    []map[string]any{{"some_field": 23.0}},
			wantMatch: true,
		},
		{
			name:    "non-bool expression returns error",
			raw:     `"some_field"`,
			events:  []map[string]any{{"some_field": 50.0}},
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			agg, err := expr.Compile(tt.raw, expr.Env(aggregationEnv{}), expr.AsBool())
			if err != nil {
				if !tt.wantErr {
					t.Fatalf("compile: %v", err)
				}
			} else {
				de, err := newTestEngine(nil)
				if err != nil {
					t.Fatalf("engine: %v", err)
				}
				if err := de.state.Close(); err != nil {
					t.Errorf("failed to close KV: %s", err)
				}
				got, err := de.evalAggregation(1, tt.events, agg)
				if tt.wantErr {
					assert.Error(t, err)
				} else {
					require.NoError(t, err)
					assert.Equal(t, tt.wantMatch, got)
				}
			}
		})
	}
}

func TestGetETCompositePattern(t *testing.T) {
	t.Parallel()
	ts := func(sec int) time.Time { return time.Unix(int64(sec), 0) }
	item := func(sec int) state.CompositeItem {
		return state.CompositeItem{Timestamp: ts(sec), Event: map[string]any{"t": sec}}
	}
	tests := []struct {
		name      string
		parts     [][]state.CompositeItem
		partIdx   int
		itemIdx   int
		timespan  time.Duration
		ordered   bool
		wantMatch bool
		wantTimes []int
	}{
		{
			name: "2 parts within timespan",
			parts: [][]state.CompositeItem{
				{item(0)},
				{item(9)},
			},
			partIdx:   1,
			itemIdx:   0,
			timespan:  10 * time.Second,
			wantMatch: true,
			wantTimes: []int{0, 9},
		},
		{
			name: "2 parts at timespan boundary",
			parts: [][]state.CompositeItem{
				{item(0)},
				{item(10)},
			},
			partIdx:   1,
			itemIdx:   0,
			timespan:  10 * time.Second,
			wantMatch: true,
			wantTimes: []int{0, 10},
		},
		{
			name: "2 parts exceed timespan",
			parts: [][]state.CompositeItem{
				{item(0)},
				{item(11)},
			},
			partIdx:   1,
			itemIdx:   0,
			timespan:  10 * time.Second,
			wantMatch: false,
		},
		{
			name: "pinned is oldest",
			parts: [][]state.CompositeItem{
				{item(0)},
				{item(11)},
			},
			partIdx:   0,
			itemIdx:   0,
			timespan:  10 * time.Second,
			wantMatch: false,
		},
		{
			name: "empty part",
			parts: [][]state.CompositeItem{
				{item(0)},
				{},
			},
			partIdx:   0,
			itemIdx:   0,
			timespan:  10 * time.Second,
			wantMatch: false,
		},
		{
			name: "other part needs advancing to find match",
			parts: [][]state.CompositeItem{
				{item(1), item(15)},
				{item(20)},
			},
			partIdx:   1,
			itemIdx:   0,
			timespan:  10 * time.Second,
			wantMatch: true,
			wantTimes: []int{15, 20},
		},
		{
			name: "no match with multiple items",
			parts: [][]state.CompositeItem{
				{item(0), item(1)},
				{item(20), item(21)},
			},
			partIdx:   1,
			itemIdx:   0,
			timespan:  10 * time.Second,
			wantMatch: false,
		},
		{
			name: "pinned is middle item",
			parts: [][]state.CompositeItem{
				{item(8)},
				{item(2), item(10), item(20)},
			},
			partIdx:   1,
			itemIdx:   1,
			timespan:  10 * time.Second,
			wantMatch: true,
			wantTimes: []int{8, 10},
		},
		{
			name: "pinned is oldest (multiple items in other part)",
			parts: [][]state.CompositeItem{
				{item(20)},
				{item(5), item(8), item(15)},
			},
			partIdx:   1,
			itemIdx:   1,
			timespan:  10 * time.Second,
			wantMatch: false,
		},
		{
			name: "3 parts within timespan",
			parts: [][]state.CompositeItem{
				{item(0)},
				{item(5)},
				{item(9)},
			},
			partIdx:   2,
			itemIdx:   0,
			timespan:  10 * time.Second,
			wantMatch: true,
			wantTimes: []int{0, 5, 9},
		},
		{
			name: "3 parts not in timespan",
			parts: [][]state.CompositeItem{
				{item(0)},
				{item(7)},
				{item(11)},
			},
			partIdx:   2,
			itemIdx:   0,
			timespan:  10 * time.Second,
			wantMatch: false,
		},
		{
			name: "3 parts advancing finds match",
			parts: [][]state.CompositeItem{
				{item(0), item(50)},
				{item(52), item(200)},
				{item(54)},
			},
			partIdx:   2,
			itemIdx:   0,
			timespan:  10 * time.Second,
			wantMatch: true,
			wantTimes: []int{50, 52, 54},
		},
		{
			name: "3 parts pinned is oldest",
			parts: [][]state.CompositeItem{
				{item(15)},
				{item(20)},
				{item(0)},
			},
			partIdx:   2,
			itemIdx:   0,
			timespan:  10 * time.Second,
			wantMatch: false,
		},
		{
			name: "ordered 2 parts in order",
			parts: [][]state.CompositeItem{
				{item(0)},
				{item(5)},
			},
			partIdx:   1,
			itemIdx:   0,
			timespan:  10 * time.Second,
			ordered:   true,
			wantMatch: true,
			wantTimes: []int{0, 5},
		},
		{
			name: "ordered 2 parts out of order",
			parts: [][]state.CompositeItem{
				{item(5)},
				{item(0)},
			},
			partIdx:   1,
			itemIdx:   0,
			timespan:  10 * time.Second,
			ordered:   true,
			wantMatch: false,
		},
		{
			name: "ordered 3 parts in order",
			parts: [][]state.CompositeItem{
				{item(0)},
				{item(5)},
				{item(9)},
			},
			partIdx:   2,
			itemIdx:   0,
			timespan:  10 * time.Second,
			ordered:   true,
			wantMatch: true,
			wantTimes: []int{0, 5, 9},
		},
		{
			name: "ordered 3 parts middle out of order",
			parts: [][]state.CompositeItem{
				{item(5)},
				{item(0)},
				{item(9)},
			},
			partIdx:   2,
			itemIdx:   0,
			timespan:  10 * time.Second,
			ordered:   true,
			wantMatch: false,
		},
		{
			name: "ordered advancing finds ordered match",
			parts: [][]state.CompositeItem{
				{item(10), item(50)},
				{item(55)},
			},
			partIdx:   1,
			itemIdx:   0,
			timespan:  10 * time.Second,
			ordered:   true,
			wantMatch: true,
			wantTimes: []int{50, 55},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := getETCompositePattern(tt.parts, nil, tt.partIdx, tt.itemIdx, tt.timespan, tt.ordered)

			if tt.wantMatch {
				require.NotNil(t, got)
				minTS, maxTS := got[0].Timestamp, got[0].Timestamp

				for _, it := range got[1:] {
					if it.Timestamp.Before(minTS) {
						minTS = it.Timestamp
					}
					if it.Timestamp.After(maxTS) {
						maxTS = it.Timestamp
					}
				}

				assert.LessOrEqual(t, maxTS.Sub(minTS), tt.timespan)

				if tt.wantTimes != nil {
					for i, wantSec := range tt.wantTimes {
						assert.Equal(t, time.Unix(int64(wantSec), 0), got[i].Timestamp)
					}
				}
			} else {
				assert.Nil(t, got)
			}
		})
	}
}

func TestDetectionEngine_EvalMatchWithRouting(t *testing.T) {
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
				Match: `event.action == "login"`,
			},
		},
		2: {
			ID:     2,
			Type:   ruleset.TypeEvent,
			Scopes: []string{"linux"},
			EventDtx: &ruleset.EventDtx{
				Match: `event.action == "login"`,
			},
		},
	}

	cfg := config.NewTestConfig("", nil)
	cfg.Scopes.Directory = scopeDir
	de, err := NewDetectionEngine(cfg, rules, "")
	require.NoError(t, err)
	defer func() { require.NoError(t, de.state.Close()) }()

	tests := []struct {
		name    string
		event   event
		wantIDs []ruleset.RuleID
	}{
		{
			name:    "routes to windows scope rule",
			event:   event{data: map[string]any{"action": "login"}, scope: "windows"},
			wantIDs: []ruleset.RuleID{1},
		},
		{
			name:    "routes to linux scope rule",
			event:   event{data: map[string]any{"action": "login"}, scope: "linux"},
			wantIDs: []ruleset.RuleID{2},
		},
		{
			name:    "unknown scope returns no matches",
			event:   event{data: map[string]any{"action": "login"}, scope: "macos"},
			wantIDs: nil,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := de.evalMatchWithRouting(tt.event)
			gotIDs := make([]ruleset.RuleID, len(got))
			for i, e := range got {
				gotIDs[i] = e.rule.id
			}
			assert.ElementsMatch(t, tt.wantIDs, gotIDs)
		})
	}
}

func TestDetectionEngine_EvalExtMatch(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		extMatch []string
		data     map[string]any
		wantLen  int
		wantData map[string]any
	}{
		{
			name:     "projections",
			extMatch: []string{`project(event.user, "projected_user"); true`},
			data:     map[string]any{"action": "login", "user": "alice"},
			wantLen:  1,
			wantData: map[string]any{"projected_user": "alice"},
		},
		{
			name:     "local variable",
			extMatch: []string{`setLocal("hello", "greeting"); true`, `local.greeting == "hello"`},
			data:     map[string]any{"action": "login"},
			wantLen:  1,
		},
		{
			name:     "no match",
			extMatch: []string{`event.user == "admin"`},
			data:     map[string]any{"action": "login", "user": "alice"},
			wantLen:  0,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			rules := map[ruleset.RuleID]*ruleset.Rule{
				1: {
					ID:   1,
					Type: ruleset.TypeEvent,
					EventDtx: &ruleset.EventDtx{
						Match:    `event.action == "login"`,
						ExtMatch: tt.extMatch,
					},
				},
			}
			de, err := newTestEngine(rules)
			require.NoError(t, err)
			defer func() { require.NoError(t, de.state.Close()) }()

			matched := de.evalMatchDirect(event{data: tt.data})
			require.Len(t, matched, 1)

			extResult := de.evalExtMatch(matched[0])
			if tt.wantLen == 0 {
				assert.Nil(t, extResult)
			} else {
				require.Len(t, extResult, tt.wantLen)
				for k, v := range tt.wantData {
					assert.Equal(t, v, extResult[0].data[k])
				}
			}
		})
	}
}

func TestDetectionEngine_EvalProjections(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		events      []map[string]any
		projections map[string]string
		want        map[string]any
	}{
		{
			name:   "single projection",
			events: []map[string]any{{"val": 10.0}, {"val": 20.0}},
			projections: map[string]string{
				"total": `sum(map(events, .val))`,
			},
			want: map[string]any{"total": 30.0},
		},
		{
			name:   "multiple projections",
			events: []map[string]any{{"user": "alice"}, {"user": "bob"}, {"user": "alice"}},
			projections: map[string]string{
				"count":        `len(events)`,
				"unique_users": `len(uniq(map(events, .user)))`,
			},
			want: map[string]any{"count": 3, "unique_users": 2},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			de, err := newTestEngine(nil)
			require.NoError(t, err)
			defer func() { require.NoError(t, de.state.Close()) }()

			compiled, err := de.compileProjections(tt.projections)
			require.NoError(t, err)

			target := make(map[string]any)
			de.evalProjections(1, tt.events, compiled, target)

			for k, want := range tt.want {
				assert.Equal(t, want, target[k], "field %q", k)
			}
		})
	}
}

func TestDetectionEngine_NewEventTimeExtractor(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		data     map[string]any
		field    []string
		layout   string
		wantZero bool
		wantTime time.Time
	}{
		{
			name:     "valid timestamp",
			data:     map[string]any{"ts": "2024-01-15T10:30:00Z"},
			field:    []string{"ts"},
			layout:   time.RFC3339,
			wantTime: time.Date(2024, 1, 15, 10, 30, 0, 0, time.UTC),
		},
		{
			name:     "nested field",
			data:     map[string]any{"meta": map[string]any{"ts": "2024-01-15T10:30:00Z"}},
			field:    []string{"meta", "ts"},
			layout:   time.RFC3339,
			wantTime: time.Date(2024, 1, 15, 10, 30, 0, 0, time.UTC),
		},
		{
			name:     "missing field returns zero",
			data:     map[string]any{"other": "value"},
			field:    []string{"ts"},
			layout:   time.RFC3339,
			wantZero: true,
		},
		{
			name:     "wrong layout returns zero",
			data:     map[string]any{"ts": "15/01/2024"},
			field:    []string{"ts"},
			layout:   time.RFC3339,
			wantZero: true,
		},
		{
			name:     "non-string type returns zero",
			data:     map[string]any{"ts": 1705312200},
			field:    []string{"ts"},
			layout:   time.RFC3339,
			wantZero: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			de, err := newTestEngine(nil)
			require.NoError(t, err)
			defer func() { require.NoError(t, de.state.Close()) }()

			extractor := de.newEventTimeExtractor()
			e := event{
				data: tt.data,
				rule: &engineRule{
					id: 1,
					eventTime: &engineEventTime{
						field:  tt.field,
						layout: tt.layout,
					},
				},
			}
			got := extractor(e)
			if tt.wantZero {
				assert.True(t, got.IsZero())
			} else {
				assert.Equal(t, tt.wantTime, got)
			}
		})
	}
}

func newETCompositeRule(partIdx, partCount int, timespan, allowedLateness, ttl time.Duration, ordered bool) *engineRule {
	return &engineRule{
		id:        1,
		ruleType:  "composite",
		partIdx:   partIdx,
		partCount: partCount,
		ordered:   ordered,
		timespan:  timespan,
		ttl:       ttl,
		eventTime: &engineEventTime{
			allowedLateness: allowedLateness,
		},
	}
}

func TestEvalETComposite(t *testing.T) {
	t.Parallel()
	type step struct {
		partIdx      int
		ts           int
		id           string
		wantMatch    bool
		wantMatchIDs map[int]string
	}

	const (
		span    = 10 * time.Second
		latency = 5 * time.Second
		ttl     = time.Minute
	)

	tests := []struct {
		name            string
		partCount       int
		timespan        time.Duration
		allowedLateness time.Duration
		ordered         bool
		steps           []step
	}{
		{
			name:      "single part does not match",
			partCount: 2, timespan: span, allowedLateness: latency,
			steps: []step{
				{partIdx: 0, ts: 0, id: "a", wantMatch: false},
			},
		},
		{
			name:      "ordered, middle parts arrive out of order",
			partCount: 4, timespan: span, allowedLateness: 0, ordered: true,
			steps: []step{
				{partIdx: 0, ts: 1, id: "a"},
				{partIdx: 2, ts: 4, id: "c1"},
				{partIdx: 1, ts: 6, id: "b"},
				{partIdx: 2, ts: 9, id: "c2"},
				{partIdx: 3, ts: 10, id: "d", wantMatch: true, wantMatchIDs: map[int]string{0: "a", 1: "b", 2: "c2", 3: "d"}},
			},
		},
		{
			name:      "ordered, late first part completes sequence",
			partCount: 3, timespan: span, allowedLateness: span, ordered: true,
			steps: []step{
				{partIdx: 1, ts: 5, id: "b"},
				{partIdx: 2, ts: 3, id: "c1"},
				{partIdx: 2, ts: 8, id: "c2"},
				{partIdx: 0, ts: 1, id: "a", wantMatch: true, wantMatchIDs: map[int]string{0: "a", 1: "b", 2: "c2"}},
			},
		},
		{
			name:      "ordered, settled sequence survives later first parts",
			partCount: 3, timespan: span, allowedLateness: 0, ordered: true,
			steps: []step{
				{partIdx: 0, ts: 3, id: "a1"},
				{partIdx: 1, ts: 5, id: "b"},
				{partIdx: 0, ts: 6, id: "a2"},
				{partIdx: 0, ts: 7, id: "a3"},
				{partIdx: 0, ts: 8, id: "a4"},
				{partIdx: 2, ts: 12, id: "c", wantMatch: true, wantMatchIDs: map[int]string{0: "a1", 1: "b", 2: "c"}},
			},
		},
		{
			name:      "unordered, settled part keeps its latest event",
			partCount: 2, timespan: span, allowedLateness: 0,
			steps: []step{
				{partIdx: 0, ts: 1, id: "a1"},
				{partIdx: 0, ts: 5, id: "a2"},
				{partIdx: 0, ts: 6, id: "a3"},
				{partIdx: 1, ts: 14, id: "b", wantMatch: true, wantMatchIDs: map[int]string{0: "a3", 1: "b"}},
			},
		},
		{
			name:      "2 parts match in order",
			partCount: 2, timespan: span, allowedLateness: latency,
			steps: []step{
				{partIdx: 0, ts: 0, id: "a", wantMatch: false},
				{partIdx: 1, ts: 5, id: "b", wantMatch: true},
			},
		},
		{
			name:      "2 parts at timespan boundary",
			partCount: 2, timespan: span, allowedLateness: latency,
			steps: []step{
				{partIdx: 0, ts: 0, id: "a", wantMatch: false},
				{partIdx: 1, ts: 10, id: "b", wantMatch: true},
			},
		},
		{
			name:      "2 parts too far apart, first event discarded",
			partCount: 2, timespan: span, allowedLateness: latency,
			steps: []step{
				{partIdx: 0, ts: 0, id: "a", wantMatch: false},
				{partIdx: 1, ts: 20, id: "b", wantMatch: false},
			},
		},
		{
			name:      "match clears kv-state, next event does not match",
			partCount: 2, timespan: span, allowedLateness: latency,
			steps: []step{
				{partIdx: 0, ts: 0, id: "a", wantMatch: false},
				{partIdx: 1, ts: 5, id: "b", wantMatch: true},
				{partIdx: 1, ts: 6, id: "b2", wantMatch: false},
			},
		},
		{
			name:      "out of order event inside allowed lateness",
			partCount: 2, timespan: span, allowedLateness: latency,
			steps: []step{
				{partIdx: 1, ts: 8, id: "b", wantMatch: false},
				{partIdx: 0, ts: 4, id: "a", wantMatch: true},
			},
		},
		{
			name:      "out of order event beyond allowed lateness discarded",
			partCount: 2, timespan: span, allowedLateness: latency,
			steps: []step{
				{partIdx: 1, ts: 8, id: "b", wantMatch: false},
				{partIdx: 0, ts: 2, id: "a", wantMatch: false},
			},
		},
		{
			name:      "zero allowed lateness, same timestamp accepted",
			partCount: 2, timespan: span, allowedLateness: 0,
			steps: []step{
				{partIdx: 1, ts: 10, id: "b", wantMatch: false},
				{partIdx: 0, ts: 10, id: "a", wantMatch: true},
			},
		},
		{
			name:      "zero allowed lateness, late discarded",
			partCount: 2, timespan: span, allowedLateness: 0,
			steps: []step{
				{partIdx: 1, ts: 10, id: "b", wantMatch: false},
				{partIdx: 0, ts: 9, id: "a", wantMatch: false},
			},
		},
		{
			name:      "3 parts match in order",
			partCount: 3, timespan: span, allowedLateness: latency,
			steps: []step{
				{partIdx: 0, ts: 0, id: "a", wantMatch: false},
				{partIdx: 1, ts: 5, id: "b", wantMatch: false},
				{partIdx: 2, ts: 9, id: "c", wantMatch: true},
			},
		},
		{
			name:      "3 parts not in timespan",
			partCount: 3, timespan: span, allowedLateness: latency,
			steps: []step{
				{partIdx: 0, ts: 0, id: "a", wantMatch: false},
				{partIdx: 1, ts: 7, id: "b", wantMatch: false},
				{partIdx: 2, ts: 11, id: "c", wantMatch: false},
			},
		},
		{
			name:      "3 parts advancing got match",
			partCount: 3, timespan: span, allowedLateness: latency,
			steps: []step{
				{partIdx: 0, ts: 3, id: "a1", wantMatch: false},
				{partIdx: 0, ts: 12, id: "a2", wantMatch: false},
				{partIdx: 1, ts: 8, id: "b", wantMatch: false},
				{partIdx: 2, ts: 15, id: "c", wantMatch: true},
			},
		},
		{
			name:      "earlier event discarded, later one matches",
			partCount: 2, timespan: span, allowedLateness: latency,
			steps: []step{
				{partIdx: 0, ts: 0, id: "a1", wantMatch: false},
				{partIdx: 0, ts: 18, id: "a2", wantMatch: false},
				{partIdx: 1, ts: 20, id: "b", wantMatch: true, wantMatchIDs: map[int]string{0: "a2"}},
			},
		},
		{
			name:      "second item in other part matches",
			partCount: 2, timespan: span, allowedLateness: latency,
			steps: []step{
				{partIdx: 0, ts: 5, id: "a1", wantMatch: false},
				{partIdx: 0, ts: 15, id: "a2", wantMatch: false},
				{partIdx: 1, ts: 20, id: "b", wantMatch: true, wantMatchIDs: map[int]string{0: "a2"}},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			de, err := newTestEngine(nil)
			require.NoError(t, err)
			defer func() {
				if err := de.state.Close(); err != nil {
					t.Errorf("failed to close KV: %s", err)
				}
			}()

			key := "testgroup"
			for _, s := range tt.steps {
				er := newETCompositeRule(s.partIdx, tt.partCount, tt.timespan, tt.allowedLateness, ttl, tt.ordered)
				result, err := de.evalETComposite(
					key,
					time.Unix(int64(s.ts), 0),
					map[string]any{"id": s.id},
					er,
				)

				require.NoError(t, err)

				if s.wantMatch {
					require.NotNil(t, result)
					assert.Len(t, result, tt.partCount)

					for partIdx, wantID := range s.wantMatchIDs {
						assert.Equal(t, wantID, result[partIdx].Event["id"])
					}
				} else {
					assert.Nil(t, result)
				}
			}
		})
	}
}

func TestEvalETComposite_LateEventsCounted(t *testing.T) {
	t.Parallel()
	de, err := newTestEngine(nil)
	require.NoError(t, err)
	defer func() {
		if err := de.state.Close(); err != nil {
			t.Errorf("failed to close KV: %s", err)
		}
	}()

	const key = "testgroup"
	steps := []struct {
		ts   int
		late bool
	}{
		{ts: 20},
		{ts: 16},             // 4s behind max, within 5s lateness
		{ts: 14, late: true}, // 6s behind max
		{ts: 30},
		{ts: 20, late: true},
	}
	wantLate := 0
	for _, s := range steps {
		er := newETCompositeRule(0, 2, 10*time.Second, 5*time.Second, time.Minute, false)
		_, err := de.evalETComposite(key, time.Unix(int64(s.ts), 0), map[string]any{}, er)
		require.NoError(t, err)
		if s.late {
			wantLate++
		}
		var m dto.Metric
		require.NoError(t, de.metrics.lateEventsDropped.WithLabelValues("1").Write(&m))
		assert.InDelta(t, float64(wantLate), m.GetCounter().GetValue(), 0, "after ts=%d", s.ts)
	}
}
