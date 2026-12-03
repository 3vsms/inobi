package engine

import (
	"testing"
	"time"

	"github.com/3vsms/inobi/internal/streams/extension"
	"github.com/3vsms/inobi/internal/streams/flow"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/3vsms/inobi/internal/config"
	"github.com/3vsms/inobi/internal/ruleset"
)

// Every group must match exactly once when its events are spread over
// several composite workers.
func TestCompositePipelineSharded(t *testing.T) {
	t.Parallel()
	const groups = 200
	cfg := config.NewTestConfig("", nil)
	cfg.Concurrency.CompositeWorkers = new(4)
	groupBy := [][]string{{"key"}}
	rules := map[ruleset.RuleID]*ruleset.Rule{
		1: {ID: 1, Type: ruleset.TypeEvent, EventDtx: &ruleset.EventDtx{Match: `event.kind == "a"`}},
		2: {ID: 2, Type: ruleset.TypeEvent, EventDtx: &ruleset.EventDtx{Match: `event.kind == "b"`}},
		3: {ID: 3, Type: ruleset.TypeComposite, CompositeDtx: &ruleset.CompositeDtx{
			Timespan: time.Hour,
			TTL:      time.Hour,
			Ordered:  true,
			Parts: []ruleset.Part{
				{Name: "a", Rule: 1, GroupBy: groupBy},
				{Name: "b", Rule: 2, GroupBy: groupBy},
			},
		}},
	}
	de, err := NewDetectionEngine(cfg, rules, "")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, de.state.Close()) })

	matchRule := func(id ruleset.RuleID) *engineRule {
		for i := range de.matchRules {
			if de.matchRules[i].id == id {
				return &de.matchRules[i]
			}
		}
		t.Fatalf("rule %d not loaded", id)
		return nil
	}
	ruleA, ruleB := matchRule(1), matchRule(2)

	in := make(chan any, 2*groups)
	for g := range groups {
		in <- event{data: map[string]any{"kind": "a", "key": g}, rule: ruleA, seq: de.eventSeq.Add(1)}
	}
	for g := range groups {
		in <- event{data: map[string]any{"kind": "b", "key": g}, rule: ruleB, seq: de.eventSeq.Add(1)}
	}
	close(in)

	rest, composite := de.buildCompositePipeline(extension.NewChanSource(in).Via(flow.NewPassThrough()))
	go rest.To(extension.NewIgnoreSink())
	matched := make(map[any]int)
	for item := range composite.Out() {
		matched[item.(event).data[compositeKeyField]]++
	}

	assert.Len(t, matched, groups)
	for key, n := range matched {
		assert.Equal(t, 1, n, "group %v", key)
	}
}

func newTestDE(t *testing.T) *DetectionEngine {
	t.Helper()
	de, err := newTestEngine(nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, de.state.Close()) })
	return de
}

func TestEvalComposite(t *testing.T) {
	t.Parallel()
	type step struct {
		group   string
		partIdx int
		seq     int64
		id      string
		wantIDs []string
	}
	tests := []struct {
		name      string
		partCount int
		ordered   bool
		steps     []step
	}{
		{
			name:      "single part does not match",
			partCount: 2,
			steps: []step{
				{group: "grp", partIdx: 0, id: "a"},
			},
		},
		{
			name:      "two parts match within timespan",
			partCount: 2,
			steps: []step{
				{group: "grp", partIdx: 0, id: "a"},
				{group: "grp", partIdx: 1, id: "b", wantIDs: []string{"a", "b"}},
			},
		},
		{
			name:      "match clears state",
			partCount: 2,
			steps: []step{
				{group: "grp", partIdx: 0, id: "a"},
				{group: "grp", partIdx: 1, id: "b", wantIDs: []string{"a", "b"}},
				{group: "grp", partIdx: 1, id: "c"},
			},
		},
		{
			name:      "different groups are independent",
			partCount: 2,
			steps: []step{
				{group: "alice", partIdx: 0, id: "a"},
				{group: "bob", partIdx: 1, id: "b"},
			},
		},
		{
			name:      "three parts",
			partCount: 3,
			steps: []step{
				{group: "grp", partIdx: 0, seq: 1, id: "a"},
				{group: "grp", partIdx: 1, seq: 2, id: "b"},
				{group: "grp", partIdx: 2, seq: 3, id: "c", wantIDs: []string{"a", "b", "c"}},
			},
		},
		{
			name:      "ordered parts out of order do not match",
			partCount: 2,
			ordered:   true,
			steps: []step{
				{group: "grp", partIdx: 1, seq: 1, id: "b"},
				{group: "grp", partIdx: 0, seq: 2, id: "a"},
			},
		},
		{
			name:      "ordered parts in order match",
			partCount: 2,
			ordered:   true,
			steps: []step{
				{group: "grp", partIdx: 0, seq: 1, id: "a"},
				{group: "grp", partIdx: 1, seq: 2, id: "b", wantIDs: []string{"a", "b"}},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			de := newTestDE(t)
			for i, s := range tt.steps {
				er := &engineRule{id: 1, partIdx: s.partIdx, partCount: tt.partCount,
					timespan: 10 * time.Second, ttl: time.Minute, ordered: tt.ordered}
				result, err := de.evalComposite(s.group, map[string]any{"id": s.id}, s.seq, er)
				require.NoError(t, err)
				if s.wantIDs == nil {
					assert.Nil(t, result, "step %d", i)
					continue
				}
				require.Len(t, result, len(s.wantIDs), "step %d", i)
				for j, id := range s.wantIDs {
					assert.Equal(t, id, result[j].Event["id"], "step %d part %d", i, j)
				}
			}
		})
	}
}

func TestEvalCompositeOrderedAcrossRestart(t *testing.T) {
	t.Parallel()
	cfg := config.NewTestConfig("", nil)
	cfg.State.InMemory = false
	cfg.State.Directory = t.TempDir()

	er0 := &engineRule{id: 1, partIdx: 0, partCount: 2, timespan: time.Minute, ttl: time.Minute, ordered: true}
	er1 := &engineRule{id: 1, partIdx: 1, partCount: 2, timespan: time.Minute, ttl: time.Minute, ordered: true}

	de1, err := NewDetectionEngine(cfg, nil, "")
	require.NoError(t, err)
	// Simulate a long-running engine before the restart.
	for range 1000 {
		de1.eventSeq.Add(1)
	}
	result, err := de1.evalComposite("grp", map[string]any{"id": "a"}, de1.eventSeq.Add(1), er0)
	require.NoError(t, err)
	require.Nil(t, result)
	require.NoError(t, de1.state.Close())

	de2, err := NewDetectionEngine(cfg, nil, "")
	require.NoError(t, err)
	defer func() { require.NoError(t, de2.state.Close()) }()

	result, err = de2.evalComposite("grp", map[string]any{"id": "b"}, de2.eventSeq.Add(1), er1)
	require.NoError(t, err)
	require.NotNil(t, result, "part stored before restart must still precede part after restart")
	assert.Equal(t, "a", result[0].Event["id"])
	assert.Equal(t, "b", result[1].Event["id"])
}

func TestEvalETCompositeOrderedSettledAcrossRestart(t *testing.T) {
	t.Parallel()
	cfg := config.NewTestConfig("", nil)
	cfg.State.InMemory = false
	cfg.State.Directory = t.TempDir()

	steps := []struct {
		partIdx int
		ts      int
		id      string
	}{
		{partIdx: 0, ts: 3, id: "a1"},
		{partIdx: 1, ts: 5, id: "b"},
		{partIdx: 0, ts: 6, id: "a2"},
		{partIdx: 0, ts: 8, id: "a3"},
	}
	de1, err := NewDetectionEngine(cfg, nil, "")
	require.NoError(t, err)
	for _, s := range steps {
		er := newETCompositeRule(s.partIdx, 3, 10*time.Second, 0, time.Hour, true)
		result, err := de1.evalETComposite("grp", time.Unix(int64(s.ts), 0), map[string]any{"id": s.id}, er)
		require.NoError(t, err)
		require.Nil(t, result)
	}
	require.NoError(t, de1.state.Close())

	de2, err := NewDetectionEngine(cfg, nil, "")
	require.NoError(t, err)
	defer func() { require.NoError(t, de2.state.Close()) }()

	er := newETCompositeRule(2, 3, 10*time.Second, 0, time.Hour, true)
	result, err := de2.evalETComposite("grp", time.Unix(12, 0), map[string]any{"id": "c"}, er)
	require.NoError(t, err)
	require.Len(t, result, 3)
	assert.Equal(t, []any{"a1", "b", "c"}, []any{result[0].Event["id"], result[1].Event["id"], result[2].Event["id"]})
}
