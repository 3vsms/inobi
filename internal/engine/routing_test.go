package engine

import (
	"sync"
	"testing"

	"github.com/3vsms/inobi/internal/ruleset"
	"github.com/3vsms/inobi/internal/streams/extension"
	"github.com/stretchr/testify/assert"
)

func TestTypeRouter(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		e    event
		want int
	}{
		{
			name: "match TypeEvent",
			e:    event{rule: &engineRule{ruleType: ruleset.TypeEvent}},
			want: int(routeEvent),
		},
		{
			name: "match TypeAggregation",
			e:    event{rule: &engineRule{ruleType: ruleset.TypeAggregation}},
			want: int(routeAgg),
		},
		{
			name: "TypeComposite is discarded",
			e:    event{rule: &engineRule{ruleType: ruleset.TypeComposite}},
			want: discard,
		},
		{
			name: "empty event",
			e:    event{},
			want: discard,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := typeRouter(tt.e)
			assert.Equal(t, tt.want, got)
		})
	}
}

func extractFields(events []event, field string) []any {
	res := make([]any, 0, len(events))
	for _, e := range events {
		res = append(res, e.data[field])
	}
	return res
}

func TestRoute(t *testing.T) {
	t.Parallel()
	testField := "id"
	tests := []struct {
		name      string
		router    func(event) int
		magnitude int
		events    []event
		want      map[int][]event
	}{
		{
			name: "routes to correct flows",
			router: func(e event) int {
				return e.data[testField].(int)
			},
			magnitude: 3,
			events: []event{
				{data: map[string]any{testField: 0}},
				{data: map[string]any{testField: 1}},
				{data: map[string]any{testField: 2}},
				{data: map[string]any{testField: 0}},
			},
			want: map[int][]event{
				0: {{data: map[string]any{testField: 0}}, {data: map[string]any{testField: 0}}},
				1: {{data: map[string]any{testField: 1}}},
				2: {{data: map[string]any{testField: 2}}},
			},
		},
		{
			name: "discards bad routes",
			router: func(e event) int {
				return e.data[testField].(int)
			},
			magnitude: 2,
			events: []event{
				{data: map[string]any{testField: 0}},
				{data: map[string]any{testField: 2}},
				{data: map[string]any{testField: -1}},
			},
			want: map[int][]event{
				0: {{data: map[string]any{testField: 0}}},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			in := make(chan any, len(tt.events))
			source := extension.NewChanSource(in)
			for _, event := range tt.events {
				in <- event
			}
			close(in)
			flows := route(source, tt.router, tt.magnitude)

			var wg sync.WaitGroup
			var mu sync.Mutex
			got := make(map[int][]event)
			for i := range flows {
				got[i] = make([]event, 0)
			}
			for i := range flows {
				wg.Go(
					func() {
						for item := range flows[i].Out() {
							mu.Lock()
							got[i] = append(got[i], item.(event))
							mu.Unlock()
						}
					},
				)
			}
			wg.Wait()
			for i := range got {
				assert.ElementsMatch(t,
					extractFields(tt.want[i], testField),
					extractFields(got[i], testField),
				)
			}
		})
	}
}

func TestIndexRules(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		rules    map[ruleset.RuleID]*engineRule
		wantRIDs []ruleset.RuleID
	}{
		{
			name: "creates unique indices for rules",
			rules: map[ruleset.RuleID]*engineRule{
				1: {id: 1},
				2: {id: 2},
				3: {id: 3},
			},
			wantRIDs: []ruleset.RuleID{1, 2, 3},
		},
		{
			name: "single rule",
			rules: map[ruleset.RuleID]*engineRule{
				10: {id: 10},
			},
			wantRIDs: []ruleset.RuleID{10},
		},
		{
			name: "non-sequential rule IDs",
			rules: map[ruleset.RuleID]*engineRule{
				5:  {id: 5},
				10: {id: 10},
				1:  {id: 1},
			},
			wantRIDs: []ruleset.RuleID{5, 10, 1},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := indexRules(tt.rules)

			rids := make([]ruleset.RuleID, 0, len(got))
			indices := make([]int, 0, len(got))
			for rid, idx := range got {
				rids = append(rids, rid)
				indices = append(indices, idx)
			}
			assert.ElementsMatchf(t, tt.wantRIDs, rids, "rule ID issue")

			wantIndices := make([]int, 0, len(indices))
			for idx := range indices {
				wantIndices = append(wantIndices, idx)
			}
			assert.ElementsMatchf(t, wantIndices, indices, "index issue")
		})
	}
}
