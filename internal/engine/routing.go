package engine

import (
	"encoding/binary"
	"hash/maphash"

	"github.com/3vsms/inobi/internal/streams"
	"github.com/3vsms/inobi/internal/streams/flow"

	"github.com/3vsms/inobi/internal/ruleset"
	"github.com/3vsms/inobi/internal/state"
)

type typeRoute int

const (
	routeEvent typeRoute = 0
	routeAgg   typeRoute = 1
)

const typeRouteCount int = 2

const discard int = -1

// route directs incoming events to output flows based on the router function.
// Events outside the valid range (negative or >= magnitude) are dropped.
//
// Example: if router(event) returns 1, the event is sent to flows[1]
func route[T any](outlet streams.Outlet, router func(T) int, magnitude int) []streams.Flow {
	flows := make([]streams.Flow, magnitude)
	for i := range flows {
		flows[i] = flow.NewPassThrough()
	}
	go func() {
		for element := range outlet.Out() {
			dst := router(element.(T)) //nolint:forcetypeassert
			if dst >= 0 && dst < magnitude {
				flows[dst].In() <- element
			} else {
				release(element)
			}
		}
		for i := range flows {
			close(flows[i].In())
		}
	}()
	return flows
}

func typeRouter(e event) int {
	if e.rule == nil {
		return discard
	}
	switch e.rule.ruleType {
	case ruleset.TypeEvent:
		return int(routeEvent)
	case ruleset.TypeAggregation:
		return int(routeAgg)
	default:
		return discard
	}
}

var compositeShardSeed = maphash.MakeSeed()

// newCompositeShardRouter picks a worker by rule and group key. Events without
// a group key are discarded, as the composite evaluator would drop them anyway.
func newCompositeShardRouter(workers int) func(event) int {
	return func(e event) int {
		group, ok := state.GroupKey(e.data, e.rule.groupBy)
		if !ok {
			return discard
		}
		var h maphash.Hash
		h.SetSeed(compositeShardSeed)
		var rid [8]byte
		binary.LittleEndian.PutUint64(rid[:], uint64(e.rule.id)) //nolint:gosec // only hashed
		_, _ = h.Write(rid[:])
		_, _ = h.WriteString(group)
		return int(h.Sum64() % uint64(workers)) //nolint:gosec // workers > 0, result < workers
	}
}

// indexRules creates a mapping of RIDs to array indices.
// The rule routing functions use these mappings to direct events to the
// correct windowing pipelines.
//
// Example: {1: 0, 55: 1} means rule ID=55 routes to pipeline[1]
func indexRules(rules map[ruleset.RuleID]*engineRule) map[ruleset.RuleID]int {
	ruleIndices := make(map[ruleset.RuleID]int)
	i := 0
	for rid := range rules {
		ruleIndices[rid] = i
		i++
	}
	return ruleIndices
}

func newRuleRouter(routes map[ruleset.RuleID]int) func(e event) int {
	return func(e event) int {
		if e.rule == nil {
			return discard
		}
		return routes[e.rule.id]
	}
}
