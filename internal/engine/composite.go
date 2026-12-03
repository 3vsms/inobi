package engine

import (
	"slices"
	"sort"
	"strconv"
	"time"

	"github.com/3vsms/inobi/internal/state"
)

func (de *DetectionEngine) evalComposite(group string, e map[string]any, seq int64, er *engineRule) ([]state.CompositeItem, error) {
	now := time.Now()
	cutoff := now.Add(-er.timespan)
	var result []state.CompositeItem

	err := de.state.Composites().Update(er.id, group, er.ttl, func(stored *[]state.CompositeItem) state.CompositeUpdate {
		result = nil
		items := *stored
		if len(items) != er.partCount {
			items = make([]state.CompositeItem, er.partCount)
		}
		items[er.partIdx] = state.CompositeItem{Timestamp: now, Event: e, Seq: seq}

		match := true
		for i := range items {
			if items[i].Timestamp.Before(cutoff) {
				match = false
				items[i] = state.CompositeItem{}
			}
		}
		if match && er.ordered {
			for i := 1; i < len(items); i++ {
				if items[i].Seq < items[i-1].Seq {
					match = false
					break
				}
			}
		}
		if match {
			result = items
			return state.CompositeClear
		}
		*stored = items
		return state.CompositeWrite
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

func (de *DetectionEngine) evalETComposite(group string, eventTS time.Time, e map[string]any, er *engineRule) ([]state.CompositeItem, error) {
	var (
		result []state.CompositeItem
		late   bool
	)
	err := de.state.Composites().UpdateET(er.id, group, er.ttl, func(st *state.ETCompositeState) state.CompositeUpdate {
		var update state.CompositeUpdate
		result, late, update = stepETComposite(st, er, eventTS, e)
		return update
	})
	if err != nil {
		return nil, err
	}
	if late {
		de.metrics.lateEventsDropped.WithLabelValues(strconv.Itoa(int(er.id))).Inc()
	}
	return result, nil
}

func stepETComposite(st *state.ETCompositeState, er *engineRule, eventTS time.Time, e map[string]any) (
	result []state.CompositeItem, late bool, update state.CompositeUpdate) {
	if len(st.Parts) != er.partCount {
		*st = state.ETCompositeState{Parts: make([][]state.CompositeItem, er.partCount)}
	}

	lateness := er.eventTime.allowedLateness
	if !st.MaxEventTS.IsZero() && eventTS.Before(st.MaxEventTS.Add(-lateness)) {
		return nil, true, state.CompositeKeep
	}
	if eventTS.After(st.MaxEventTS) {
		st.MaxEventTS = eventTS
	}
	compactETComposite(st, st.MaxEventTS.Add(-lateness), er.timespan, er.ordered)

	part := st.Parts[er.partIdx]
	pos := sort.Search(len(part), func(i int) bool { return eventTS.Before(part[i].Timestamp) })
	part = slices.Insert(part, pos, state.CompositeItem{Timestamp: eventTS, Event: e})
	st.Parts[er.partIdx] = part

	if pattern := getETCompositePattern(st.Parts, st.Chains, er.partIdx, pos, er.timespan, er.ordered); pattern != nil {
		return pattern, false, state.CompositeClear
	}
	return nil, false, state.CompositeWrite
}

func compactETComposite(st *state.ETCompositeState, settledBefore time.Time, timespan time.Duration, ordered bool) {
	cutoff := settledBefore.Add(-timespan)
	settled := make([]int, len(st.Parts))
	for i, part := range st.Parts {
		settled[i] = sort.Search(len(part), func(j int) bool { return !part[j].Timestamp.Before(settledBefore) })
	}

	if !ordered {
		for i, part := range st.Parts {
			from := max(settled[i]-1, 0)
			if from < len(part) && part[from].Timestamp.Before(cutoff) {
				from++
			}
			st.Parts[i] = part[from:]
		}
		return
	}

	if len(st.Chains) != len(st.Parts) {
		st.Chains = make([][]state.CompositeItem, len(st.Parts))
	}
	next := make([]int, len(st.Parts))
	for {
		// Equal timestamps are taken in part order, so they can chain.
		pi := -1
		for i := range st.Parts {
			if next[i] < settled[i] && (pi < 0 || st.Parts[i][next[i]].Timestamp.Before(st.Parts[pi][next[pi]].Timestamp)) {
				pi = i
			}
		}
		if pi < 0 {
			break
		}
		item := st.Parts[pi][next[pi]]
		next[pi]++
		switch {
		case pi == 0:
			st.Chains[0] = []state.CompositeItem{item}
		case st.Chains[pi-1] != nil:
			chain := make([]state.CompositeItem, pi+1)
			copy(chain, st.Chains[pi-1])
			chain[pi] = item
			st.Chains[pi] = chain
		}
	}
	for i := range st.Parts {
		st.Parts[i] = st.Parts[i][settled[i]:]
		if st.Chains[i] != nil && st.Chains[i][0].Timestamp.Before(cutoff) {
			st.Chains[i] = nil
		}
	}
}

func getETCompositePattern(parts, chains [][]state.CompositeItem, partIdx, itemIdx int, timespan time.Duration, ordered bool) []state.CompositeItem {
	if ordered {
		return getOrderedETCompositePattern(parts, chains, partIdx, itemIdx, timespan)
	}
	return getUnorderedETCompositePattern(parts, partIdx, itemIdx, timespan)
}

func getOrderedETCompositePattern(parts, chains [][]state.CompositeItem, partIdx, itemIdx int, timespan time.Duration) []state.CompositeItem {
	result := make([]state.CompositeItem, len(parts))
	result[partIdx] = parts[partIdx][itemIdx]
	for i := partIdx + 1; i < len(parts); i++ {
		prev := result[i-1].Timestamp
		j := sort.Search(len(parts[i]), func(k int) bool { return !parts[i][k].Timestamp.Before(prev) })
		if j == len(parts[i]) {
			return nil
		}
		result[i] = parts[i][j]
	}
	for i := partIdx - 1; i >= 0; i-- {
		next := result[i+1].Timestamp
		j := sort.Search(len(parts[i]), func(k int) bool { return parts[i][k].Timestamp.After(next) }) - 1
		if j >= 0 {
			result[i] = parts[i][j]
			continue
		}
		// Settled items precede every item in parts.
		if i >= len(chains) || chains[i] == nil {
			return nil
		}
		copy(result, chains[i])
		break
	}
	if result[len(result)-1].Timestamp.Sub(result[0].Timestamp) > timespan {
		return nil
	}
	return result
}

func getUnorderedETCompositePattern(parts [][]state.CompositeItem, partIdx int, itemIdx int, timespan time.Duration) []state.CompositeItem {
	for _, part := range parts {
		if len(part) == 0 {
			return nil
		}
	}
	ptrs := make([]int, len(parts))
	ptrs[partIdx] = itemIdx

	for {
		newestTS := parts[0][ptrs[0]].Timestamp
		oldestTS := parts[0][ptrs[0]].Timestamp
		oldestPart := 0
		for i, ptr := range ptrs {
			ts := parts[i][ptr].Timestamp
			if ts.Before(oldestTS) {
				oldestTS = ts
				oldestPart = i
			}
			if ts.After(newestTS) {
				newestTS = ts
			}
		}

		if newestTS.Sub(oldestTS) <= timespan {
			result := make([]state.CompositeItem, len(parts))
			for i, ptr := range ptrs {
				result[i] = parts[i][ptr]
			}
			return result
		}

		if oldestPart == partIdx {
			return nil
		}
		ptrs[oldestPart]++
		if ptrs[oldestPart] >= len(parts[oldestPart]) {
			return nil
		}
	}
}
