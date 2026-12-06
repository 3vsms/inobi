package engine

import (
	"log/slog"
	"strconv"
	"time"

	"github.com/3vsms/inobi/internal/ack"
	"github.com/3vsms/inobi/internal/connector"
	"github.com/3vsms/inobi/internal/maputil"
	"github.com/3vsms/inobi/internal/state"
	"github.com/3vsms/inobi/internal/streams"
	"github.com/3vsms/inobi/internal/streams/flow"
	"github.com/tidwall/gjson"
)

const (
	compositeKeyField = "composite_key"
)

func (de *DetectionEngine) newParser(parallelism int) streams.Flow {
	var route func(string) string
	if de.scopeRouter != nil {
		route = de.scopeRouter.Route
	}
	activeScopes := de.activeScopeSet
	parse := func(raw string) []event {
		de.metrics.eventsProcessed.Inc()
		var scope string
		if route != nil {
			scope = route(raw)
			if _, ok := activeScopes[scope]; !ok {
				return nil
			}
		}
		parsed, ok := gjson.Parse(raw).Value().(map[string]any)
		if !ok {
			de.metrics.eventsParsingFailed.Inc()
			k := logKey{msg: "input is not a JSON object, discarding event", ruleID: noRule}
			if de.logs.allow(slog.LevelWarn, k, nil) {
				de.Logger.Warn(k.msg, "input", snippet(raw))
			}
			return nil
		}
		return []event{{data: parsed, raw: raw, scope: scope, seq: de.eventSeq.Add(1)}}
	}
	return flow.NewFlatMap(func(in any) []event {
		m, ok := in.(ack.Message)
		if !ok {
			return parse(in.(string)) //nolint:forcetypeassert
		}
		out := parse(m.Value)
		for i := range out {
			out[i].ack = m.Handle
		}
		m.Handle.Fork(len(out))
		return out
	}, parallelism)
}

func (de *DetectionEngine) newMatcher(parallelism int) streams.Flow {
	evalFn := de.evalMatchDirect
	if de.scopeRouter != nil {
		evalFn = de.evalMatchWithRouting
	}
	return trackedFlatMap(func(e event) []event {
		if len(e.data) == 0 {
			return nil
		}
		return evalFn(e)
	}, parallelism)
}

func (de *DetectionEngine) newExtMatcher(parallelism int) streams.Flow {
	return trackedFlatMap(func(e event) []event {
		return de.evalExtMatch(e)
	}, parallelism)
}

func (de *DetectionEngine) newAggregator() streams.Flow {
	return flow.NewFlatMap(func(w connector.WindowOutput[event]) []event {
		results := make([]event, 0, len(w.Groups))
		var start, end string
		if de.config.AtLeastOnce() {
			start, end = w.Start.UTC().Format(time.RFC3339Nano), w.End.UTC().Format(time.RFC3339Nano)
		}
		for groupKey, events := range w.Groups {
			rule := events[0].rule
			group := make([]map[string]any, len(events))
			var seq int64
			for i, e := range events {
				group[i] = e.data
				seq = max(seq, e.seq)
			}

			de.metrics.groupByProcessed.WithLabelValues(
				strconv.Itoa(int(rule.id)),
				string(rule.ruleType),
			).Inc()

			result, err := de.evalAggregation(rule.id, group, rule.aggregation)
			if err != nil {
				if de.logs.allow(slog.LevelError, logKey{msg: "aggregation error", ruleID: rule.id}, err) {
					de.Logger.Error("aggregation error", "rule_id", rule.id, "error", err)
				}
				continue
			}
			if !result {
				continue
			}

			projections := make(map[string]any, len(rule.groupBy)+len(rule.projections))
			if len(rule.projections) > 0 {
				de.evalProjections(rule.id, group, rule.projections, projections)
			}
			for _, fields := range rule.groupBy {
				maputil.SetNestedField(
					projections,
					fields,
					maputil.GetNestedField(group[0], fields),
				)
			}
			wb := &windowBounds{start: w.Start, end: w.End}
			if start != "" {
				wb.id = outputID(idKindWindow, rule.id, groupKey, start, end)
			}
			results = append(results, event{data: projections, rule: rule, seq: seq, window: wb, ack: w.Handle})
		}
		w.Handle.Fork(len(results))
		return results
	}, 1)
}

func (de *DetectionEngine) newCompositeEvaluator() streams.Flow {
	eventTimeExtractor := de.newEventTimeExtractor()
	return trackedFlatMap(func(e event) []event {
		var result []state.CompositeItem
		var err error

		group, ok := state.GroupKey(e.data, e.rule.groupBy)
		if !ok {
			return nil
		}

		// Optionally only store specific fields.
		partEvent := e.data
		if len(e.rule.store) != 0 {
			partEvent = storedFields(e.data, e.rule.store)
		}

		if e.rule.eventTime != nil {
			et := eventTimeExtractor(e)
			if et.IsZero() {
				return nil
			}
			result, err = de.evalETComposite(group, et, partEvent, e.rule)
		} else {
			result, err = de.evalComposite(group, partEvent, e.seq, e.rule)
		}
		if err != nil {
			if de.logs.allow(slog.LevelError, logKey{msg: "composite evaluation error", ruleID: e.rule.id}, err) {
				de.Logger.Error("composite evaluation error", "rule_id", e.rule.id, "error", err, de.debugAttr("event", e.data))
			}
			return nil
		}

		// Pattern not found.
		if result == nil {
			return nil
		}
		parts := de.rules[e.rule.id].CompositeDtx.Parts
		res := make(map[string]any)
		res[compositeKeyField] = group
		for i := range parts {
			field := parts[i].Name
			tmp := make(map[string]any)
			tmp["timestamp"] = result[i].Timestamp
			tmp["data"] = result[i].Event
			res[field] = tmp
		}
		return []event{{data: res, rule: e.rule, origin: e.position()}}
	}, 1)
}

func (de *DetectionEngine) newCompositeDuplicator() streams.Flow {
	return trackedFlatMap(func(e event) []event {
		parts := de.compositePartsByRule[e.rule.id]
		if len(parts) == 0 {
			return []event{e}
		}
		results := make([]event, 1, 1+len(parts))
		results[0] = e
		for _, part := range parts {
			results = append(results, event{data: e.data, scope: e.scope, rule: part, seq: e.seq, origin: e.position()})
		}
		return results
	}, 1)
}

// storedFields copies the given fields of data into a new nested map.
func storedFields(data map[string]any, store [][]string) map[string]any {
	m := make(map[string]any, len(store))
	for _, fields := range store {
		maputil.SetNestedField(m, fields, maputil.GetNestedField(data, fields))
	}
	return m
}
