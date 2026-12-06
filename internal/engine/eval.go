package engine

import (
	"fmt"
	"log/slog"
	"maps"
	"strings"
	"sync"
	"time"

	"github.com/expr-lang/expr/vm"

	"github.com/3vsms/inobi/internal/maputil"
	"github.com/3vsms/inobi/internal/ruleset"
)

func (de *DetectionEngine) evalMatchDirect(e event) []event {
	return de.doEvalMatch(e, de.matchRules)
}

func (de *DetectionEngine) evalMatchWithRouting(e event) []event {
	return de.doEvalMatch(e, de.matchRulesByScope[e.scope])
}

func (de *DetectionEngine) doEvalMatch(e event, matchRules []engineRule) []event {
	var events []event
	env := matchEnv{Event: e.data}
	for i := range matchRules {
		er := &matchRules[i]
		result, err := runExpr(er.match, env)
		if err != nil {
			de.metrics.exprEvaluationFailed.WithLabelValues(ruleLabel(er.id)).Inc()
			if de.logs.allow(slog.LevelError, logKey{msg: "match error", ruleID: er.id}, err) {
				de.Logger.Error("match error", "rule_id", er.id, "error", err, de.debugAttr("event", e.data))
			}
			continue
		}
		matched, ok := result.(bool)
		if !ok {
			de.metrics.exprNonBoolResult.WithLabelValues(ruleLabel(er.id)).Inc()
			if de.logs.allow(slog.LevelError, logKey{msg: "match returned non-bool", ruleID: er.id}, nil) {
				de.Logger.Error("match returned non-bool", "rule_id", er.id, "type", fmt.Sprintf("%T", result))
			}
			continue
		}
		if matched {
			ev := event{data: e.data, scope: e.scope, rule: er, seq: e.seq}
			if er.ruleType == ruleset.TypeAggregation && de.checkpointer != nil {
				ev.raw = e.raw
			}
			events = append(events, ev)
		}
	}
	return events
}

// extMatchState is the per-evaluation state of an extended match. It is
// pooled with its closures already bound, and its env is passed to expr by
// pointer, so an evaluation allocates neither.
type extMatchState struct {
	env         extMatchEnv
	projections map[string]any
	local       map[string]any
}

var extMatchStatePool = sync.Pool{New: func() any {
	s := &extMatchState{projections: make(map[string]any, 3), local: make(map[string]any, 3)}
	s.env.Local = s.local
	s.env.LocalSet = func(value any, field string) any {
		s.local[field] = value
		return value
	}
	s.env.Project = func(value any, field string) any {
		s.projections[field] = value
		return value
	}
	return s
}}

func (de *DetectionEngine) evalExtMatch(e event) []event {
	rule := e.rule
	s := extMatchStatePool.Get().(*extMatchState) //nolint:forcetypeassert // the pool only holds states
	s.env.Event = e.data
	s.env.UDF = de.udf
	defer func() {
		clear(s.projections)
		clear(s.local)
		s.env.Event = nil
		s.env.UDF = nil
		extMatchStatePool.Put(s)
	}()
	projections := s.projections

	for i := range rule.extMatch {
		result, err := runExpr(rule.extMatch[i], &s.env)
		if err != nil {
			de.metrics.exprEvaluationFailed.WithLabelValues(ruleLabel(rule.id)).Inc()
			k := logKey{msg: "extended_match error", ruleID: rule.id, attr: "index", value: i}
			if de.logs.allow(slog.LevelError, k, err) {
				de.Logger.Error(k.msg, "rule_id", rule.id, "index", i, "error", err, de.debugAttr("event", e.data))
			}
			return nil
		}
		matched, ok := result.(bool)
		if !ok {
			de.metrics.exprNonBoolResult.WithLabelValues(ruleLabel(rule.id)).Inc()
			k := logKey{msg: "extended_match returned non-bool", ruleID: rule.id, attr: "index", value: i}
			if de.logs.allow(slog.LevelError, k, nil) {
				de.Logger.Error(k.msg, "rule_id", rule.id, "index", i, "type", fmt.Sprintf("%T", result))
			}
			return nil
		}
		if !matched {
			return nil
		}
	}
	if len(projections) > 0 {
		newData := make(map[string]any, len(e.data)+len(projections))
		maps.Copy(newData, e.data)
		maps.Copy(newData, projections) // Projections can overwrite new event's fields
		e.data = newData
	}
	return []event{e}
}

func (de *DetectionEngine) evalAggregation(rid ruleset.RuleID, events []map[string]any, agg *vm.Program) (bool, error) {
	env := aggregationEnv{Events: events, UDF: de.udf}
	result, err := runExpr(agg, env)
	if err != nil {
		de.metrics.exprEvaluationFailed.WithLabelValues(ruleLabel(rid)).Inc()
		return false, err
	}
	matched, ok := result.(bool)
	if !ok {
		de.metrics.exprNonBoolResult.WithLabelValues(ruleLabel(rid)).Inc()
		return false, fmt.Errorf("expression must return bool, got %T", result)
	}
	return matched, nil
}

func (de *DetectionEngine) evalProjections(rid ruleset.RuleID, events []map[string]any,
	projections map[string]*vm.Program, target map[string]any) {
	env := projectionEnv{
		Events: events,
		UDF:    de.udf,
		Project: func(value any, field string) any {
			target[field] = value
			return value
		},
	}
	for field, expression := range projections {
		val, err := runExpr(expression, env)
		if err != nil {
			de.metrics.exprEvaluationFailed.WithLabelValues(ruleLabel(rid)).Inc()
			k := logKey{msg: "projection error", ruleID: rid, attr: "field", value: field}
			if de.logs.allow(slog.LevelError, k, err) {
				de.Logger.Error(k.msg, "rule_id", rid, "field", field, "error", err)
			}
			continue
		}
		target[field] = val
	}
}

func (de *DetectionEngine) newEventTimeExtractor() func(event) time.Time {
	return func(e event) time.Time {
		er := e.rule
		tsFieldVal := maputil.GetNestedField(e.data, er.eventTime.field)
		if tsFieldVal == nil {
			de.metrics.eventTimeParsingFailed.WithLabelValues(ruleLabel(er.id), "field_not_found").Inc()
			k := logKey{msg: "event time field not found, discarding event", ruleID: er.id}
			if de.logs.allow(slog.LevelWarn, k, nil) {
				de.Logger.Warn(k.msg, "rule_id", er.id, "field", strings.Join(er.eventTime.field, "."))
			}
			return time.Time{}
		}
		switch val := tsFieldVal.(type) {
		case string:
			ts, err := time.Parse(er.eventTime.layout, val)
			if err != nil {
				de.metrics.eventTimeParsingFailed.WithLabelValues(ruleLabel(er.id), "parsing_error").Inc()
				k := logKey{msg: "event time parse error, discarding event", ruleID: er.id}
				if de.logs.allow(slog.LevelWarn, k, err) {
					de.Logger.Warn(k.msg, "rule_id", er.id, "layout", er.eventTime.layout, "value", snippet(val), "error", err)
				}
				return time.Time{}
			}
			return ts
		default:
			de.metrics.eventTimeParsingFailed.WithLabelValues(ruleLabel(er.id), "unsupported_data_type").Inc()
			k := logKey{msg: "unsupported event time type, discarding event", ruleID: er.id}
			if de.logs.allow(slog.LevelWarn, k, nil) {
				de.Logger.Warn(k.msg, "rule_id", er.id, "field", strings.Join(er.eventTime.field, "."), "type", fmt.Sprintf("%T", val))
			}
			return time.Time{}
		}
	}
}
