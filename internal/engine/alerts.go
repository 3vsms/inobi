package engine

import (
	"errors"
	"log/slog"
	"time"

	"github.com/3vsms/inobi/internal/config"
	"github.com/3vsms/inobi/internal/ruleset"
	"github.com/3vsms/inobi/internal/state"
	"github.com/3vsms/inobi/internal/streams"
	"github.com/3vsms/inobi/internal/streams/flow"
)

type timeoutParams struct {
	timeout        time.Duration
	group          string
	emitSuppressed bool
}

func (de *DetectionEngine) newAlerter() streams.Flow {
	return flow.NewMap(func(e event) alert {
		now := time.Now()
		pos := e.position()
		a := alert{
			Rule:      de.rules[e.rule.id],
			Event:     e.data,
			Timestamp: now.Format(time.RFC3339),
			origin:    pos,
			ack:       e.ack,
		}
		if e.window != nil {
			a.ID = e.window.id
			a.Window = &alertWindow{
				Start: e.window.start.Format(time.RFC3339),
				End:   e.window.end.Format(time.RFC3339),
			}
		} else if pos != "" {
			a.ID = outputID(idKindAlert, e.rule.id, pos)
		}
		return a
	}, 1)
}

func (de *DetectionEngine) newSuppressor() streams.Flow {
	return trackedFlatMap(func(msg sinkMessage) []sinkMessage {
		if msg.Type != config.EventTypeAlerts {
			return []sinkMessage{msg}
		}
		a := msg.Alert
		emitAlert := func() []sinkMessage {
			de.metrics.alertsGenerated.Inc()
			return []sinkMessage{msg}
		}
		p, err := getTimeoutParams(*a)
		if errors.Is(err, errMissingTimeoutKey) {
			de.Logger.Debug("alert not suppressed: timeout key field missing", "rule_id", a.Rule.ID)
			return emitAlert()
		}
		if err != nil {
			de.logTimeoutError(a, err)
			return emitAlert()
		}
		if p.timeout == 0 {
			return emitAlert()
		}

		suppressed, err := de.state.Timeouts().Check(a.Rule.ID, p.group, p.timeout)
		if err != nil {
			de.logTimeoutError(a, err)
			return emitAlert()
		}
		if !suppressed {
			return emitAlert()
		}
		de.metrics.alertsSuppressed.Inc()
		if p.emitSuppressed {
			a.Suppressed = true
			return []sinkMessage{msg}
		}
		return nil
	}, 1)
}

var errMissingTimeoutKey = errors.New("timeout key field missing")

func (de *DetectionEngine) logTimeoutError(a *alert, err error) {
	if de.logs.allow(slog.LevelError, logKey{msg: "timeout operation failed", ruleID: a.Rule.ID}, err) {
		de.Logger.Error("timeout operation failed", "rule_id", a.Rule.ID, "error", err, de.debugAttr("alert", a))
	}
}

func getTimeoutParams(a alert) (timeoutParams, error) {
	var (
		p  timeoutParams
		ok = true
	)
	switch a.Rule.Type {
	case ruleset.TypeEvent:
		p.timeout = a.Rule.EventDtx.Timeout
		p.emitSuppressed = a.Rule.EventDtx.EmitSuppressed
		p.group, ok = state.GroupKey(a.Event, a.Rule.EventDtx.TimeoutBy)

	case ruleset.TypeAggregation:
		p.timeout = a.Rule.AggDtx.Timeout
		p.emitSuppressed = a.Rule.AggDtx.EmitSuppressed
		p.group, ok = state.GroupKey(a.Event, a.Rule.AggDtx.GroupBy)

	case ruleset.TypeComposite:
		p.timeout = a.Rule.CompositeDtx.Timeout
		p.emitSuppressed = a.Rule.CompositeDtx.EmitSuppressed
		switch val := a.Event[compositeKeyField].(type) {
		case string:
			p.group = val
		default:
			return timeoutParams{}, errors.New("composite_key is of wrong type")
		}
	case ruleset.TypeRisk:
		return timeoutParams{}, nil
	default:
		return timeoutParams{}, errors.New("unknown rule type")
	}
	if p.timeout != 0 && !ok {
		return timeoutParams{}, errMissingTimeoutKey
	}
	return p, nil
}
