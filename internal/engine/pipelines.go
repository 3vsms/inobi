package engine

import (
	"strconv"
	"sync"

	"github.com/3vsms/inobi/internal/connector"
	"github.com/3vsms/inobi/internal/ruleset"
	"github.com/3vsms/inobi/internal/state"
	"github.com/3vsms/inobi/internal/streams"
	"github.com/3vsms/inobi/internal/streams/flow"
)

func (de *DetectionEngine) buildIngestPipeline(source streams.Source) (streams.Flow, error) {
	parse := de.newParser(*de.config.Concurrency.ParseWorkers)
	if de.config.Input.Throttle.Enabled {
		throttle, err := de.newThrottle()
		if err != nil {
			return nil, err
		}
		return source.Via(throttle).Via(parse), nil
	}
	return source.Via(parse), nil
}

func (de *DetectionEngine) buildMatchPipeline(input streams.Flow) []streams.Flow {
	const predicateTrue int = 0
	predicate := func(e event) bool {
		return e.rule.extMatch != nil
	}
	match := input.Via(de.newMatcher(*de.config.Concurrency.MatchWorkers))
	split := flow.Split(match, predicate)
	extMatch := de.newExtMatcher(*de.config.Concurrency.ExtMatchWorkers)
	merge := flow.Merge(split[predicateTrue].Via(extMatch), split[1])

	// Route events by rule type into separate processing pipelines.
	return route(merge, typeRouter, typeRouteCount)
}

func (de *DetectionEngine) buildAggregationPipeline(input streams.Flow) (streams.Flow, error) {
	aggRules := make(map[ruleset.RuleID]*engineRule)
	for i := range de.matchRules {
		if de.matchRules[i].ruleType == ruleset.TypeAggregation {
			aggRules[de.matchRules[i].id] = &de.matchRules[i]
		}
	}
	ruleIndices := indexRules(aggRules)

	var restored map[ruleset.RuleID]*connector.WindowState[event]
	if de.checkpointer != nil {
		var err error
		if restored, err = de.restoreWindows(aggRules); err != nil {
			return nil, err
		}
	}
	// Split input into per-rule flows
	ruleFlows := route(input, newRuleRouter(ruleIndices), len(ruleIndices))

	etExtractor := de.newEventTimeExtractor()
	groupKey := func(e event) (string, bool) {
		return state.GroupKey(e.data, e.rule.groupBy)
	}
	// Per-rule flows: window -> process
	pipelines := make([]streams.Flow, len(ruleIndices))
	for rid, i := range ruleIndices {
		rule := aggRules[rid]
		opts := connector.WindowOpts[event]{GroupKey: groupKey}
		if rule.eventTime != nil {
			opts.EventTime = etExtractor
			opts.AllowedLateness = rule.eventTime.allowedLateness
			opts.OnLate = func(e event) {
				de.metrics.lateEventsDropped.WithLabelValues(strconv.Itoa(int(e.rule.id))).Inc()
			}
		}
		if de.config.AtLeastOnce() {
			opts.Admit = admitWindow
		}
		var aw *aggWindow
		if de.checkpointer != nil {
			aw = newAggWindow(rule)
			opts.Snapshots = true
			opts.Tracker = aw.tracker
			opts.KeepOnClose = true
			opts.Restore = restored[rid]
			opts.InputQuiet = de.inputQuiet
		}
		window := connector.NewWindow(rule.timespan, rule.slide, opts)
		if aw != nil {
			aw.window = window
			de.checkpointer.windows = append(de.checkpointer.windows, aw)
		}
		pipelines[i] = ruleFlows[i].Via(window).Via(de.newAggregator())
	}
	return flow.Merge(pipelines...), nil
}

func (de *DetectionEngine) buildCompositePipeline(input streams.Flow) (streams.Flow, streams.Flow) {
	if len(de.compositePartsByRule) == 0 {
		noop := flow.NewPassThrough()
		close(noop.In())
		return input, noop
	}
	duplicated := input.Via(de.newCompositeDuplicator())
	isCompositeEvent := func(e event) bool {
		return e.rule.ruleType == ruleset.TypeComposite
	}
	split := flow.Split(duplicated, isCompositeEvent)
	workers := *de.config.Concurrency.CompositeWorkers
	if workers == 1 {
		return split[1], split[0].Via(de.newCompositeEvaluator())
	}
	// Each group is owned by one worker, so its events stay in order.
	shards := route(split[0], newCompositeShardRouter(workers), workers)
	evaluated := make([]streams.Flow, workers)
	for i := range shards {
		evaluated[i] = shards[i].Via(de.newCompositeEvaluator())
	}
	return split[1], flow.Merge(evaluated...)
}

func (de *DetectionEngine) buildAlertPipeline(input streams.Flow) streams.Flow {
	output := flow.NewFilter(func(e event) bool {
		if !de.producesOutput(e) {
			e.ack.Done()
			return false
		}
		return true
	}, 1)
	alert := de.newAlerter()
	risk := de.newRiskProcessor()
	timeout := de.newSuppressor()
	return input.Via(output).Via(alert).Via(risk).Via(timeout)
}

func (de *DetectionEngine) producesOutput(e event) bool {
	if e.rule.alertEnabled {
		return true
	}
	return de.riskEngine != nil && len(e.rule.riskEntries) > 0
}

func (de *DetectionEngine) buildSinkPipeline(lc *Lifecycle, wg *sync.WaitGroup,
	input streams.Flow, sinks []streams.Sink) {
	fan, upstreamDone := fanOut(input, len(de.config.Outputs))
	wg.Go(func() { <-upstreamDone })
	filterMarshalers := de.newFilterMarshalers()
	buffers := de.newBufferFlows(lc.Delivery)
	for i := range sinks {
		wg.Go(func() {
			pipeline := fan[i].Via(filterMarshalers[i])
			if buffers[i] != nil {
				pipeline = pipeline.Via(buffers[i])
			}
			pipeline.To(sinks[i])
			select {
			case <-lc.Ingest.Done():
				de.Logger.Debug("sink finished processing",
					"index", i,
					"type", de.config.Outputs[i].Type)
			default:
				de.Logger.Error("sink terminated unexpectedly",
					"index", i,
					"type", de.config.Outputs[i].Type)
				lc.StopIngest()
			}
		})
	}
}
