package ruletest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/tidwall/gjson"

	"github.com/3vsms/inobi/internal/maputil"
	"github.com/3vsms/inobi/internal/ruleset"
	"github.com/3vsms/inobi/internal/streams"
	"github.com/3vsms/inobi/internal/streams/flow"
)

type testSource struct {
	cfg       *testConfig
	out       chan any
	ctx       context.Context
	ctxCancel context.CancelFunc
	logger    slog.Logger
}

func newTestSource(ctx context.Context, cancel context.CancelFunc, cfg *testConfig,
	logger slog.Logger) (*testSource, error) {
	if cfg == nil {
		return nil, errors.New("failed to initialize test source: no tests found")
	}
	testSource := &testSource{
		cfg:       cfg,
		out:       make(chan any),
		ctx:       ctx,
		ctxCancel: cancel,
		logger:    logger,
	}
	go testSource.process()
	return testSource, nil
}

func (ts *testSource) process() {
	defer close(ts.out)
	for tid := range ts.cfg.cases {
		select {
		case <-ts.ctx.Done():
			ts.logger.Info("context canceled", slog.Any("error", ts.ctx.Err()))
			return
		default:
			for _, e := range ts.cfg.cases[tid].Events {
				if len(e) > 0 {
					ts.out <- e
				}
			}
		}
	}
	ts.ctxCancel()
}

// Via asynchronously streams data to the given Flow and returns it.
func (ts *testSource) Via(operator streams.Flow) streams.Flow {
	flow.DoStream(ts, operator)
	return operator
}

// Out returns the output channel of the test source.
func (ts *testSource) Out() <-chan any {
	return ts.out
}

type testSink struct {
	cfg         *testConfig
	results     chan<- result
	printPassed bool
	verbosity   int
	in          chan any
	done        chan struct{}
}

type result struct {
	Passed int
	Total  int
}

type alertData struct {
	rid   ruleset.RuleID
	tid   testCaseID
	tids  []testCaseID
	event map[string]any
	full  map[string]any
}

// UnmarshalJSON extracts rule ID and test ID(s) from an alert.
// Event rule alerts carry a single test ID. Aggregation and composite alerts
// carry one per contributing event, so they can span several test cases.
func (a *alertData) UnmarshalJSON(data []byte) error {
	if err := json.Unmarshal(data, &a.full); err != nil {
		return fmt.Errorf("failed to unmarshal full alert: %w", err)
	}
	var meta struct {
		Rule struct {
			ID   float64 `json:"id"`
			Type string  `json:"type"`
		} `json:"rule"`
		Event struct {
			TestID  float64   `json:"_inobi_test_id,omitempty"`
			TestIDs []float64 `json:"_inobi_test_ids,omitempty"`
		} `json:"event"`
	}
	if err := json.Unmarshal(data, &meta); err != nil {
		return fmt.Errorf("failed to unmarshal alert metadata: %w", err)
	}

	var event struct {
		Event map[string]any `json:"event"`
	}
	if err := json.Unmarshal(data, &event); err != nil {
		return fmt.Errorf("failed to unmarshal alert event: %w", err)
	}

	switch ruleset.RuleType(meta.Rule.Type) {
	case ruleset.TypeEvent:
		a.tid = testCaseID(meta.Event.TestID)
	case ruleset.TypeAggregation:
		a.tids = make([]testCaseID, 0, len(meta.Event.TestIDs))
		for _, tid := range meta.Event.TestIDs {
			a.tids = append(a.tids, testCaseID(tid))
		}
	case ruleset.TypeComposite:
		// Composite alerts contain sub-events, each with their own test IDs.
		// Extract unique test IDs to determine which test(s) contributed.
		distinct := make(map[testCaseID]struct{})
		for _, subAny := range event.Event {
			var (
				ok       bool
				branch   map[string]any
				data     map[string]any
				tidFloat float64
			)
			if branch, ok = subAny.(map[string]any); !ok {
				continue
			}
			if data, ok = branch["data"].(map[string]any); !ok {
				continue
			}
			if tidFloat, ok = data[tidField].(float64); !ok {
				continue
			}
			distinct[testCaseID(tidFloat)] = struct{}{}
		}
		a.tids = make([]testCaseID, 0, len(distinct))
		for tid := range distinct {
			a.tids = append(a.tids, tid)
		}
	}
	a.rid = ruleset.RuleID(meta.Rule.ID)
	a.event = event.Event
	return nil
}

func (a *alertData) riskContribs() []map[string]any {
	raw, ok := a.full["risk"]
	if !ok {
		return nil
	}
	arr, ok := raw.([]any)
	if !ok {
		return nil
	}
	contribs := make([]map[string]any, 0, len(arr))
	for _, item := range arr {
		if m, ok := item.(map[string]any); ok {
			contribs = append(contribs, m)
		}
	}
	return contribs
}

func newTestSink(cfg *testConfig, results chan<- result,
	printPassed bool, verbosity int) *testSink {
	testSink := &testSink{
		cfg:         cfg,
		results:     results,
		printPassed: printPassed,
		verbosity:   verbosity,
		in:          make(chan any),
		done:        make(chan struct{}),
	}
	go testSink.process()
	return testSink
}

func (ts *testSink) process() {
	defer close(ts.done)
	rule := ts.cfg.rule
	fmt.Printf("Testing: \"%v\" (%v)\n", rule.Title, rule.ID)

	for elem := range ts.in {
		var alert alertData
		//nolint:forcetypeassert
		if err := json.Unmarshal([]byte(elem.(string)), &alert); err != nil {
			fmt.Fprintf(os.Stderr, "error: %v", err)
			break
		}
		// Drop alerts caused by other rules
		if alert.rid != rule.ID {
			continue
		}

		switch rule.Type {
		case ruleset.TypeEvent:
			tCase := ts.cfg.cases[alert.tid]
			tCase.alert = alert.full
			tCase.alertJSON = elem.(string) //nolint:forcetypeassert
			tCase.alerted = true
			tCase.riskContribs = alert.riskContribs()
			if *tCase.ExpectAlert {
				tCase.failReason = compareExpectedFields(tCase.ExpectFields, alert.event)
			}

		case ruleset.TypeAggregation, ruleset.TypeComposite:
			count := len(alert.tids)
			if count == 0 {
				continue
			}
			tCase := ts.cfg.cases[alert.tids[0]]
			tCase.alert = alert.full
			tCase.alertJSON = elem.(string) //nolint:forcetypeassert
			tCase.alerted = true
			tCase.riskContribs = alert.riskContribs()
			if count > 1 {
				tCase.failReason = fmt.Sprintf(
					"alert contains events from multiple tests: %v",
					alert.tids,
				)
				continue
			}
			if *tCase.ExpectAlert {
				tCase.failReason = compareExpectedFields(tCase.ExpectFields, alert.event)
			}
		}
	}
	sortedTids := ts.processTests()
	ts.printResults(sortedTids)
}

func compareExpectedFields(want map[string]any, got map[string]any) string {
	for field, wantVal := range want {
		gotVal := got[field]
		switch wantTyped := wantVal.(type) {
		case map[string]any:
			// Recurse into nested maps
			gotMap, ok := gotVal.(map[string]any)
			if !ok {
				return fmt.Sprintf(
					"expect_fields: mismatch %v: expected map, got %v (%T)",
					field, gotVal, gotVal,
				)
			}
			if reason := compareExpectedFields(wantTyped, gotMap); reason != "" {
				return reason
			}
		default:
			if b, err := json.Marshal(wantVal); err == nil {
				_ = json.Unmarshal(b, &wantVal)
			}
			if !reflect.DeepEqual(wantVal, gotVal) {
				return fmt.Sprintf(
					"expect_fields: mismatch %v: %[2]v (%[2]T) vs. %[3]v (%[3]T)",
					field, wantVal, gotVal,
				)
			}
		}
	}
	return ""
}

func (ts *testSink) processTests() []testCaseID {
	tids := make([]testCaseID, 0, len(ts.cfg.cases))
	for tid, tCase := range ts.cfg.cases {
		tids = append(tids, tid)

		hasRiskExpect := len(tCase.ExpectRisk) > 0
		// When risk tests are present, alerting is forced internally for the rule.
		// An alert firing while expect_alert is false is expected - the rule
		// matched but wouldn't alert in production.
		forcedAlert := ts.cfg.alertForced && !*tCase.ExpectAlert && tCase.alerted
		alertedCorrectly := *tCase.ExpectAlert == tCase.alerted
		if !alertedCorrectly && !forcedAlert {
			if *tCase.ExpectAlert {
				tCase.failReason = "expect_alert: alert did not fire"
			} else {
				tCase.failReason = "expect_alert: alert fired unexpectedly"
			}
		}

		if tCase.failReason == "" && hasRiskExpect {
			if !tCase.alerted {
				tCase.failReason = "expect_risk: rule did not match"
			} else {
				tCase.failReason = compareExpectedRisk(tCase.ExpectRisk, tCase.riskContribs)
			}
		}

		tCase.passed = tCase.failReason == ""
	}

	if ts.cfg.EventTimeSample != "" && ts.cfg.aggEventTime != nil {
		tid := testCaseID(len(ts.cfg.cases))
		tids = append(tids, tid)
		tCase := &testCase{Name: "event_time_sample"}

		et := ts.cfg.aggEventTime
		err := ts.validateEventTime(ts.cfg.EventTimeSample, et.Field, et.Layout)
		if err != nil {
			tCase.failReason = fmt.Sprintf("%s", err)
		} else {
			tCase.passed = true
		}
		ts.cfg.cases[tid] = tCase
	}

	if len(ts.cfg.EventTimeSamples) != 0 && len(ts.cfg.compositeEventTime) != 0 {
		sampleIdx := 0
		for name, sample := range ts.cfg.EventTimeSamples {
			id := testCaseID(len(ts.cfg.cases) + sampleIdx)
			tids = append(tids, id)
			tCase := &testCase{Name: fmt.Sprintf("event_time_samples: %v", name)}

			et := ts.cfg.compositeEventTime[name]
			err := ts.validateEventTime(sample, et.Field, et.Layout)
			if err != nil {
				tCase.failReason = fmt.Sprintf("%s", err)
			} else {
				tCase.passed = true
			}
			ts.cfg.cases[id] = tCase
		}
	}
	slices.Sort(tids)
	return tids
}

func compareExpectedRisk(want []expectedRisk, got []map[string]any) string {
	for _, exp := range want {
		found := false
		for _, contrib := range got {
			et, _ := contrib["entity_type"].(string)
			ev, _ := contrib["entity_value"].(string)
			if et == exp.EntityType && ev == exp.EntityValue {
				found = true
				break
			}
		}
		if !found {
			if len(got) == 0 {
				return fmt.Sprintf(
					"expect_risk: no risk contributions produced (expected %s:%s)",
					exp.EntityType, exp.EntityValue,
				)
			}
			var actual []string
			for _, c := range got {
				et, _ := c["entity_type"].(string)
				ev, _ := c["entity_value"].(string)
				actual = append(actual, fmt.Sprintf("%s:%s", et, ev))
			}
			return fmt.Sprintf(
				"expect_risk: %s:%s not found in contributions %v",
				exp.EntityType, exp.EntityValue, actual,
			)
		}
	}
	return ""
}

func (ts *testSink) printEventTimeWarning(indent string) {
	if ts.cfg.EventTimeSample != "" && ts.cfg.aggEventTime == nil {
		fmt.Printf(
			"\n%vWarning: test configures event_time_sample, but rule doesn't define event_time\n",
			indent,
		)
	}
	if ts.cfg.EventTimeSample == "" && ts.cfg.aggEventTime != nil {
		fmt.Printf(
			"\n%vWarning: rule defines event_time, but test doesn't configure event_time_sample\n",
			indent,
		)
	}
	if len(ts.cfg.EventTimeSamples) != 0 && len(ts.cfg.compositeEventTime) == 0 {
		fmt.Printf(
			"\n%vWarning: test configures event_time_samples, but rule doesn't define event_time\n",
			indent,
		)
	}
	if len(ts.cfg.EventTimeSamples) == 0 && len(ts.cfg.compositeEventTime) != 0 {
		fmt.Printf(
			"\n%vWarning: rule defines event_time, but test doesn't configure event_time_samples\n",
			indent,
		)
	}
}

func (ts *testSink) validateEventTime(sample string, field []string, layout string) error {
	parsed, ok := gjson.Parse(sample).Value().(map[string]any)
	if !ok {
		return fmt.Errorf("failed to parse sample JSON: %s", sample)
	}
	tsFieldVal := maputil.GetNestedField(parsed, field)
	if tsFieldVal == nil {
		return fmt.Errorf("sample doesn't contain timestamp field: %s", strings.Join(field, "."))
	}
	timestamp, ok := tsFieldVal.(string)
	if !ok {
		return fmt.Errorf("sample timestamp field must be string - got: %T", tsFieldVal)
	}
	if _, err := time.Parse(layout, timestamp); err != nil {
		return fmt.Errorf("failed to parse sample timestamp: %s: %w", timestamp, err)
	}
	return nil
}

func (ts *testSink) printResults(tids []testCaseID) {
	indent := "   "
	cases := ts.cfg.cases
	var failed int

	firstPass := true
	lastIdx := len(tids) - 1
	if ts.printPassed {
		for i, tid := range tids {
			tCase := cases[tid]
			if tCase.passed {
				if firstPass {
					firstPass = false
					fmt.Println()
				}
				fmt.Printf("%vPassed: \"%v\"\n", indent, tCase.Name)
				ts.printAlertJSON(tCase, indent, i != lastIdx)
			}
		}
	}

	ts.printEventTimeWarning(indent)

	firstFail := true
	for i, tid := range tids {
		tCase := cases[tid]
		if !tCase.passed {
			failed++
			if firstFail {
				firstFail = false
				fmt.Println()
			}
			fmt.Printf("%vFailed: \"%v\" - %v\n", indent, tCase.Name, tCase.failReason)
			ts.printAlertJSON(tCase, indent, i != lastIdx)
		}
	}

	result := result{Passed: len(cases) - failed, Total: len(cases)}
	fmt.Printf("\n%vResult: %v/%v tests passed\n", indent, result.Passed, result.Total)
	ts.results <- result
}

func (ts *testSink) printAlertJSON(tCase *testCase, indent string, newline bool) {
	if !tCase.alerted || ts.verbosity == 0 {
		return
	}
	if ts.cfg.alertForced && !*tCase.ExpectAlert {
		return
	}
	output := tCase.alertJSON
	if ts.verbosity >= 2 {
		var buf bytes.Buffer
		if err := json.Indent(&buf, []byte(output), indent, indent); err == nil {
			output = buf.String()
		}
	}
	fmt.Printf("%v -> %v\n", indent, output)
	if newline {
		fmt.Println()
	}
}

// In returns the input channel of the test sink.
func (ts *testSink) In() chan<- any {
	return ts.in
}

// AwaitCompletion blocks until the test sink has finished processing.
func (ts *testSink) AwaitCompletion() {
	<-ts.done
}
