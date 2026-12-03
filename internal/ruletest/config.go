package ruletest

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/tidwall/gjson"

	"github.com/3vsms/inobi/internal/loader"
	"github.com/3vsms/inobi/internal/ruleset"
)

// tidField is injected to each test event to track which test case generated it.
// tidsField is projected to aggregation alerts for the same purpose.
// The RuleTestSink uses these fields to match alerts with test cases.
const (
	tidField  = "_inobi_test_id"
	tidsField = "_inobi_test_ids"
)

type testCaseID int

// testConfig represents a loaded YAML test file.
type testConfig struct {
	RuleID           ruleset.RuleID    `yaml:"rule_id" validate:"required"`
	Requires         []string          `yaml:"requires"`
	EventTimeSample  string            `yaml:"event_time_sample"`
	EventTimeSamples map[string]string `yaml:"event_time_samples"`
	RawTestCases     []testCase        `yaml:"tests" validate:"required,min=1,dive"`

	cases              map[testCaseID]*testCase               `yaml:"-"`
	rule               *ruleset.Rule                          `yaml:"-"`
	hasRiskTests       bool                                   `yaml:"-"`
	alertForced        bool                                   `yaml:"-"`
	aggEventTime       *ruleset.EventTime                     `yaml:"-"`
	compositeEventTime map[string]*ruleset.CompositeEventTime `yaml:"-"`
}

// testCase represents a specific test case loaded from a YAML test file.
type testCase struct {
	id testCaseID `yaml:"-"`

	Name         string         `yaml:"name" validate:"required"`
	Events       []string       `yaml:"events" validate:"required,min=1"`
	ExpectAlert  *bool          `yaml:"expect_alert" validate:"required"`
	ExpectFields map[string]any `yaml:"expect_fields"`
	ExpectRisk   []expectedRisk `yaml:"expect_risk"`

	alerted      bool             `yaml:"-"`
	alert        map[string]any   `yaml:"-"`
	alertJSON    string           `yaml:"-"`
	riskContribs []map[string]any `yaml:"-"`
	failReason   string           `yaml:"-"`
	passed       bool             `yaml:"-"`
}

type expectedRisk struct {
	EntityType  string `yaml:"entity_type" validate:"required"`
	EntityValue string `yaml:"entity_value" validate:"required"`
}

func loadTests(dir string, rules map[ruleset.RuleID]*ruleset.Rule, deprecated map[ruleset.RuleID]struct{}) (map[ruleset.RuleID]*testConfig, []ruleset.RuleID, error) {
	cfgs := make(map[ruleset.RuleID]*testConfig)
	var skipped []ruleset.RuleID
	files, err := loader.ListYAMLFiles(dir)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to read from tests directory: %w", err)
	}
	for _, file := range files {
		cfg, skip, err := loadTest(file, rules, deprecated)
		if err != nil {
			return nil, nil, err
		}
		if skip {
			skipped = append(skipped, cfg.RuleID)
			continue
		}
		if _, ok := cfgs[cfg.RuleID]; ok {
			return nil, nil, fmt.Errorf(
				"duplicate test rule ID reference encountered: %d (%v)", cfg.RuleID, file,
			)
		}
		cfgs[cfg.RuleID] = cfg
	}
	return cfgs, skipped, nil
}

func loadTest(file string, rules map[ruleset.RuleID]*ruleset.Rule, deprecated map[ruleset.RuleID]struct{}) (*testConfig, bool, error) {
	var cfg testConfig
	if err := loader.LoadYAMLFile(file, &cfg, true); err != nil {
		return nil, false, fmt.Errorf("failed to load test: %w", err)
	}
	if _, ok := deprecated[cfg.RuleID]; ok {
		return &cfg, true, nil
	}
	var ok bool
	if cfg.rule, ok = rules[cfg.RuleID]; !ok {
		return nil, false, fmt.Errorf("test %s references unknown rule ID: %d", file, cfg.RuleID)
	}
	if err := validateTestConfig(cfg); err != nil {
		return nil, false, fmt.Errorf("failed to load test: %s: %w", file, err)
	}
	for _, tc := range cfg.RawTestCases {
		if len(tc.ExpectRisk) > 0 {
			cfg.hasRiskTests = true
			break
		}
	}
	normalizeRule(cfg.rule, &cfg)
	enrichRule(cfg.rule)

	var err error
	cfg.cases, _, err = buildTestCases(cfg.RawTestCases)
	if err != nil {
		return nil, false, fmt.Errorf("test %s: %w", file, err)
	}
	return &cfg, false, nil
}

func validateTestConfig(cfg testConfig) error {
	var err error
	switch cfg.rule.Type {
	case ruleset.TypeEvent:
		err = validateEventCfg(cfg)
	case ruleset.TypeAggregation:
		err = validateAggCfg(cfg)
	case ruleset.TypeComposite:
		err = validateCompositeCfg(cfg)
	default:
		err = fmt.Errorf("test references unknown rule type: %v", cfg.rule.Type)
	}
	return err
}

func validateEventCfg(cfg testConfig) error {
	if cfg.EventTimeSample != "" {
		return errors.New("event rule test cannot define event_time_sample")
	}
	if len(cfg.EventTimeSamples) != 0 {
		return errors.New("event rule test cannot define event_time_samples")
	}
	return nil
}

func validateAggCfg(cfg testConfig) error {
	if len(cfg.EventTimeSamples) != 0 {
		return errors.New("aggregation rule test cannot define event_time_samples")
	}
	return nil
}

func validateCompositeCfg(cfg testConfig) error {
	if cfg.EventTimeSample != "" {
		return errors.New("composite rule test cannot define event_time_sample")
	}
	parts := cfg.rule.CompositeDtx.Parts
	for sampleName := range cfg.EventTimeSamples {
		ok := false
		for i := range parts {
			if sampleName == parts[i].Name {
				ok = true
				break
			}
		}
		if !ok {
			return fmt.Errorf("event_time_samples references unknown part: %s", sampleName)
		}
	}
	return nil
}

func normalizeRule(rule *ruleset.Rule, cfg *testConfig) {
	switch rule.Type {
	case ruleset.TypeEvent:
		rule.EventDtx.Timeout = 0

	case ruleset.TypeAggregation:
		cfg.aggEventTime = rule.AggDtx.EventTime
		rule.AggDtx.EventTime = nil
		rule.AggDtx.Slide = rule.AggDtx.Timespan
		rule.AggDtx.Timeout = 0

	case ruleset.TypeComposite:
		cfg.compositeEventTime = make(map[string]*ruleset.CompositeEventTime)
		parts := rule.CompositeDtx.Parts
		for i := range parts {
			if parts[i].EventTime != nil {
				cfg.compositeEventTime[parts[i].Name] = parts[i].EventTime
				parts[i].EventTime = nil
			}
		}
		rule.CompositeDtx.Timeout = 0
	}

	if cfg.hasRiskTests && !rule.AlertEnabled() {
		cfg.alertForced = true
		alert := true
		rule.Alert = &alert
	}
}

// enrichRule makes test IDs visible to the test sink.
func enrichRule(rule *ruleset.Rule) {
	// Event rules do not need any special handling.
	switch rule.Type {
	case ruleset.TypeAggregation:
		if len(rule.AggDtx.Projections) == 0 {
			rule.AggDtx.Projections = make(map[string]string)
		}
		rule.AggDtx.Projections[tidsField] = fmt.Sprintf("uniq(map(events, {.%v}))", tidField)

	case ruleset.TypeComposite:
		parts := rule.CompositeDtx.Parts
		for i := range parts {
			if len(parts[i].Store) != 0 {
				parts[i].Store = append(parts[i].Store, []string{tidField})
			}
		}
	}
}

func unsatisfiedRequires(requires []string, satisfied map[string]struct{}) []string {
	var missing []string
	for _, r := range requires {
		if _, ok := satisfied[r]; !ok {
			missing = append(missing, r)
		}
	}
	return missing
}

func buildTestCases(rawCases []testCase) (map[testCaseID]*testCase, bool, error) {
	result := make(map[testCaseID]*testCase)
	hasRisk := false
	for tid, test := range rawCases {
		var err error
		test.id = testCaseID(tid)
		if len(test.ExpectRisk) > 0 {
			hasRisk = true
		}

		// Inject TID to all test events.
		if test.Events, err = enrichTestEvents(test.Events, test.id); err != nil {
			return nil, false, fmt.Errorf("\"%s\": %w", test.Name, err)
		}
		result[test.id] = &test
	}
	return result, hasRisk, nil
}

// enrichTestEvents injects the test ID to each event's JSON for test tracking.
func enrichTestEvents(events []string, tid testCaseID) ([]string, error) {
	enriched := make([]string, 0, len(events))
	for _, e := range events {
		if !gjson.Valid(e) {
			return nil, fmt.Errorf("invalid test event JSON: %v", e)
		}
		parsed, ok := gjson.Parse(e).Value().(map[string]any)
		if !ok {
			return nil, fmt.Errorf("failed to parse test event JSON: %v", e)
		}
		if _, ok := parsed[tidField]; ok {
			return nil, fmt.Errorf("%v field is reserved for test logic", tidField)
		}
		if _, ok := parsed[tidsField]; ok {
			return nil, fmt.Errorf("%v field is reserved for test logic", tidsField)
		}
		parsed[tidField] = tid

		jsonBytes, err := json.Marshal(parsed)
		if err != nil {
			return nil, fmt.Errorf("error marshaling test event JSON: %w", err)
		}
		enriched = append(enriched, string(jsonBytes))
	}
	return enriched, nil
}
