// Package ruleset handles loading and basic validation of rules.
package ruleset

import (
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/3vsms/inobi/internal/loader"
	"github.com/goccy/go-yaml"
)

type RuleType string

const (
	TypeEvent       RuleType = "event"
	TypeAggregation RuleType = "aggregation"
	TypeComposite   RuleType = "composite"
	TypeRisk        RuleType = "risk"
)

type RuleLevel string

const (
	LevelCritical RuleLevel = "critical"
	LevelHigh     RuleLevel = "high"
	LevelMedium   RuleLevel = "medium"
	LevelLow      RuleLevel = "low"
	LevelInfo     RuleLevel = "info"
)

type RuleStatus string

const (
	StatusStable       RuleStatus = "stable"
	StatusExperimental RuleStatus = "experimental"
	StatusTesting      RuleStatus = "testing"
	StatusDeprecated   RuleStatus = "deprecated"
)

type RuleID int

type Rule struct {
	ID          RuleID          `yaml:"id" validate:"required" json:"id"`
	Title       string          `yaml:"title" validate:"required" json:"title"`
	Type        RuleType        `yaml:"type" validate:"required,oneof=event aggregation composite" json:"type"`
	Level       RuleLevel       `yaml:"level" validate:"required,oneof=critical high medium low info" json:"level"`
	Status      RuleStatus      `yaml:"status" validate:"required,oneof=stable experimental testing deprecated" json:"status"`
	Description string          `yaml:"description" validate:"required" json:"description"`
	Tags        []string        `yaml:"tags" json:"tags,omitempty"`
	References  []string        `yaml:"references" json:"references,omitempty"`
	Alert       *bool           `yaml:"alert" json:"alert,omitempty"`
	Scopes      []string        `yaml:"scopes" json:"scopes,omitempty"`
	Risk        []RiskEntry     `yaml:"risk" json:"-"`
	Detection   yaml.RawMessage `yaml:"detection" validate:"required" json:"-"`

	File string `yaml:"-" json:"file,omitempty"`

	EventDtx     *EventDtx     `yaml:"-" json:"-"`
	AggDtx       *AggDtx       `yaml:"-" json:"-"`
	CompositeDtx *CompositeDtx `yaml:"-" json:"-"`
}

func (r *Rule) AlertEnabled() bool {
	return r.Alert == nil || *r.Alert
}

type EventDtx struct {
	Match          string        `yaml:"match"  validate:"required"`
	ExtMatch       []string      `yaml:"extended_match"`
	RawTimeoutBy   []string      `yaml:"timeout_by"`
	Timeout        time.Duration `yaml:"timeout"`
	EmitSuppressed bool          `yaml:"emit_suppressed"`
	TimeoutBy      [][]string    `yaml:"-"`
}

type AggDtx struct {
	Match          string            `yaml:"match" validate:"required"`
	ExtMatch       []string          `yaml:"extended_match"`
	Aggregation    string            `yaml:"aggregation" validate:"required"`
	Projections    map[string]string `yaml:"projections"`
	RawGroupBy     []string          `yaml:"group_by" validate:"required,min=1"`
	Timespan       time.Duration     `yaml:"timespan" validate:"required"`
	Slide          time.Duration     `yaml:"slide"`
	Timeout        time.Duration     `yaml:"timeout"`
	EventTime      *EventTime        `yaml:"event_time"`
	EmitSuppressed bool              `yaml:"emit_suppressed"`

	GroupBy [][]string `yaml:"-"`
}

type EventTime struct {
	RawField        string        `yaml:"field" validate:"required"`
	Layout          string        `yaml:"layout" validate:"required"`
	AllowedLateness time.Duration `yaml:"allowed_lateness" validate:"required"`

	Field []string `yaml:"-"`
}

type CompositeDtx struct {
	Timespan        time.Duration `yaml:"timespan" validate:"required"`
	TTL             time.Duration `yaml:"ttl"`
	AllowedLateness time.Duration `yaml:"allowed_lateness"`
	Timeout         time.Duration `yaml:"timeout"`
	Ordered         bool          `yaml:"ordered"`
	Parts           []Part        `yaml:"parts" validate:"required,min=2,dive"`
	EmitSuppressed  bool          `yaml:"emit_suppressed"`
}

type Part struct {
	Name       string              `yaml:"name" validate:"required"`
	Rule       RuleID              `yaml:"rule" validate:"required"`
	RawGroupBy []string            `yaml:"group_by" validate:"required,min=1"`
	RawStore   []string            `yaml:"store"`
	EventTime  *CompositeEventTime `yaml:"event_time"`

	GroupBy [][]string `yaml:"-"`
	Store   [][]string `yaml:"-"`
}

type CompositeEventTime struct {
	RawField string `yaml:"field" validate:"required"`
	Layout   string `yaml:"layout" validate:"required"`

	Field []string `yaml:"-"`
}

func LoadRules(ruleDir string) (map[RuleID]*Rule, map[RuleID]struct{}, error) {
	rules := make(map[RuleID]*Rule)
	deprecated := make(map[RuleID]struct{})
	files, err := loader.ListYAMLFiles(ruleDir)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to read from rules directory: %w", err)
	}
	for _, file := range files {
		rule, err := loadRule(file)
		if err != nil {
			return nil, nil, err
		}
		if rule.Status == StatusDeprecated {
			deprecated[rule.ID] = struct{}{}
			continue
		}
		if _, ok := rules[rule.ID]; ok {
			return nil, nil, fmt.Errorf("duplicate rule ID encountered %v (%v)", rule.ID, file)
		}
		rules[rule.ID] = rule
	}
	return rules, deprecated, nil
}

func loadRule(file string) (*Rule, error) {
	var rule Rule
	if err := loader.LoadYAMLFile(file, &rule, true); err != nil {
		return nil, fmt.Errorf("failed to load rule: %w", err)
	}

	yamlOpt := yaml.DisallowUnknownField()
	switch rule.Type {
	case TypeEvent:
		rule.EventDtx = &EventDtx{}
		if err := yaml.UnmarshalWithOptions(rule.Detection, rule.EventDtx, yamlOpt); err != nil {
			return nil, fmt.Errorf("failed to load rule: %s: %w", file, err)
		}
	case TypeAggregation:
		rule.AggDtx = &AggDtx{}
		if err := yaml.UnmarshalWithOptions(rule.Detection, rule.AggDtx, yamlOpt); err != nil {
			return nil, fmt.Errorf("failed to load rule: %s: %w", file, err)
		}
	case TypeComposite:
		rule.CompositeDtx = &CompositeDtx{}
		if err := yaml.UnmarshalWithOptions(rule.Detection, rule.CompositeDtx, yamlOpt); err != nil {
			return nil, fmt.Errorf("failed to load rule: %s: %w", file, err)
		}
	}
	if rule.Type == TypeComposite && len(rule.Scopes) > 0 {
		return nil, fmt.Errorf("failed to validate rule %s: composite rules must not specify scopes", file)
	}
	if err := validateDetection(&rule); err != nil {
		return nil, fmt.Errorf("failed to validate rule %s: %w", file, err)
	}
	if len(rule.Risk) > 0 {
		if err := validateRiskEntries(rule.Risk, rule.Type, &rule); err != nil {
			return nil, fmt.Errorf("failed to validate rule %s: %w", file, err)
		}
	}
	if err := normalizeDtx(&rule); err != nil {
		return nil, fmt.Errorf("failed to build rule %s: %w", file, err)
	}
	if len(rule.Risk) > 0 {
		normalizeRiskEntries(rule.Risk)
	}
	rule.File = filepath.Base(file)
	rule.Detection = yaml.RawMessage{}
	return &rule, nil
}

func normalizeDtx(rule *Rule) error {
	switch rule.Type {
	case TypeEvent:
		return normalizeEventDtx(rule.EventDtx)
	case TypeAggregation:
		return normalizeAggDtx(rule.AggDtx)
	case TypeComposite:
		return normalizeCompositeDtx(rule.CompositeDtx)
	default:
		return fmt.Errorf("unknown rule type %v", rule.Type)
	}
}

func normalizeEventDtx(dtx *EventDtx) error {
	for _, field := range dtx.RawTimeoutBy {
		dtx.TimeoutBy = append(dtx.TimeoutBy, strings.Split(field, "."))
	}
	return nil
}

func normalizeAggDtx(dtx *AggDtx) error {
	for _, field := range dtx.RawGroupBy {
		dtx.GroupBy = append(dtx.GroupBy, strings.Split(field, "."))
	}
	if dtx.Timespan != 0 && dtx.Slide == 0 {
		dtx.Slide = dtx.Timespan
	}
	if dtx.EventTime != nil {
		dtx.EventTime.Field = strings.Split(dtx.EventTime.RawField, ".")
	}
	return nil
}

func normalizeCompositeDtx(dtx *CompositeDtx) error {
	parts := dtx.Parts
	for i := range parts {
		for _, field := range parts[i].RawGroupBy {
			parts[i].GroupBy = append(parts[i].GroupBy, strings.Split(field, "."))
		}
		for _, field := range parts[i].RawStore {
			parts[i].Store = append(parts[i].Store, strings.Split(field, "."))
		}
		if parts[i].EventTime != nil {
			parts[i].EventTime.Field = strings.Split(parts[i].EventTime.RawField, ".")
		}
	}
	if dtx.TTL == 0 {
		dtx.TTL = dtx.Timespan + dtx.AllowedLateness
	}
	return nil
}
