package ruleset

import (
	"errors"
	"fmt"
	"strings"

	"github.com/go-playground/validator/v10"
)

func validateDetection(rule *Rule) error {
	switch rule.Type {
	case TypeEvent:
		return validateEventDtx(rule.EventDtx)
	case TypeAggregation:
		return validateAggDtx(rule.AggDtx)
	case TypeComposite:
		return validateCompositeDtx(rule.CompositeDtx)
	default:
		return fmt.Errorf("unknown rule type %v", rule.Type)
	}
}

func validateEventDtx(dtx *EventDtx) error {
	if err := validator.New().Struct(dtx); err != nil {
		return fmt.Errorf("validate: %w", err)
	}
	if dtx.Timeout < 0 {
		return errors.New("timeout must be positive")
	}
	if dtx.Timeout != 0 {
		if len(dtx.RawTimeoutBy) == 0 {
			return errors.New("timeout_by must be defined if timeout is used")
		}
		for _, field := range dtx.RawTimeoutBy {
			if err := validateField(field, "timeout_by"); err != nil {
				return err
			}
		}
	}
	if dtx.Timeout == 0 {
		if len(dtx.RawTimeoutBy) != 0 {
			return errors.New("timeout_by cannot be defined if timeout is not used")
		}
		if dtx.EmitSuppressed {
			return errors.New("emit_suppressed cannot be enabled if timeout is not used")
		}
	}
	return nil
}

func validateAggDtx(dtx *AggDtx) error {
	if err := validator.New().Struct(dtx); err != nil {
		return fmt.Errorf("validate: %w", err)
	}
	if dtx.Timespan < 0 {
		return errors.New("timespan must be positive")
	}
	if dtx.Timeout < 0 {
		return errors.New("timeout must be positive")
	}
	if dtx.Slide < 0 {
		return errors.New("slide must be positive")
	}
	if dtx.Slide > dtx.Timespan {
		return errors.New("slide cannot exceed timespan")
	}
	if dtx.EventTime != nil {
		if dtx.EventTime.RawField == "" {
			return errors.New("field is required for event_time")
		}
		if dtx.EventTime.Layout == "" {
			return errors.New("layout is required for event_time")
		}
		if dtx.EventTime.AllowedLateness > dtx.Timespan {
			return errors.New("allowed_lateness cannot exceed timespan")
		}
		if dtx.EventTime.AllowedLateness < 0 {
			return errors.New("allowed_lateness must be positive")
		}
		if err := validateField(dtx.EventTime.RawField, "event_time: field"); err != nil {
			return err
		}
	}
	for _, field := range dtx.RawGroupBy {
		if err := validateField(field, "group_by"); err != nil {
			return err
		}
	}
	if dtx.EmitSuppressed && dtx.Timeout == 0 {
		return errors.New("emit_suppressed cannot be enabled if timeout is not used")
	}
	return nil
}

func validateCompositeDtx(dtx *CompositeDtx) error {
	if err := validator.New().Struct(dtx); err != nil {
		return fmt.Errorf("validate: %w", err)
	}
	etCount := 0
	seenRules := make(map[RuleID]struct{})
	parts := dtx.Parts
	for i := range parts {
		if _, ok := seenRules[parts[i].Rule]; ok {
			return fmt.Errorf("duplicate rule reference: %d", parts[i].Rule)
		}
		seenRules[parts[i].Rule] = struct{}{}
		for _, field := range parts[i].RawGroupBy {
			if err := validateField(field, "group_by"); err != nil {
				return err
			}
		}
		for _, field := range parts[i].RawStore {
			if err := validateField(field, "store"); err != nil {
				return err
			}
		}
		if parts[i].EventTime != nil {
			etCount++
			if err := validateField(parts[i].EventTime.RawField, "event_time: field"); err != nil {
				return err
			}
		}
	}
	if etCount != 0 && etCount != len(parts) {
		return errors.New("all parts must define event_time, or none")
	}
	if dtx.AllowedLateness != 0 && etCount == 0 {
		return errors.New("allowed_lateness cannot be defined when processing time is used")
	}
	if dtx.Timeout < 0 {
		return errors.New("timeout must be positive")
	}
	if dtx.Timespan < 0 {
		return errors.New("timespan must be positive")
	}
	if dtx.TTL < 0 {
		return errors.New("ttl must be positive")
	}
	if dtx.AllowedLateness < 0 {
		return errors.New("allowed_lateness must be positive")
	}
	if dtx.EmitSuppressed && dtx.Timeout == 0 {
		return errors.New("emit_suppressed cannot be enabled if timeout is not used")
	}
	if dtx.TTL != 0 && dtx.TTL < dtx.Timespan+dtx.AllowedLateness {
		return errors.New("ttl cannot be less than timespan + allowed_lateness")
	}
	return nil
}

func validateRiskEntries(entries []RiskEntry, ruleType RuleType, rule *Rule) error {
	var partNames map[string]struct{}
	if ruleType == TypeComposite {
		partNames = make(map[string]struct{}, len(rule.CompositeDtx.Parts))
		for _, part := range rule.CompositeDtx.Parts {
			partNames[part.Name] = struct{}{}
		}
	}

	for i, entry := range entries {
		if err := validator.New().Struct(entry); err != nil {
			return fmt.Errorf("risk[%d]: %w", i, err)
		}
		if err := validateField(entry.RawField, fmt.Sprintf("risk[%d]: field", i)); err != nil {
			return err
		}
		if ruleType == TypeComposite {
			if entry.Part == "" {
				return fmt.Errorf("risk[%d]: part is required for composite rules", i)
			}
			if _, ok := partNames[entry.Part]; !ok {
				return fmt.Errorf("risk[%d]: part %q does not match any composite part name", i, entry.Part)
			}
		} else if entry.Part != "" {
			return fmt.Errorf("risk[%d]: part is only valid for composite rules", i)
		}
	}
	return nil
}

func validateField(field string, name string) error {
	if field == "" {
		return fmt.Errorf("%v: field cannot be empty", name)
	}
	if strings.Contains(field, "..") {
		return fmt.Errorf("%v: field cannot contain \"..\"", name)
	}
	if strings.HasPrefix(field, ".") {
		return fmt.Errorf("%v: field cannot start with \".\"", name)
	}
	if strings.HasSuffix(field, ".") {
		return fmt.Errorf("%v: field cannot end with \".\"", name)
	}
	return nil
}
