package config

import (
	"errors"
	"fmt"
	"time"

	"github.com/go-playground/validator/v10"
)

type RiskDecayType string

const (
	RiskDecayNone   RiskDecayType = "none"
	RiskDecayLinear RiskDecayType = "linear"
)

type RiskConfig struct {
	Alerts     *bool                     `yaml:"alerts" json:"alerts,omitempty"`
	Thresholds map[string]RiskThresholds `yaml:"thresholds" json:"thresholds,omitempty"`
	Defaults   RiskDefaults              `yaml:"defaults" json:"defaults,omitzero"`
}

type RiskThresholds struct {
	Low        float64 `yaml:"low" json:"low,omitempty"`
	Medium     float64 `yaml:"medium" json:"medium,omitempty"`
	High       float64 `yaml:"high" json:"high,omitempty"`
	Critical   float64 `yaml:"critical" json:"critical,omitempty"`
	AlertLevel string  `yaml:"alert_level" json:"alert_level,omitempty" validate:"omitempty,oneof=low medium high critical"`
}

type RiskDefaults struct {
	TTL   time.Duration `yaml:"ttl" json:"ttl,omitempty"`
	Decay RiskDecayType `yaml:"decay" json:"decay,omitempty" validate:"omitempty,oneof=none linear"`
}

func (r *RiskConfig) Enabled() bool {
	return r != nil
}

func (r *RiskConfig) AlertsEnabled() bool {
	if r == nil {
		return false
	}
	if r.Alerts != nil {
		return *r.Alerts
	}
	return len(r.Thresholds) > 0
}

func validateRiskConfig(cfg *RiskConfig) error {
	if cfg == nil {
		return nil
	}
	if err := validator.New().Struct(cfg); err != nil {
		return fmt.Errorf("risk: %w", err)
	}
	if cfg.Defaults.TTL < 0 {
		return errors.New("risk: defaults.ttl must be positive")
	}
	if cfg.Alerts != nil && *cfg.Alerts && len(cfg.Thresholds) == 0 {
		return errors.New("risk: alerts enabled but no thresholds defined")
	}
	for entityType, t := range cfg.Thresholds {
		if t.Low <= 0 || t.Medium <= 0 || t.High <= 0 || t.Critical <= 0 {
			return fmt.Errorf("risk: all four thresholds (low, medium, high, critical) must be defined and positive for %q", entityType)
		}
		if t.Low >= t.Medium || t.Medium >= t.High || t.High >= t.Critical {
			return fmt.Errorf("risk: thresholds for %q must be in ascending order: low < medium < high < critical", entityType)
		}
	}
	return nil
}
