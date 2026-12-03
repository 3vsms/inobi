package ruleset

import (
	"strings"
	"time"
)

type DecayType string

const (
	DecayNone   DecayType = "none"
	DecayLinear DecayType = "linear"
)

type RiskEntry struct {
	EntityType string        `yaml:"entity_type" validate:"required" json:"entity_type"`
	RawField   string        `yaml:"field" validate:"required" json:"field"`
	Score      float64       `yaml:"score" validate:"required,gt=0" json:"score"`
	Part       string        `yaml:"part" json:"part,omitempty"`
	Normalize  string        `yaml:"normalize" json:"normalize,omitempty"`
	Scaling    *float64      `yaml:"scaling" json:"scaling,omitempty" validate:"omitempty,gte=0,lte=1"`
	TTL        time.Duration `yaml:"ttl" json:"ttl,omitempty" validate:"gte=0"`
	Decay      DecayType     `yaml:"decay" json:"decay,omitempty" validate:"omitempty,oneof=none linear"`

	Field []string `yaml:"-" json:"-"`
}

func (r *RiskEntry) EffectiveScaling() float64 {
	if r.Scaling == nil {
		return 1.0
	}
	return *r.Scaling
}

func normalizeRiskEntries(entries []RiskEntry) {
	for i := range entries {
		entries[i].Field = strings.Split(entries[i].RawField, ".")
	}
}
