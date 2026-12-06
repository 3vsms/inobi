package engine

import (
	"time"

	"github.com/3vsms/inobi/internal/ack"
	"github.com/3vsms/inobi/internal/config"
	"github.com/3vsms/inobi/internal/ruleset"
)

type windowBounds struct {
	start time.Time
	end   time.Time
	id    string
}

type event struct {
	data   map[string]any
	raw    string
	scope  string
	rule   *engineRule
	seq    int64
	window *windowBounds
	origin string
	ack    *ack.Handle
}

type alertWindow struct {
	Start string `json:"start"`
	End   string `json:"end"`
}

type alert struct {
	ID         string           `json:"id,omitempty"`
	Timestamp  string           `json:"timestamp"`
	Window     *alertWindow     `json:"window,omitempty"`
	Rule       *ruleset.Rule    `json:"rule"`
	Event      map[string]any   `json:"event"`
	Risk       []map[string]any `json:"risk,omitempty"`
	Suppressed bool             `json:"suppressed,omitempty"`
	origin     string
	ack        *ack.Handle
}

type riskEvent struct {
	ID          string         `json:"id,omitempty"`
	Timestamp   string         `json:"timestamp"`
	Type        string         `json:"type"`
	RuleID      ruleset.RuleID `json:"rule_id"`
	RuleTitle   string         `json:"rule_title"`
	EntityType  string         `json:"entity_type"`
	EntityValue string         `json:"entity_value"`
	Score       float64        `json:"score"`
	Scaling     float64        `json:"scaling"`
	TTL         string         `json:"ttl"`
	Decay       string         `json:"decay"`
}

type sinkMessage struct {
	Type      config.EventType
	Alert     *alert
	RiskEvent *riskEvent
	ack       *ack.Handle
}
