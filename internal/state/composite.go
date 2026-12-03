package state

import (
	"slices"
	"time"

	"github.com/3vsms/inobi/internal/ruleset"
)

type CompositeItem struct {
	Timestamp time.Time      `json:"t"`
	Event     map[string]any `json:"e"`
	Seq       int64          `json:"s,omitempty"`
}

// ETCompositeState holds each part's events sorted by time. Events older than
// MaxEventTS minus the allowed lateness are settled: no new event can precede
// them, so they are compacted (see engine.compactETComposite) into at most one
// item per part, or for ordered rules into Chains, where Chains[i] is the
// settled sequence of parts 0..i with the latest start.
type ETCompositeState struct {
	MaxEventTS time.Time         `json:"ts"`
	Parts      [][]CompositeItem `json:"p"`
	Chains     [][]CompositeItem `json:"c,omitempty"`
}

type CompositeUpdate int

const (
	CompositeKeep CompositeUpdate = iota
	CompositeWrite
	CompositeClear
)

func (u CompositeUpdate) action() action {
	switch u {
	case CompositeWrite:
		return write
	case CompositeClear:
		return remove
	default:
		return keep
	}
}

type Composites struct{ db *DB }

func (db *DB) Composites() Composites { return Composites{db: db} }

func (c Composites) Update(rid ruleset.RuleID, group string, ttl time.Duration,
	fn func(items *[]CompositeItem) CompositeUpdate) error {
	key := ruleKey(NSComposite, rid, group)
	return cachedModify(c.db, c.db.compositeCache, c.db.op.composite, key,
		func(items *[]CompositeItem, _ bool) (action, time.Duration) {
			return fn(items).action(), ttl
		})
}

func (c Composites) UpdateET(rid ruleset.RuleID, group string, ttl time.Duration,
	fn func(st *ETCompositeState) CompositeUpdate) error {
	key := ruleKey(NSComposite, rid, group)
	return cachedModify(c.db, c.db.etCompositeCache, c.db.op.etComposite, key,
		func(st *ETCompositeState, _ bool) (action, time.Duration) {
			return fn(st).action(), ttl
		})
}

func cloneETCompositeState(s ETCompositeState) ETCompositeState {
	if s.Parts == nil {
		return s
	}
	parts := make([][]CompositeItem, len(s.Parts))
	for i, p := range s.Parts {
		parts[i] = slices.Clone(p)
	}
	s.Parts = parts
	// Chains are replaced, never modified in place.
	s.Chains = slices.Clone(s.Chains)
	return s
}
