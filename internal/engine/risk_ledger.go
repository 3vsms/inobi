package engine

import (
	"time"

	"github.com/3vsms/inobi/internal/ruleset"
	"github.com/3vsms/inobi/internal/state"
)

const maxContribsPerGroup = 10

type riskContribution = state.RiskContribution

type riskScoreResult struct {
	Total         float64
	Contributions []resolvedContribution
	active        []riskContribution
}

type resolvedContribution struct {
	RuleID         ruleset.RuleID
	RuleTitle      string
	EntityIndex    int
	BaseScore      float64
	EffectiveScore float64
	CreatedAt      time.Time
}

type riskLedger struct {
	store state.Risk
}

func (rl *riskLedger) contribute(entityType, entityValue string, c riskContribution) error {
	return rl.store.UpdateContributions(entityType, entityValue, func(stored *[]riskContribution) time.Duration {
		entries := *stored
		now := time.Now()

		var kept []riskContribution
		for _, e := range entries {
			if !isExpired(e, now) {
				kept = append(kept, e)
			}
		}

		if c.Scaling == 0 {
			// Dedup mode: remove existing entries from the same rule+entity_index,
			// keep only the new one.
			var filtered []riskContribution
			for _, e := range kept {
				if e.RuleID != c.RuleID || e.EntityIndex != c.EntityIndex {
					filtered = append(filtered, e)
				}
			}
			kept = filtered
		} else {
			// Cap entries per (rule_id, entity_index) group.
			var groupCount int
			for _, e := range kept {
				if e.RuleID == c.RuleID && e.EntityIndex == c.EntityIndex {
					groupCount++
				}
			}
			if groupCount >= maxContribsPerGroup {
				trimmed := make([]riskContribution, 0, len(kept))
				drop := groupCount - maxContribsPerGroup + 1
				for _, e := range kept {
					if drop > 0 && e.RuleID == c.RuleID && e.EntityIndex == c.EntityIndex {
						drop--
						continue
					}
					trimmed = append(trimmed, e)
				}
				kept = trimmed
			}
		}

		kept = append(kept, c)
		*stored = kept
		return maxTTL(kept, now)
	})
}

func (rl *riskLedger) score(entityType, entityValue string,
	rules map[ruleset.RuleID]*ruleset.Rule) (riskScoreResult, error) {
	var result riskScoreResult
	entries, err := rl.store.Contributions(entityType, entityValue)
	if err != nil {
		return result, err
	}
	active, effective, total := RiskScore(entries, time.Now())
	if len(active) == 0 {
		return result, nil
	}
	result.Total = total
	for i, e := range active {
		title := ""
		if r, ok := rules[e.RuleID]; ok {
			title = r.Title
		}
		result.Contributions = append(result.Contributions, resolvedContribution{
			RuleID:         e.RuleID,
			RuleTitle:      title,
			EntityIndex:    e.EntityIndex,
			BaseScore:      e.Score,
			EffectiveScore: effective[i],
			CreatedAt:      time.Unix(e.CreatedAt, 0),
		})
	}
	result.active = active
	return result, nil
}

func RiskScore(entries []state.RiskContribution, now time.Time) (active []state.RiskContribution, effective []float64, total float64) {
	for _, e := range entries {
		if !isExpired(e, now) {
			active = append(active, e)
		}
	}
	type groupKey struct {
		ruleID      ruleset.RuleID
		entityIndex int
	}
	latestIdx := make(map[groupKey]int)
	for i, e := range active {
		gk := groupKey{e.RuleID, e.EntityIndex}
		if _, seen := latestIdx[gk]; !seen || e.CreatedAt >= active[latestIdx[gk]].CreatedAt {
			latestIdx[gk] = i
		}
	}
	effective = make([]float64, len(active))
	for i, e := range active {
		effective[i] = calcEffectiveScore(e, i == latestIdx[groupKey{e.RuleID, e.EntityIndex}], now)
		total += effective[i]
	}
	return active, effective, total
}

func isExpired(c riskContribution, now time.Time) bool {
	return now.Unix()-c.CreatedAt >= c.TTLSeconds
}

func calcEffectiveScore(c riskContribution, isLatest bool, now time.Time) float64 {
	baseScore := c.Score
	if !isLatest {
		baseScore = c.Score * c.Scaling
	}
	elapsed := float64(now.Unix() - c.CreatedAt)
	ttl := float64(c.TTLSeconds)
	if ttl <= 0 {
		return baseScore
	}

	switch c.Decay {
	case "linear":
		remaining := 1.0 - elapsed/ttl
		if remaining <= 0 {
			return 0
		}
		return baseScore * remaining
	default:
		if elapsed >= ttl {
			return 0
		}
		return baseScore
	}
}

func maxTTL(entries []riskContribution, now time.Time) time.Duration {
	var longest time.Duration
	for _, e := range entries {
		remaining := time.Duration(e.TTLSeconds)*time.Second - time.Duration(now.Unix()-e.CreatedAt)*time.Second
		if remaining > longest {
			longest = remaining
		}
	}
	if longest < time.Minute {
		longest = time.Minute
	}
	return longest
}

func (rl *riskLedger) getAlertedLevel(entityType, entityValue string) (int, bool) {
	rank, found, err := rl.store.AlertedLevel(entityType, entityValue)
	if err != nil {
		return 0, false
	}
	return rank, found
}

func (rl *riskLedger) setAlertedLevel(entityType, entityValue string, rank int, ttl time.Duration) error {
	return rl.store.SetAlertedLevel(entityType, entityValue, rank, ttl)
}

func (rl *riskLedger) deleteAlertedLevel(entityType, entityValue string) error {
	return rl.store.DeleteAlertedLevel(entityType, entityValue)
}
