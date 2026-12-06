package engine

import (
	"fmt"
	"strconv"
	"time"

	"github.com/3vsms/inobi/internal/config"
	"github.com/3vsms/inobi/internal/maputil"
	"github.com/3vsms/inobi/internal/ruleset"
	"github.com/3vsms/inobi/internal/streams"
)

type riskEngine struct {
	ledger        *riskLedger
	alertsEnabled bool
	thresholds    map[string]config.RiskThresholds
	rules         map[ruleset.RuleID]*ruleset.Rule
	logger        *extendedLogger
	metrics       *metrics
}

func (de *DetectionEngine) newRiskProcessor() streams.Flow {
	if de.riskEngine == nil {
		return trackedFlatMap(func(a alert) []sinkMessage {
			if !a.Rule.AlertEnabled() {
				return nil
			}
			return []sinkMessage{{Type: config.EventTypeAlerts, Alert: &a}}
		}, 1)
	}
	re := de.riskEngine
	return trackedFlatMap(func(a alert) []sinkMessage {
		rule := a.Rule
		er := de.findEngineRule(rule.ID, rule.Type)
		if er == nil || len(er.riskEntries) == 0 {
			if !rule.AlertEnabled() {
				return nil
			}
			return []sinkMessage{{Type: config.EventTypeAlerts, Alert: &a}}
		}

		var results []sinkMessage
		var riskContribs []map[string]any
		now := time.Now()
		pos := a.origin

		for idx, entry := range er.riskEntries {
			entityValue := re.extractEntityValue(a.Event, entry, rule.ID)
			if entityValue == "" {
				continue
			}

			c := riskContribution{
				RuleID:      rule.ID,
				EntityIndex: idx,
				Score:       entry.score,
				Scaling:     entry.scaling,
				TTLSeconds:  entry.ttlSeconds,
				Decay:       entry.decay,
				CreatedAt:   now.Unix(),
			}

			if err := re.ledger.contribute(entry.entityType, entityValue, c); err != nil {
				re.logger.Error("risk contribution failed",
					"rule_id", rule.ID,
					"entity_type", entry.entityType,
					"entity_value", entityValue,
					"error", err,
				)
				continue
			}

			riskContrib := map[string]any{
				"entity_type":  entry.entityType,
				"entity_value": entityValue,
			}
			if result, err := re.ledger.score(entry.entityType, entityValue, re.rules); err == nil {
				riskContrib["total_score"] = result.Total
				if thresholds, ok := re.thresholds[entry.entityType]; ok {
					if level := resolveLevelRaw(result.Total, thresholds); level != "" {
						riskContrib["level"] = level
					}
				}
				seen := make(map[string]struct{})
				var titles []string
				for _, c := range result.Contributions {
					if _, ok := seen[c.RuleTitle]; !ok && c.RuleTitle != "" {
						seen[c.RuleTitle] = struct{}{}
						titles = append(titles, c.RuleTitle)
					}
				}
				if len(titles) > 0 {
					riskContrib["contributing_rules"] = titles
				}
			}
			riskContribs = append(riskContribs, riskContrib)

			results = append(results, sinkMessage{
				Type: config.EventTypeRiskEvents,
				RiskEvent: &riskEvent{
					Timestamp:   now.Format(time.RFC3339),
					Type:        "risk_contribution",
					RuleID:      rule.ID,
					RuleTitle:   rule.Title,
					EntityType:  entry.entityType,
					EntityValue: entityValue,
					Score:       entry.score,
					Scaling:     entry.scaling,
					TTL:         (time.Duration(entry.ttlSeconds) * time.Second).String(),
					Decay:       entry.decay,
				},
			})
			if pos != "" {
				results[len(results)-1].RiskEvent.ID = outputID(idKindRisk, rule.ID, pos, strconv.Itoa(idx))
			}

			if re.alertsEnabled {
				riskAlert := re.checkThreshold(entry.entityType, entityValue, now)
				if riskAlert != nil {
					if pos != "" {
						riskAlert.ID = outputID(idKindRiskAlert, rule.ID, pos, strconv.Itoa(idx))
					}
					results = append(results, sinkMessage{Type: config.EventTypeAlerts, Alert: riskAlert})
				}
			}
		}

		if rule.AlertEnabled() {
			if len(riskContribs) > 0 {
				a.Risk = riskContribs
			}
			results = append(results, sinkMessage{Type: config.EventTypeAlerts, Alert: &a})
		}
		return results
	}, 1)
}

func (re *riskEngine) extractEntityValue(eventData map[string]any, entry engineRiskEntry,
	ruleID ruleset.RuleID) string {
	raw := maputil.GetNestedField(eventData, entry.field)

	rid := strconv.Itoa(int(ruleID))

	if raw == nil {
		re.metrics.riskInvalidEntityValue.WithLabelValues(rid, entry.entityType, "missing").Inc()
		return ""
	}

	var value string
	switch v := raw.(type) {
	case string:
		if v == "" {
			re.metrics.riskInvalidEntityValue.WithLabelValues(rid, entry.entityType, "empty").Inc()
			return ""
		}
		value = v
	case float64:
		if v == float64(int64(v)) {
			value = strconv.FormatInt(int64(v), 10)
		} else {
			value = strconv.FormatFloat(v, 'f', -1, 64)
		}
	case int:
		value = strconv.Itoa(v)
	case int64:
		value = strconv.FormatInt(v, 10)
	default:
		re.metrics.riskInvalidEntityValue.WithLabelValues(rid, entry.entityType, fmt.Sprintf("%T", raw)).Inc()
		return ""
	}

	if entry.normalize != nil {
		env := normalizeEnv{Value: value}
		result, err := runExpr(entry.normalize, env)
		if err != nil {
			re.logger.Error("risk normalize failed",
				"entity_type", entry.entityType,
				"value", value,
				"error", err,
			)
			return value
		}
		if s, ok := result.(string); ok {
			return s
		}
		return fmt.Sprintf("%v", result)
	}
	return value
}

func (re *riskEngine) checkThreshold(entityType, entityValue string, now time.Time) *alert {
	thresholds, ok := re.thresholds[entityType]
	if !ok {
		return nil
	}

	result, err := re.ledger.score(entityType, entityValue, re.rules)
	if err != nil {
		re.logger.Error("risk score calculation failed",
			"entity_type", entityType,
			"entity_value", entityValue,
			"error", err,
		)
		return nil
	}

	level := resolveLevel(result.Total, thresholds)
	rank := levelRank[level]

	if level == "" {
		if err := re.ledger.deleteAlertedLevel(entityType, entityValue); err != nil {
			re.logger.Error("risk delete alerted level failed",
				"entity_type", entityType, "entity_value", entityValue, "error", err)
		}
		return nil
	}

	lastRank, has := re.ledger.getAlertedLevel(entityType, entityValue)
	ttl := maxTTL(result.active, now)

	if err := re.ledger.setAlertedLevel(entityType, entityValue, rank, ttl); err != nil {
		re.logger.Error("risk set alerted level failed",
			"entity_type", entityType, "entity_value", entityValue, "error", err)
	}

	if has && rank <= lastRank {
		return nil
	}

	return buildRiskAlert(entityType, entityValue, level, result, now)
}

func buildRiskAlert(entityType, entityValue, level string, result riskScoreResult, now time.Time) *alert {
	type ruleContrib struct {
		ruleID         ruleset.RuleID
		ruleTitle      string
		count          int
		effectiveScore float64
	}
	var grouped []ruleContrib
	groupIdx := make(map[ruleset.RuleID]int)
	for _, c := range result.Contributions {
		if idx, ok := groupIdx[c.RuleID]; ok {
			grouped[idx].count++
			grouped[idx].effectiveScore += c.EffectiveScore
		} else {
			groupIdx[c.RuleID] = len(grouped)
			grouped = append(grouped, ruleContrib{
				ruleID: c.RuleID, ruleTitle: c.RuleTitle,
				count: 1, effectiveScore: c.EffectiveScore,
			})
		}
	}
	contributions := make([]map[string]any, len(grouped))
	for i, g := range grouped {
		contributions[i] = map[string]any{
			"rule_id":         g.ruleID,
			"rule_title":      g.ruleTitle,
			"count":           g.count,
			"effective_score": g.effectiveScore,
		}
	}

	return &alert{
		Timestamp: now.Format(time.RFC3339),
		Rule: &ruleset.Rule{
			ID:          0,
			Title:       fmt.Sprintf("Risk threshold crossed: %s %s", entityType, entityValue),
			Type:        ruleset.TypeRisk,
			Level:       ruleset.RuleLevel(level),
			Status:      ruleset.StatusStable,
			Description: fmt.Sprintf("Entity %s:%s crossed %s risk threshold with score %.1f", entityType, entityValue, level, result.Total),
		},
		Event: map[string]any{
			"entity_type":        entityType,
			"entity_value":       entityValue,
			"level":              level,
			"total_score":        result.Total,
			"contributing_rules": contributions,
		},
	}
}

var levelRank = map[string]int{
	"low": 0, "medium": 1, "high": 2, "critical": 3,
}

// RiskLevel ignores alert_level.
func RiskLevel(score float64, t config.RiskThresholds) string {
	return resolveLevelRaw(score, t)
}

func RiskLevelName(rank int) string {
	for name, r := range levelRank {
		if r == rank {
			return name
		}
	}
	return strconv.Itoa(rank)
}

func resolveLevelRaw(score float64, t config.RiskThresholds) string {
	level := ""
	if score >= t.Low {
		level = "low"
	}
	if score >= t.Medium {
		level = "medium"
	}
	if score >= t.High {
		level = "high"
	}
	if score >= t.Critical {
		level = "critical"
	}
	return level
}

func resolveLevel(score float64, t config.RiskThresholds) string {
	level := resolveLevelRaw(score, t)
	if level == "" {
		return ""
	}
	if t.AlertLevel != "" && levelRank[level] < levelRank[t.AlertLevel] {
		return ""
	}
	return level
}

func (de *DetectionEngine) findEngineRule(id ruleset.RuleID, ruleType ruleset.RuleType) *engineRule {
	switch ruleType {
	case ruleset.TypeEvent, ruleset.TypeAggregation:
		for i := range de.matchRules {
			if de.matchRules[i].id == id {
				return &de.matchRules[i]
			}
		}
	case ruleset.TypeComposite:
		if ers, ok := de.compositeEngineRules[id]; ok && len(ers) > 0 {
			return &ers[0]
		}
	}
	return nil
}
