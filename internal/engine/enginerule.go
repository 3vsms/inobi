package engine

import (
	"fmt"
	"reflect"
	"slices"
	"time"

	"github.com/3vsms/inobi/internal/litefunc"
	"github.com/3vsms/inobi/internal/ruleset"
	"github.com/expr-lang/expr"
	"github.com/expr-lang/expr/vm"
)

type engineRule struct {
	id       ruleset.RuleID
	ruleType ruleset.RuleType
	scopes   []string
	match    *vm.Program
	extMatch []*vm.Program

	// agg specific fields
	aggregation *vm.Program
	projections map[string]*vm.Program
	groupBy     [][]string

	// composite specific fields
	partIdx   int
	partCount int
	ordered   bool
	store     [][]string

	// common time related fields
	timespan  time.Duration
	slide     time.Duration
	ttl       time.Duration
	eventTime *engineEventTime

	// risk fields
	riskEntries  []engineRiskEntry
	alertEnabled bool
}

type engineRiskEntry struct {
	entityType string
	field      []string
	score      float64
	scaling    float64
	ttlSeconds int64
	decay      string
	normalize  *vm.Program
}

type engineEventTime struct {
	field           []string
	layout          string
	allowedLateness time.Duration
}

func ValidateRules(rules map[ruleset.RuleID]*ruleset.Rule, liteFuncs *litefunc.Registry) error {
	de := &DetectionEngine{liteFuncs: liteFuncs}
	if err := de.loadRules(rules); err != nil {
		return fmt.Errorf("failed to load rules: %w", err)
	}
	return nil
}

func (de *DetectionEngine) loadRules(rules map[ruleset.RuleID]*ruleset.Rule) error {
	de.rules = rules
	de.compositeEngineRules = make(map[ruleset.RuleID][]engineRule)
	de.compositePartsByRule = make(map[ruleset.RuleID][]*engineRule)

	// First pass: build event/agg matchRules and composite engineRules.
	for _, rule := range rules {
		if de.scopeRouter != nil && rule.Type != ruleset.TypeComposite {
			if err := de.validateRuleScopes(rule); err != nil {
				return err
			}
		}

		var err error
		switch rule.Type {
		case ruleset.TypeEvent:
			var er engineRule
			if er, err = de.buildEventRule(rule); err != nil {
				return fmt.Errorf("%v: %w", rule.File, err)
			}
			de.matchRules = append(de.matchRules, er)
		case ruleset.TypeAggregation:
			var er engineRule
			if er, err = de.buildAggregationRule(rule); err != nil {
				return fmt.Errorf("%v: %w", rule.File, err)
			}
			de.matchRules = append(de.matchRules, er)
		case ruleset.TypeComposite:
			var ers []engineRule
			if ers, err = de.buildCompositeRules(rule); err != nil {
				return fmt.Errorf("%v: %w", rule.File, err)
			}
			de.compositeEngineRules[rule.ID] = ers
		}
	}

	// Second pass: validate composite rule references and build lookup map.
	for compositeRuleID, ers := range de.compositeEngineRules {
		compositeRule := de.rules[compositeRuleID]
		for i, part := range compositeRule.CompositeDtx.Parts {
			ref, ok := de.rules[part.Rule]
			if !ok {
				return fmt.Errorf("%v: composite part %q references unknown rule ID %d",
					compositeRule.File, part.Name, part.Rule)
			}
			if ref.Type != ruleset.TypeEvent && ref.Type != ruleset.TypeAggregation {
				return fmt.Errorf("%v: composite part %q references rule %d of type %q (must be event or aggregation)",
					compositeRule.File, part.Name, part.Rule, ref.Type)
			}
			de.compositePartsByRule[part.Rule] = append(de.compositePartsByRule[part.Rule], &ers[i])
		}
	}

	de.buildRuleScopeMaps()
	return nil
}

func (de *DetectionEngine) validateRuleScopes(rule *ruleset.Rule) error {
	if len(rule.Scopes) == 0 {
		return fmt.Errorf("%v: rule %v: scope filtering is enabled but no scopes defined",
			rule.File, rule.ID)
	}
	for _, src := range rule.Scopes {
		if !de.scopeRouter.HasScope(src) {
			return fmt.Errorf("%v: rule %v: references unknown scope %q",
				rule.File, rule.ID, src)
		}
	}
	return nil
}

func (de *DetectionEngine) buildRuleScopeMaps() {
	if de.scopeRouter == nil {
		return
	}
	de.matchRulesByScope = make(map[string][]engineRule)
	for _, er := range de.matchRules {
		for _, src := range er.scopes {
			de.matchRulesByScope[src] = append(de.matchRulesByScope[src], er)
		}
	}
	de.activeScopeSet = make(map[string]struct{}, len(de.matchRulesByScope))
	for scope := range de.matchRulesByScope {
		de.activeScopeSet[scope] = struct{}{}
	}
	var unreferenced []string
	for _, name := range de.scopeRouter.ScopeNames() {
		if _, ok := de.activeScopeSet[name]; !ok {
			unreferenced = append(unreferenced, name)
		}
	}
	if len(unreferenced) > 0 {
		slices.Sort(unreferenced)
		de.Logger.Warn("scopes not referenced by any rule", "scopes", unreferenced)
	}
}

func (de *DetectionEngine) buildEventRule(rule *ruleset.Rule) (engineRule, error) {
	er := engineRule{
		id:           rule.ID,
		ruleType:     rule.Type,
		scopes:       rule.Scopes,
		alertEnabled: rule.AlertEnabled(),
	}
	var err error
	if len(rule.EventDtx.Match) != 0 {
		if er.match, err = de.compileMatch(rule.EventDtx.Match); err != nil {
			return engineRule{}, err
		}
	}
	if len(rule.EventDtx.ExtMatch) != 0 {
		if er.extMatch, err = de.compileExtMatch(rule.ID, rule.EventDtx.ExtMatch); err != nil {
			return engineRule{}, err
		}
	}
	if er.riskEntries, err = de.buildRiskEntries(rule); err != nil {
		return engineRule{}, err
	}
	return er, nil
}

func (de *DetectionEngine) buildAggregationRule(rule *ruleset.Rule) (engineRule, error) {
	er := engineRule{
		id:           rule.ID,
		ruleType:     rule.Type,
		scopes:       rule.Scopes,
		groupBy:      rule.AggDtx.GroupBy,
		timespan:     rule.AggDtx.Timespan,
		slide:        rule.AggDtx.Slide,
		alertEnabled: rule.AlertEnabled(),
	}
	if rule.AggDtx.EventTime != nil {
		er.eventTime = &engineEventTime{
			field:           rule.AggDtx.EventTime.Field,
			layout:          rule.AggDtx.EventTime.Layout,
			allowedLateness: rule.AggDtx.EventTime.AllowedLateness,
		}
	}
	var err error
	if len(rule.AggDtx.Match) != 0 {
		if er.match, err = de.compileMatch(rule.AggDtx.Match); err != nil {
			return engineRule{}, err
		}
	}
	if len(rule.AggDtx.ExtMatch) != 0 {
		if er.extMatch, err = de.compileExtMatch(rule.ID, rule.AggDtx.ExtMatch); err != nil {
			return engineRule{}, err
		}
	}
	if len(rule.AggDtx.Aggregation) != 0 {
		if er.aggregation, err = de.compileAggregation(rule.AggDtx.Aggregation); err != nil {
			return engineRule{}, err
		}
	}
	if len(rule.AggDtx.Projections) != 0 {
		if er.projections, err = de.compileProjections(rule.AggDtx.Projections); err != nil {
			return engineRule{}, err
		}
	}
	if er.riskEntries, err = de.buildRiskEntries(rule); err != nil {
		return engineRule{}, err
	}
	return er, nil
}

func (de *DetectionEngine) buildCompositeRules(rule *ruleset.Rule) ([]engineRule, error) {
	riskEntries, err := de.buildRiskEntries(rule)
	if err != nil {
		return nil, err
	}

	parts := rule.CompositeDtx.Parts
	ers := make([]engineRule, len(parts))
	for i := range parts {
		er := engineRule{
			id:           rule.ID,
			ruleType:     rule.Type,
			partIdx:      i,
			partCount:    len(parts),
			ordered:      rule.CompositeDtx.Ordered,
			groupBy:      parts[i].GroupBy,
			store:        parts[i].Store,
			timespan:     rule.CompositeDtx.Timespan,
			ttl:          rule.CompositeDtx.TTL,
			riskEntries:  riskEntries,
			alertEnabled: rule.AlertEnabled(),
		}
		if parts[i].EventTime != nil {
			er.eventTime = &engineEventTime{
				field:           parts[i].EventTime.Field,
				layout:          parts[i].EventTime.Layout,
				allowedLateness: rule.CompositeDtx.AllowedLateness,
			}
		}
		ers[i] = er
	}
	return ers, nil
}

func (de *DetectionEngine) buildRiskEntries(rule *ruleset.Rule) ([]engineRiskEntry, error) {
	if len(rule.Risk) == 0 {
		return nil, nil
	}
	entries := make([]engineRiskEntry, len(rule.Risk))
	for i, re := range rule.Risk {
		field := re.Field
		if re.Part != "" {
			field = append([]string{re.Part, "data"}, field...)
		}
		entry := engineRiskEntry{
			entityType: re.EntityType,
			field:      field,
			score:      re.Score,
			scaling:    re.EffectiveScaling(),
			decay:      string(re.Decay),
		}

		if re.TTL != 0 {
			entry.ttlSeconds = int64(re.TTL.Seconds())
		} else if de.config.Risk != nil && de.config.Risk.Defaults.TTL != 0 {
			entry.ttlSeconds = int64(de.config.Risk.Defaults.TTL.Seconds())
		} else {
			entry.ttlSeconds = 3600 // 1 hour fallback
		}

		if entry.decay == "" {
			if de.config.Risk != nil && de.config.Risk.Defaults.Decay != "" {
				entry.decay = string(de.config.Risk.Defaults.Decay)
			} else {
				entry.decay = "none"
			}
		}

		if re.Normalize != "" {
			prog, err := de.compileNormalize(re.Normalize)
			if err != nil {
				return nil, fmt.Errorf("risk[%d]: normalize: %w", i, err)
			}
			entry.normalize = prog
		}
		entries[i] = entry
	}
	return entries, nil
}

func (de *DetectionEngine) compileNormalize(ex string) (*vm.Program, error) {
	opts := []expr.Option{expr.Env(normalizeEnv{}), expr.AsKind(reflect.String)} //nolint:prealloc
	lfOpts, patcher := de.liteFuncs.CompileOpts(litefunc.EnvNormalize)
	opts = append(opts, lfOpts...)
	prog, err := expr.Compile(ex, opts...)
	if err != nil {
		return nil, litefunc.WrapCompileError(patcher, err)
	}
	return prog, nil
}

func (de *DetectionEngine) compileMatch(ex string) (*vm.Program, error) {
	opts := append([]expr.Option{expr.Env(matchEnv{}), expr.AsBool()}, matchCompileOpts()...)
	lfOpts, patcher := de.liteFuncs.CompileOpts(litefunc.EnvMatch)
	opts = append(opts, lfOpts...)
	prog, err := expr.Compile(ex, opts...)
	if err != nil {
		return nil, fmt.Errorf("match: %w", litefunc.WrapCompileError(patcher, err))
	}
	return prog, nil
}

func (de *DetectionEngine) compileExtMatch(rid ruleset.RuleID, exprs []string) ([]*vm.Program, error) {
	opts := append([]expr.Option{expr.Env(extMatchEnv{}), expr.AsBool()}, extMatchCompileOpts()...)
	opts = append(opts, de.engineOpts()...)
	opts = append(opts, de.kvOpts(rid)...)
	opts = append(opts, de.logOpts()...)
	lfOpts, patcher := de.liteFuncs.CompileOpts(litefunc.EnvExtendedMatch)
	opts = append(opts, lfOpts...)
	progs := make([]*vm.Program, len(exprs))
	for i, ex := range exprs {
		prog, err := expr.Compile(ex, opts...)
		if err != nil {
			return nil, fmt.Errorf("extended_match[%v]: %w", i, litefunc.WrapCompileError(patcher, err))
		}
		progs[i] = prog
	}
	return progs, nil
}

func (de *DetectionEngine) compileAggregation(ex string) (*vm.Program, error) {
	opts := append([]expr.Option{expr.Env(aggregationEnv{}), expr.AsBool()}, aggCompileOpts()...)
	opts = append(opts, de.logOpts()...)
	lfOpts, patcher := de.liteFuncs.CompileOpts(litefunc.EnvAggregation)
	opts = append(opts, lfOpts...)
	prog, err := expr.Compile(ex, opts...)
	if err != nil {
		return nil, fmt.Errorf("aggregation: %w", litefunc.WrapCompileError(patcher, err))
	}
	return prog, nil
}

func (de *DetectionEngine) compileProjections(raw map[string]string) (map[string]*vm.Program, error) {
	opts := append([]expr.Option{expr.Env(projectionEnv{})}, projCompileOpts()...)
	opts = append(opts, de.logOpts()...)
	lfOpts, patcher := de.liteFuncs.CompileOpts(litefunc.EnvProjections)
	opts = append(opts, lfOpts...)
	progs := make(map[string]*vm.Program, len(raw))
	for field, ex := range raw {
		prog, err := expr.Compile(ex, opts...)
		if err != nil {
			return nil, fmt.Errorf("projections[%v]: %w", field, litefunc.WrapCompileError(patcher, err))
		}
		progs[field] = prog
	}
	return progs, nil
}
