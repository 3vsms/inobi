// Package ruletest orchestrates the execution of rule tests.
package ruletest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/3vsms/inobi/internal/config"
	"github.com/3vsms/inobi/internal/engine"
	"github.com/3vsms/inobi/internal/litefunc"
	"github.com/3vsms/inobi/internal/ruleset"
	"github.com/3vsms/inobi/internal/streams"
)

type runner struct {
	engineConfig config.Config
	rules        map[ruleset.RuleID]*ruleset.Rule
	deprecated   map[ruleset.RuleID]struct{}
	satisfied    map[string]struct{}
	version      string
	results      chan result
	printPassed  bool // when true, prints all test results (not just failures)
	printAlert   int
	debugBuf     *bytes.Buffer
}

var ErrTestFailed = errors.New("rule test(s) failed")

// Options configures a rule test run.
type Options struct {
	RulesDir     string
	FunctionsDir string
	ScopesDir    string
	PrintAlert   int // 0: none, 1: compact, 2: indented
	GeoDB        string
	Satisfy      []string // requirements to treat as satisfied
	Debug        bool
	Version      string
}

func RunTest(opts Options, testPath string) error {
	r, err := newRunner(opts, true)
	if err != nil {
		return err
	}

	cfg, skip, err := loadTest(testPath, r.rules, r.deprecated)
	if err != nil {
		return err
	}
	if skip {
		fmt.Printf("Skipped: rule %d is deprecated\n", cfg.RuleID)
		return nil
	}
	if missing := unsatisfiedRequires(cfg.Requires, r.satisfied); len(missing) > 0 {
		fmt.Printf("Warning: rule %d skipped, requires %v\n", cfg.RuleID, missing)
		return nil
	}
	r.results = make(chan result, 1)
	if err := r.runTestConfig(cfg); err != nil {
		return err
	}

	r.flushDebugLogs()
	close(r.results)
	res := <-r.results
	printScopeWarning(opts.ScopesDir, r.rules)
	if res.Passed != res.Total {
		return ErrTestFailed
	}
	return nil
}

func RunAllTests(opts Options, testsDir string) error {
	r, err := newRunner(opts, opts.PrintAlert > 0)
	if err != nil {
		return err
	}
	var liteFuncs *litefunc.Registry
	if opts.FunctionsDir != "" {
		liteFuncs, err = litefunc.Load(opts.FunctionsDir)
		if err != nil {
			return err
		}
	}
	if err := engine.ValidateRules(r.rules, liteFuncs); err != nil {
		return err
	}
	tests, skipped, err := loadTests(testsDir, r.rules, r.deprecated)
	if err != nil {
		return err
	}
	r.results = make(chan result, len(tests))

	for _, rid := range skipped {
		fmt.Printf("Skipped: rule %d is deprecated\n\n", rid)
	}
	var reqSkipped int
	for _, rid := range slices.Sorted(maps.Keys(tests)) {
		cfg := tests[rid]
		if missing := unsatisfiedRequires(cfg.Requires, r.satisfied); len(missing) > 0 {
			fmt.Printf("Warning: rule %d skipped, requires %v\n\n", rid, missing)
			reqSkipped++
			continue
		}
		if err := r.runTestConfig(cfg); err != nil {
			return err
		}
		fmt.Println()
	}

	close(r.results)
	var passed, total int
	for res := range r.results {
		passed += res.Passed
		total += res.Total
	}
	totalSkipped := len(skipped) + reqSkipped
	if totalSkipped > 0 {
		fmt.Printf("Summary: %v/%v tests passed, %v skipped\n", passed, total, totalSkipped)
	} else {
		fmt.Printf("Summary: %v/%v tests passed\n", passed, total)
	}
	r.flushDebugLogs()
	printScopeWarning(opts.ScopesDir, r.rules)
	if passed != total {
		return ErrTestFailed
	}
	return nil
}

func newRunner(opts Options, printPassed bool) (runner, error) {
	var debugBuf *bytes.Buffer
	if opts.Debug {
		debugBuf = &bytes.Buffer{}
	}
	satisfied := make(map[string]struct{}, len(opts.Satisfy)+1)
	for _, s := range opts.Satisfy {
		satisfied[s] = struct{}{}
	}
	if opts.GeoDB != "" {
		satisfied["geoip"] = struct{}{}
	}
	cfg := config.NewTestConfig(opts.GeoDB, debugBuf)
	cfg.Functions.Directory = opts.FunctionsDir
	cfg.Scopes.Directory = opts.ScopesDir
	rules, deprecated, err := ruleset.LoadRules(opts.RulesDir)
	if err != nil {
		return runner{}, err
	}
	return runner{
		engineConfig: cfg,
		rules:        rules,
		deprecated:   deprecated,
		satisfied:    satisfied,
		version:      opts.Version,
		printPassed:  printPassed,
		printAlert:   opts.PrintAlert,
		debugBuf:     debugBuf,
	}, nil
}

func (r *runner) runTestConfig(cfg *testConfig) error {
	engineCfg := r.engineConfig
	if cfg.hasRiskTests {
		engineCfg.Risk = &config.RiskConfig{}
	}
	rules := map[ruleset.RuleID]*ruleset.Rule{cfg.RuleID: r.rules[cfg.RuleID]}
	if r.rules[cfg.RuleID].Type == ruleset.TypeComposite {
		for _, part := range r.rules[cfg.RuleID].CompositeDtx.Parts {
			rules[part.Rule] = r.rules[part.Rule]
		}
	}
	de, err := engine.NewDetectionEngine(engineCfg, rules, r.version)
	if err != nil {
		return err
	}
	lc := de.NewLifecycle(context.Background())
	defer lc.Close()
	source, err := newTestSource(lc.Ingest, lc.StopIngest, cfg, *de.Logger.Logger)
	if err != nil {
		return err
	}
	sinks := []streams.Sink{newTestSink(cfg, r.results, r.printPassed, r.printAlert)}
	err = de.RunWithSourceSinks(lc, source, sinks)
	if err != nil {
		return err
	}
	return nil
}

func printScopeWarning(scopesDir string, rules map[ruleset.RuleID]*ruleset.Rule) {
	if scopesDir != "" {
		return
	}
	for _, rule := range rules {
		if len(rule.Scopes) > 0 {
			fmt.Printf("\nWarning: tested rule(s) contained scope references, but scope filtering is off (scopes.directory not set)\n")
			return
		}
	}
}

func (r *runner) flushDebugLogs() {
	if r.debugBuf == nil || r.debugBuf.Len() == 0 {
		return
	}
	fmt.Println("\n--- debug ---")
	fmt.Print(r.debugBuf.String())
}
