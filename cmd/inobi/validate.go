package main

import (
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"os"
	"slices"
	"strings"

	"github.com/3vsms/inobi/internal/config"
	"github.com/3vsms/inobi/internal/engine"
	"github.com/3vsms/inobi/internal/litefunc"
	"github.com/3vsms/inobi/internal/ruleset"
	"github.com/3vsms/inobi/internal/scopeset"
)

type ValidateCmd struct {
	configFlag

	Strict bool `help:"Fail if anything is logged at warning level or above."`
}

func (cmd *ValidateCmd) Run() error {
	cfg, err := cmd.load()
	if err != nil {
		return err
	}
	logs := &logPrinter{w: os.Stderr}
	cfg.State.InMemory = true
	cfg.Logging = config.LoggingConfig{Level: config.LoggingInfo, Writer: logs}
	rules, deprecated, err := ruleset.LoadRules(cfg.Rules.Directory)
	if err != nil {
		return err
	}
	if _, err := engine.NewDetectionEngine(cfg, rules, ""); err != nil {
		return err
	}
	if cmd.Strict && logs.warnings > 0 {
		return fmt.Errorf("%d warning(s) with --strict", logs.warnings)
	}

	summary := []string{plural(len(rules), "rule")}
	if len(deprecated) > 0 {
		summary[0] += fmt.Sprintf(" (+%d deprecated)", len(deprecated))
	}
	if cfg.Scopes.Directory != "" {
		router, err := scopeset.Load(cfg.Scopes.Directory)
		if err != nil {
			return err
		}
		summary = append(summary, plural(len(router.ScopeNames()), "scope"))
	}
	if cfg.Functions.Directory != "" {
		reg, err := litefunc.Load(cfg.Functions.Directory)
		if err != nil {
			return err
		}
		summary = append(summary, plural(len(reg.Names()), "function"))
	}
	fmt.Printf("OK: %s\n", strings.Join(summary, ", "))
	return nil
}

func plural(n int, noun string) string {
	if n == 1 {
		return "1 " + noun
	}
	return fmt.Sprintf("%d %ss", n, noun)
}

type logPrinter struct {
	w        io.Writer
	warnings int
}

func (p *logPrinter) Write(b []byte) (int, error) {
	var rec map[string]any
	if err := json.Unmarshal(b, &rec); err != nil {
		return p.w.Write(b)
	}
	level, _ := rec["level"].(string)
	msg, _ := rec["msg"].(string)
	if level == "WARN" || level == "ERROR" {
		p.warnings++
	}
	delete(rec, "time")
	delete(rec, "level")
	delete(rec, "msg")
	var sb strings.Builder
	fmt.Fprintf(&sb, "%s: %s", strings.ToLower(level), msg)
	for _, k := range slices.Sorted(maps.Keys(rec)) {
		v, _ := json.Marshal(rec[k])
		fmt.Fprintf(&sb, " %s=%s", k, v)
	}
	sb.WriteByte('\n')
	if _, err := io.WriteString(p.w, sb.String()); err != nil {
		return 0, err
	}
	return len(b), nil
}
