package main

import (
	"os"

	"github.com/3vsms/inobi/internal/ruletest"
)

type TestCmd struct {
	configFlag

	Path    string   `arg:"" optional:"" default:"tests" help:"Test file or directory (default: ${default})." type:"path"`
	Alerts  bool     `help:"Print the alerts each test produces."`
	Indent  bool     `help:"Indent printed alerts (implies --alerts)."`
	Satisfy []string `help:"Treat these test requirements as met (e.g. --satisfy geoip,udf)." sep:","`
	Debug   bool     `help:"Print engine debug logs after the tests."`
}

func (cmd *TestCmd) Run() error {
	cfg, err := cmd.load()
	if err != nil {
		return err
	}
	printAlert := 0
	switch {
	case cmd.Indent:
		printAlert = 2
	case cmd.Alerts:
		printAlert = 1
	}
	opts := ruletest.Options{
		RulesDir:     cfg.Rules.Directory,
		FunctionsDir: cfg.Functions.Directory,
		ScopesDir:    cfg.Scopes.Directory,
		GeoDB:        cfg.GeoIP.Path,
		PrintAlert:   printAlert,
		Satisfy:      cmd.Satisfy,
		Debug:        cmd.Debug,
		Version:      resolveVersion(),
	}
	info, err := os.Stat(cmd.Path)
	if err != nil {
		return err
	}
	if info.IsDir() {
		return ruletest.RunAllTests(opts, cmd.Path)
	}
	return ruletest.RunTest(opts, cmd.Path)
}
