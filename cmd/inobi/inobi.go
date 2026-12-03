// Package main is the entry point for the inobi command-line tool.
package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"runtime/debug"
	"syscall"

	"github.com/alecthomas/kong"

	"github.com/3vsms/inobi/internal/config"
	"github.com/3vsms/inobi/internal/engine"
	"github.com/3vsms/inobi/internal/ruleset"
	"github.com/3vsms/inobi/internal/ruletest"
)

const (
	exitError    = 1
	exitUsage    = 2
	exitTestFail = 3

	kongUsageError = 80
)

var version string

type CLI struct {
	Version  kong.VersionFlag `help:"Print version and exit."`
	Run      RunCmd           `cmd:"" help:"Start the detection engine."`
	Validate ValidateCmd      `cmd:"" help:"Check config, rules, scopes and functions without starting."`
	Test     TestCmd          `cmd:"" help:"Run rule tests."`
	Route    RouteCmd         `cmd:"" help:"Show which scope each event routes to."`
	State    StateCmd         `cmd:"" help:"Inspect or reset persisted state (stop inobi first)."`
}

type configFlag struct {
	Config string `short:"c" required:"" help:"Path to config file." type:"path"`
}

func (f configFlag) load() (config.Config, error) {
	return config.LoadConfig(f.Config)
}

func main() {
	var cli CLI
	ctx := kong.Parse(&cli,
		kong.Name("inobi"),
		kong.Description("Streaming detection engine for JSON logs."),
		kong.Vars{"version": resolveVersion()},
		kong.UsageOnError(),
		kong.ConfigureHelp(kong.HelpOptions{
			NoExpandSubcommands: true,
			Compact:             true,
		}),
		kong.Exit(func(code int) {
			if code == kongUsageError {
				code = exitUsage
			}
			os.Exit(code)
		}),
	)
	if err := ctx.Run(); err != nil {
		if errors.Is(err, ruletest.ErrTestFailed) {
			os.Exit(exitTestFail)
		}
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(exitError)
	}
}

type RunCmd struct {
	configFlag

	LogLevel string `help:"Override the configured log level: debug, info, warn or error." enum:"debug,info,warn,error," default:""`
	Stdout   bool   `help:"Print alerts to stdout instead of the configured outputs."`
}

func (cmd *RunCmd) Run() error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cfg, err := cmd.load()
	if err != nil {
		return err
	}
	if cmd.LogLevel != "" {
		cfg.Logging.Level = config.LoggingLevel(cmd.LogLevel)
	}
	if cmd.Stdout {
		cfg.Outputs = []config.OutputConfig{{Type: config.OutputStdout}}
	}
	rules, _, err := ruleset.LoadRules(cfg.Rules.Directory)
	if err != nil {
		return err
	}
	de, err := engine.NewDetectionEngine(cfg, rules, resolveVersion())
	if err != nil {
		return err
	}
	if cmd.Stdout {
		de.Logger.Operational("--stdout set, printing alerts to stdout instead of the configured outputs")
	}
	go handleSignals(cancel, de)
	if err := de.Run(ctx); err != nil {
		de.Logger.Error("engine failed", "error", err)
		return err
	}
	return nil
}

func handleSignals(cancel context.CancelFunc, de *engine.DetectionEngine) {
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)

	s := <-signals
	de.Logger.Operational("shutting down, send another signal to force exit", "signal", s.String())
	cancel()

	s = <-signals
	de.Logger.Operational("forcing shutdown", "signal", s.String())
	os.Exit(exitError)
}

func resolveVersion() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return cmp.Or(version, "dev")
	}
	if info.Main.Version != "" && info.Main.Version != "(devel)" {
		return info.Main.Version
	}
	if version != "" {
		return version
	}
	for _, s := range info.Settings {
		if s.Key == "vcs.revision" && len(s.Value) >= 7 {
			return "dev-" + s.Value[:7]
		}
	}
	return "dev"
}
