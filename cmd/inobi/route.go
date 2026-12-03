package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"os"

	"golang.org/x/term"

	"github.com/3vsms/inobi/internal/scopeset"
)

type RouteCmd struct {
	configFlag

	Events []string `short:"e" sep:"none" help:"JSON event to route; repeatable. Reads one event per line from stdin if omitted."`
	JSON   bool     `help:"Print results as JSON lines."`
}

func (cmd *RouteCmd) Run() error {
	cfg, err := cmd.load()
	if err != nil {
		return err
	}
	if cfg.Scopes.Directory == "" {
		return errors.New("scopes.directory is not set in the config")
	}
	router, err := scopeset.Load(cfg.Scopes.Directory)
	if err != nil {
		return err
	}

	events := cmd.Events
	if len(events) == 0 {
		if isTerminal(os.Stdin) {
			fmt.Fprintln(os.Stderr, "reading events from stdin, one per line (Ctrl-D to finish)")
		}
		scanner := bufio.NewScanner(os.Stdin)
		scanner.Buffer(nil, 16<<20)
		for scanner.Scan() {
			if line := scanner.Text(); line != "" {
				events = append(events, line)
			}
		}
		if err := scanner.Err(); err != nil {
			return fmt.Errorf("reading stdin: %w", err)
		}
	}

	invalid := 0
	for _, e := range events {
		if !json.Valid([]byte(e)) {
			invalid++
			fmt.Fprintf(os.Stderr, "invalid JSON: %s\n", e)
			continue
		}
		scope := router.Route(e)
		switch {
		case cmd.JSON:
			out := struct {
				Scope *string         `json:"scope"`
				Event json.RawMessage `json:"event"`
			}{Event: json.RawMessage(e)}
			if scope != "" {
				out.Scope = &scope
			}
			b, err := json.Marshal(out)
			if err != nil {
				return err
			}
			fmt.Println(string(b))
		case scope == "":
			fmt.Printf("%-30s %s\n", "(no match)", e)
		default:
			fmt.Printf("%-30s %s\n", scope, e)
		}
	}
	if invalid > 0 {
		return fmt.Errorf("%d of %d events were not valid JSON", invalid, len(events))
	}
	return nil
}

func isTerminal(f *os.File) bool {
	return term.IsTerminal(int(f.Fd())) //nolint:gosec // file descriptors fit in int
}
