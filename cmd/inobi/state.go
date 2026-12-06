package main

import (
	"bufio"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"text/tabwriter"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/3vsms/inobi/internal/config"
	"github.com/3vsms/inobi/internal/engine"
	"github.com/3vsms/inobi/internal/ruleset"
	"github.com/3vsms/inobi/internal/state"
)

type StateCmd struct {
	Stats   StateStatsCmd   `cmd:"" help:"Show how much state each rule and kind holds."`
	List    StateListCmd    `cmd:"" help:"List state entries."`
	Delete  StateDeleteCmd  `cmd:"" help:"Delete state entries."`
	Risk    StateRiskCmd    `cmd:"" help:"Show or reset entity risk scores."`
	Sources StateSourcesCmd `cmd:"" help:"Show or reset saved input positions."`
}

type stateFilter struct {
	Rule *int     `help:"Only state of this rule."`
	Kind []string `help:"Only these kinds: kv, composite, timeout, risk, source, window." enum:"kv,composite,timeout,risk,source,window" sep:","`
}

func (f stateFilter) filter() state.Filter {
	var sf state.Filter
	for _, k := range f.Kind {
		sf.Kinds = append(sf.Kinds, state.Kind(k))
	}
	if f.Rule != nil {
		rid := ruleset.RuleID(*f.Rule)
		sf.RuleID = &rid
	}
	return sf
}

func (f stateFilter) describe() string {
	kinds := "all kinds"
	if len(f.Kind) > 0 {
		kinds = strings.Join(f.Kind, ", ")
	}
	if f.Rule != nil {
		return fmt.Sprintf("%s of rule %d", kinds, *f.Rule)
	}
	return kinds
}

func openState(cfg config.Config) (*state.DB, error) {
	db, err := state.Open(state.Options{Dir: cfg.State.Directory, MustExist: true, SyncWrites: true})
	if errors.Is(err, state.ErrNotExist) {
		return nil, fmt.Errorf("%w; check state.directory in the config", err)
	}
	return db, err
}

type StateStatsCmd struct {
	configFlag
	stateFilter

	JSON bool `help:"Print as JSON."`
}

type usageRow struct {
	Kind  state.Kind     `json:"kind"`
	Rule  ruleset.RuleID `json:"rule,omitempty"`
	Title string         `json:"title,omitempty"`
	Keys  int64          `json:"keys"`
	Bytes int64          `json:"bytes"`
}

func (cmd *StateStatsCmd) Run() error {
	cfg, err := cmd.load()
	if err != nil {
		return err
	}
	db, err := openState(cfg)
	if err != nil {
		return err
	}
	defer db.Close() //nolint:errcheck
	usage, err := db.Usage(cmd.filter())
	if err != nil {
		return err
	}
	titles := loadRuleTitles(cfg)

	rows := make([]usageRow, len(usage))
	var total usageRow
	unknown := []ruleset.RuleID{}
	for i, u := range usage {
		rows[i] = usageRow{Kind: u.Kind, Rule: u.RuleID, Keys: u.Keys, Bytes: u.Bytes}
		if u.RuleID != 0 && titles != nil {
			title, ok := titles[u.RuleID]
			if !ok {
				title = "(rule not found)"
				if !slices.Contains(unknown, u.RuleID) {
					unknown = append(unknown, u.RuleID)
				}
			}
			rows[i].Title = title
		}
		total.Keys += u.Keys
		total.Bytes += u.Bytes
	}

	if cmd.JSON {
		return printJSON(struct {
			FormatVersion int              `json:"format_version"`
			Usage         []usageRow       `json:"usage"`
			Keys          int64            `json:"total_keys"`
			Bytes         int64            `json:"total_bytes"`
			UnknownRules  []ruleset.RuleID `json:"unknown_rules"`
		}{state.FormatVersion, rows, total.Keys, total.Bytes, unknown})
	}
	if len(rows) == 0 {
		fmt.Printf("no state (%s)\n", cmd.describe())
		return nil
	}
	w := newTable()
	w.printf("RULE\tKIND\tKEYS\tSIZE\tTITLE\n")
	var prev ruleset.RuleID
	for _, r := range rows {
		rule, title := "-", ""
		if r.Rule != 0 {
			rule = fmt.Sprint(r.Rule)
			if r.Rule != prev {
				title = r.Title
			}
		}
		prev = r.Rule
		w.printf("%s\t%s\t%d\t%s\t%s\n", rule, r.Kind, r.Keys, formatBytes(r.Bytes), title)
	}
	w.printf("\ttotal\t%d\t%s\t\n", total.Keys, formatBytes(total.Bytes))
	w.flush()
	fmt.Printf("\nformat version %d\n", state.FormatVersion)
	for _, rid := range unknown {
		fmt.Printf("rule %d is not in %s; remove its state with: inobi state delete --rule %d\n",
			rid, cfg.Rules.Directory, rid)
	}
	return nil
}

// loadRuleTitles returns nil if the rules cannot be loaded, so state stays inspectable with broken rules.
func loadRuleTitles(cfg config.Config) map[ruleset.RuleID]string {
	rules, deprecated, err := ruleset.LoadRules(cfg.Rules.Directory)
	if err != nil {
		fmt.Fprintf(os.Stderr, "warning: rule titles unavailable: %v\n", err)
		return nil
	}
	titles := make(map[ruleset.RuleID]string, len(rules)+len(deprecated))
	for id, r := range rules {
		titles[id] = r.Title
	}
	for id := range deprecated {
		titles[id] = "(deprecated)"
	}
	return titles
}

type StateListCmd struct {
	configFlag
	stateFilter

	JSON bool `help:"Print as JSON with full values."`
}

func (cmd *StateListCmd) Run() error {
	cfg, err := cmd.load()
	if err != nil {
		return err
	}
	db, err := openState(cfg)
	if err != nil {
		return err
	}
	defer db.Close() //nolint:errcheck
	entries, err := db.Entries(cmd.filter())
	if err != nil {
		return err
	}

	if cmd.JSON {
		type jsonEntry struct {
			Kind    state.Kind      `json:"kind"`
			Rule    ruleset.RuleID  `json:"rule,omitempty"`
			Key     string          `json:"key"`
			Bytes   int64           `json:"bytes"`
			Expires *time.Time      `json:"expires,omitempty"`
			Value   json.RawMessage `json:"value"`
		}
		out := make([]jsonEntry, len(entries))
		for i, e := range entries {
			out[i] = jsonEntry{Kind: e.Kind, Rule: e.RuleID, Key: e.Key, Bytes: e.Size, Value: jsonValue(e.Value)}
			if !e.ExpiresAt.IsZero() {
				out[i].Expires = &e.ExpiresAt
			}
		}
		return printJSON(out)
	}
	if len(entries) == 0 {
		fmt.Printf("no state (%s)\n", cmd.describe())
		return nil
	}
	w := newTable()
	w.printf("KIND\tKEY\tSIZE\tEXPIRES\tVALUE\n")
	for _, e := range entries {
		w.printf("%s\t%s\t%s\t%s\t%s\n", e.Kind, e.Key, formatBytes(e.Size), formatExpiry(e.ExpiresAt), displayValue(e.Value, 80))
	}
	w.flush()
	fmt.Printf("\n%s\n", countEntries(len(entries)))
	return nil
}

type StateDeleteCmd struct {
	configFlag
	stateFilter

	Yes bool `help:"Delete without asking."`
}

func (cmd *StateDeleteCmd) Run() error {
	cfg, err := cmd.load()
	if err != nil {
		return err
	}
	db, err := openState(cfg)
	if err != nil {
		return err
	}
	defer db.Close() //nolint:errcheck
	usage, err := db.Usage(cmd.filter())
	if err != nil {
		return err
	}
	var keys int64
	for _, u := range usage {
		keys += u.Keys
	}
	if keys == 0 {
		fmt.Printf("nothing to delete (%s)\n", cmd.describe())
		return nil
	}
	if !cmd.Yes {
		ok, err := confirm(fmt.Sprintf("delete %s (%s)?", countEntries(int(keys)), cmd.describe()))
		if err != nil || !ok {
			return err
		}
	}
	n, err := db.DeleteEntries(cmd.filter())
	if err != nil {
		return err
	}
	fmt.Printf("deleted %s\n", countEntries(n))
	return nil
}

func confirm(prompt string) (bool, error) {
	if !isTerminal(os.Stdin) {
		return false, errors.New("stdin is not a terminal; pass --yes to confirm")
	}
	fmt.Printf("%s [y/N]: ", prompt)
	line, _ := bufio.NewReader(os.Stdin).ReadString('\n')
	switch strings.ToLower(strings.TrimSpace(line)) {
	case "y", "yes":
		return true, nil
	}
	fmt.Println("canceled")
	return false, nil
}

type StateRiskCmd struct {
	configFlag

	Entity string `help:"Show one entity's contributions, given as type:value (e.g. user:alice)." placeholder:"TYPE:VALUE"`
	Reset  bool   `help:"Delete the entity's risk score and alerted level (requires --entity)."`
	JSON   bool   `help:"Print as JSON."`
}

type riskContribRow struct {
	Rule      ruleset.RuleID `json:"rule"`
	Title     string         `json:"title,omitempty"`
	Base      float64        `json:"base_score"`
	Effective float64        `json:"effective_score"`
	Created   time.Time      `json:"created"`
	Expires   time.Time      `json:"expires"`
}

type riskRow struct {
	Type          string           `json:"entity_type"`
	Value         string           `json:"entity_value"`
	Score         float64          `json:"score"`
	Level         string           `json:"level,omitempty"`
	AlertedLevel  string           `json:"alerted_level,omitempty"`
	Contributions []riskContribRow `json:"contributions"`
}

func (cmd *StateRiskCmd) Run() error {
	if cmd.Reset && cmd.Entity == "" {
		return errors.New("--reset requires --entity; to reset all risk use: inobi state delete --kind risk")
	}
	cfg, err := cmd.load()
	if err != nil {
		return err
	}
	db, err := openState(cfg)
	if err != nil {
		return err
	}
	defer db.Close() //nolint:errcheck

	var entities []state.RiskEntity
	if cmd.Entity != "" {
		typ, val, ok := strings.Cut(cmd.Entity, ":")
		if !ok || typ == "" || val == "" {
			return fmt.Errorf("--entity must be type:value, got %q", cmd.Entity)
		}
		if cmd.Reset {
			found, err := db.Risk().Delete(typ, val)
			if err != nil {
				return err
			}
			if !found {
				fmt.Printf("no risk state for %s\n", cmd.Entity)
				return nil
			}
			fmt.Printf("reset risk for %s\n", cmd.Entity)
			return nil
		}
		contribs, err := db.Risk().Contributions(typ, val)
		if err != nil {
			return err
		}
		rank, alerted, err := db.Risk().AlertedLevel(typ, val)
		if err != nil {
			return err
		}
		entities = []state.RiskEntity{{Type: typ, Value: val, Contributions: contribs, AlertedLevel: rank, Alerted: alerted}}
	} else if entities, err = db.Risk().Entities(); err != nil {
		return err
	}

	rows := riskRows(entities, cfg, loadRuleTitles(cfg), time.Now())
	if cmd.JSON {
		if cmd.Entity != "" {
			if len(rows) == 0 {
				return printJSON(nil)
			}
			return printJSON(rows[0])
		}
		return printJSON(rows)
	}
	if len(rows) == 0 {
		if cmd.Entity != "" {
			fmt.Printf("no risk for %s\n", cmd.Entity)
		} else {
			fmt.Println("no risk state")
		}
		return nil
	}
	if cmd.Entity != "" {
		printRiskEntity(rows[0])
		return nil
	}
	w := newTable()
	w.printf("ENTITY\tSCORE\tLEVEL\tALERTED\tCONTRIBUTIONS\n")
	for _, r := range rows {
		w.printf("%s:%s\t%.1f\t%s\t%s\t%d\n", r.Type, r.Value, r.Score, dash(r.Level), dash(r.AlertedLevel), len(r.Contributions))
	}
	w.flush()
	return nil
}

// riskRows drops entities with no active contributions.
func riskRows(entities []state.RiskEntity, cfg config.Config, titles map[ruleset.RuleID]string, now time.Time) []riskRow {
	var rows []riskRow
	for _, ent := range entities {
		active, effective, total := engine.RiskScore(ent.Contributions, now)
		if len(active) == 0 {
			continue
		}
		row := riskRow{Type: ent.Type, Value: ent.Value, Score: total}
		if cfg.Risk != nil {
			if t, ok := cfg.Risk.Thresholds[ent.Type]; ok {
				row.Level = engine.RiskLevel(total, t)
			}
		}
		if ent.Alerted {
			row.AlertedLevel = engine.RiskLevelName(ent.AlertedLevel)
		}
		for i, c := range active {
			created := time.Unix(c.CreatedAt, 0)
			row.Contributions = append(row.Contributions, riskContribRow{
				Rule:      c.RuleID,
				Title:     titles[c.RuleID],
				Base:      c.Score,
				Effective: effective[i],
				Created:   created,
				Expires:   created.Add(time.Duration(c.TTLSeconds) * time.Second),
			})
		}
		rows = append(rows, row)
	}
	slices.SortStableFunc(rows, func(a, b riskRow) int { return cmp.Compare(b.Score, a.Score) })
	return rows
}

func printRiskEntity(r riskRow) {
	fmt.Printf("%s:%s  score %.1f", r.Type, r.Value, r.Score)
	if r.Level != "" {
		fmt.Printf("  level %s", r.Level)
	}
	if r.AlertedLevel != "" {
		fmt.Printf("  alerted at %s", r.AlertedLevel)
	}
	fmt.Print("\n\n")
	w := newTable()
	w.printf("RULE\tBASE\tEFFECTIVE\tCREATED\tEXPIRES\tTITLE\n")
	for _, c := range r.Contributions {
		w.printf("%d\t%.1f\t%.1f\t%s\t%s\t%s\n", c.Rule, c.Base, c.Effective,
			formatTime(c.Created), formatTime(c.Expires), c.Title)
	}
	w.flush()
}

type StateSourcesCmd struct {
	configFlag

	Reset string `help:"Forget the saved position of this source (ID or file path)." placeholder:"ID"`
	JSON  bool   `help:"Print as JSON."`
}

func (cmd *StateSourcesCmd) Run() error {
	cfg, err := cmd.load()
	if err != nil {
		return err
	}
	db, err := openState(cfg)
	if err != nil {
		return err
	}
	defer db.Close() //nolint:errcheck

	if cmd.Reset != "" {
		ids := []string{cmd.Reset}
		if abs, err := filepath.Abs(cmd.Reset); err == nil && !strings.HasPrefix(cmd.Reset, "file:") {
			ids = append(ids, "file:"+abs)
		}
		for _, id := range ids {
			found, err := db.Sources().Delete(id)
			if err != nil {
				return err
			}
			if found {
				fmt.Printf("reset %s; with start_position resume it is read from the beginning on the next run\n", id)
				return nil
			}
		}
		return fmt.Errorf("no saved position for %s", cmd.Reset)
	}

	positions, err := db.Sources().List()
	if err != nil {
		return err
	}
	if cmd.JSON {
		type jsonPos struct {
			ID       string          `json:"id"`
			Position json.RawMessage `json:"position"`
		}
		out := make([]jsonPos, len(positions))
		for i, p := range positions {
			out[i] = jsonPos{p.ID, jsonValue(p.Value)}
		}
		return printJSON(out)
	}
	if len(positions) == 0 {
		fmt.Println("no saved source positions")
		return nil
	}
	w := newTable()
	w.printf("SOURCE\tPOSITION\n")
	for _, p := range positions {
		w.printf("%s\t%s\n", p.ID, displayValue(p.Value, 0))
	}
	w.flush()
	return nil
}

type table struct{ tw *tabwriter.Writer }

func newTable() table {
	return table{tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)}
}

func (t table) printf(format string, args ...any) { _, _ = fmt.Fprintf(t.tw, format, args...) }

func (t table) flush() { _ = t.tw.Flush() }

func printJSON(v any) error {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func jsonValue(v []byte) json.RawMessage {
	if json.Valid(v) {
		return v
	}
	b, _ := json.Marshal(string(v))
	return b
}

func displayValue(v []byte, limit int) string {
	s := string(v)
	if !utf8.Valid(v) || strings.IndexFunc(s, func(r rune) bool { return !unicode.IsPrint(r) && r != ' ' }) >= 0 {
		s = fmt.Sprintf("0x%x", v)
	}
	if limit > 0 && utf8.RuneCountInString(s) > limit {
		s = string([]rune(s)[:limit]) + "…"
	}
	return s
}

func formatBytes(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for m := n / unit; m >= unit; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), "KMGTPE"[exp])
}

func formatExpiry(t time.Time) string {
	if t.IsZero() {
		return "never"
	}
	return formatTime(t)
}

func formatTime(t time.Time) string {
	return t.Local().Format(time.DateTime)
}

func countEntries(n int) string {
	if n == 1 {
		return "1 entry"
	}
	return fmt.Sprintf("%d entries", n)
}

func dash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}
