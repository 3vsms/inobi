package state

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/3vsms/inobi/internal/ruleset"
)

func openRaw(t *testing.T, dir string, fn func(*badger.Txn) error) {
	t.Helper()
	opts := badger.DefaultOptions(dir)
	opts.Logger = nil
	bdb, err := badger.Open(opts)
	require.NoError(t, err)
	require.NoError(t, bdb.Update(fn))
	require.NoError(t, bdb.Close())
}

func TestOpenStampsAndKeepsVersion(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	db, err := Open(Options{Dir: dir})
	require.NoError(t, err)
	require.NoError(t, db.KV(1).Set("k", "v", time.Hour))
	require.NoError(t, db.Close())

	db, err = Open(Options{Dir: dir})
	require.NoError(t, err)
	defer db.Close() //nolint:errcheck
	v, err := db.KV(1).Get("k")
	require.NoError(t, err)
	assert.Equal(t, "v", v)
}

func TestOpenAdoptsUnversionedState(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	// State written before the version key existed.
	openRaw(t, dir, func(txn *badger.Txn) error {
		return txn.Set([]byte("h:1:k"), []byte(`"old"`))
	})

	db, err := Open(Options{Dir: dir})
	require.NoError(t, err)
	defer db.Close() //nolint:errcheck
	v, err := db.KV(1).Get("k")
	require.NoError(t, err)
	assert.Equal(t, "old", v)
}

func TestOpenRejectsOtherVersion(t *testing.T) {
	t.Parallel()
	for name, val := range map[string][]byte{
		"newer":      binary.AppendUvarint(nil, FormatVersion+1),
		"unreadable": []byte("garbage-value"),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			openRaw(t, dir, func(txn *badger.Txn) error {
				return txn.Set(versionKey, val)
			})
			_, err := Open(Options{Dir: dir})
			require.ErrorIs(t, err, ErrFormatVersion)
		})
	}
}

func TestOperationMetrics(t *testing.T) {
	t.Parallel()
	ops := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "ops_total", Help: "test"}, []string{"operation", "status"})
	db, err := Open(Options{InMemory: true, Operations: ops})
	require.NoError(t, err)
	defer db.Close() //nolint:errcheck

	_, err = db.Timeouts().Check(1, "g", time.Minute)
	require.NoError(t, err)
	_, err = db.Risk().Contributions("user", "alice")
	require.NoError(t, err)

	for _, name := range []string{"check_timeout", "risk_read"} {
		var m dto.Metric
		require.NoError(t, ops.WithLabelValues(name, "success").Write(&m))
		assert.InDelta(t, 1, m.GetCounter().GetValue(), 0, name)
	}
}

func TestView(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	require.NoError(t, db.KV(1).Set("free:form", "v", time.Hour))
	require.NoError(t, db.KV(2).Set("k", "v", 0))
	_, err := db.Timeouts().Check(1, `a\:b:c`, time.Hour)
	require.NoError(t, err)
	require.NoError(t, db.Risk().UpdateContributions(`a:b`, "alice", func(e *[]RiskContribution) time.Duration {
		*e = append(*e, RiskContribution{RuleID: 1, Score: 5})
		return time.Hour
	}))
	require.NoError(t, db.Risk().SetAlertedLevel(`a:b`, "alice", 2, time.Hour))
	require.NoError(t, db.Sources().Save("file:/x.log", map[string]int{"offset": 3}))

	rid := func(id int) *ruleset.RuleID { r := ruleset.RuleID(id); return &r }
	keys := func(f Filter) []string {
		entries, err := db.Entries(f)
		require.NoError(t, err)
		out := make([]string, 0, len(entries))
		for _, e := range entries {
			out = append(out, e.Key)
		}
		return out
	}

	usage, err := db.Usage(Filter{})
	require.NoError(t, err)
	type row struct {
		kind Kind
		rid  ruleset.RuleID
		keys int64
	}
	rows := make([]row, 0, len(usage))
	for _, u := range usage {
		rows = append(rows, row{u.Kind, u.RuleID, u.Keys})
	}
	assert.Equal(t, []row{
		{KindKV, 1, 1}, {KindTimeout, 1, 1}, {KindKV, 2, 1}, {KindRisk, 0, 2}, {KindSource, 0, 1},
	}, rows)

	for _, tc := range []struct {
		name   string
		filter Filter
		want   []string
		err    string
	}{
		{name: "rule", filter: Filter{RuleID: rid(1)}, want: []string{"h:1:free:form", `t:1:a\:b:c`}},
		{name: "kind", filter: Filter{Kinds: []Kind{KindRisk, KindSource}}, want: []string{`r:a\:b:alice`, `rl:a\:b:alice`, "s:file:/x.log"}},
		{name: "rule and kind", filter: Filter{Kinds: []Kind{KindTimeout}, RuleID: rid(1)}, want: []string{`t:1:a\:b:c`}},
		{name: "rule with non-rule kind", filter: Filter{Kinds: []Kind{KindRisk}, RuleID: rid(1)}, err: "is not per rule"},
		{name: "unknown kind", filter: Filter{Kinds: []Kind{"x"}}, err: "unknown state kind"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.err != "" {
				_, err := db.Entries(tc.filter)
				require.ErrorContains(t, err, tc.err)
				return
			}
			assert.Equal(t, tc.want, keys(tc.filter))
		})
	}

	entries, err := db.Entries(Filter{Kinds: []Kind{KindKV}, RuleID: rid(2)})
	require.NoError(t, err)
	require.Len(t, entries, 1)
	assert.True(t, entries[0].ExpiresAt.IsZero(), "no TTL must mean no expiry")

	ents, err := db.Risk().Entities()
	require.NoError(t, err)
	require.Len(t, ents, 1)
	assert.Equal(t, "a:b", ents[0].Type)
	assert.Equal(t, "alice", ents[0].Value)
	assert.Len(t, ents[0].Contributions, 1)
	assert.True(t, ents[0].Alerted)
	assert.Equal(t, 2, ents[0].AlertedLevel)

	n, err := db.DeleteEntries(Filter{RuleID: rid(1)})
	require.NoError(t, err)
	assert.Equal(t, 2, n)
	assert.Equal(t, []string{"h:2:k"}, keys(Filter{Kinds: []Kind{KindKV, KindComposite, KindTimeout}}))

	for _, step := range []struct {
		name  string
		del   func() (bool, error)
		found bool
	}{
		{"risk", func() (bool, error) { return db.Risk().Delete("a:b", "alice") }, true},
		{"risk again", func() (bool, error) { return db.Risk().Delete("a:b", "alice") }, false},
		{"source", func() (bool, error) { return db.Sources().Delete("file:/x.log") }, true},
		{"source again", func() (bool, error) { return db.Sources().Delete("file:/x.log") }, false},
	} {
		found, err := step.del()
		require.NoError(t, err, step.name)
		assert.Equal(t, step.found, found, step.name)
	}
	assert.Empty(t, keys(Filter{Kinds: []Kind{KindRisk, KindSource}}))
}

func TestOpenMustExist(t *testing.T) {
	t.Parallel()
	missing := filepath.Join(t.TempDir(), "typo")
	_, err := Open(Options{Dir: missing, MustExist: true})
	require.ErrorIs(t, err, ErrNotExist)
	_, statErr := os.Stat(missing)
	require.ErrorIs(t, statErr, os.ErrNotExist, "must not create the directory")

	dir := t.TempDir()
	db, err := Open(Options{Dir: dir})
	require.NoError(t, err)
	_, err = Open(Options{Dir: dir, MustExist: true})
	require.ErrorIs(t, err, ErrInUse)
	require.NoError(t, db.Close())

	db, err = Open(Options{Dir: dir, MustExist: true})
	require.NoError(t, err)
	require.NoError(t, db.Close())
}

func TestLargeValueMetric(t *testing.T) {
	t.Parallel()
	large := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "large_total", Help: "test"}, []string{"rule_id"})
	db, err := Open(Options{Dir: t.TempDir(), LargeValues: large})
	require.NoError(t, err)
	defer db.Close() //nolint:errcheck

	// Sizes are of the JSON-encoded string, quotes included.
	writes := []struct {
		rid  ruleset.RuleID
		size int
	}{
		{rid: 1, size: LargeValueSize + 1},
		{rid: 2, size: LargeValueSize},
		{rid: 3, size: 10},
	}
	for _, w := range writes {
		require.NoError(t, db.KV(w.rid).Set("k", strings.Repeat("x", w.size-2), time.Hour))
	}
	require.NoError(t, db.Flush())
	require.NoError(t, db.KV(1).Set("k", strings.Repeat("y", LargeValueSize), time.Hour))
	require.NoError(t, db.Flush())

	for rid, want := range map[string]float64{"1": 2, "2": 0, "3": 0} {
		var m dto.Metric
		require.NoError(t, large.WithLabelValues(rid).Write(&m))
		assert.InDelta(t, want, m.GetCounter().GetValue(), 0, "rule %s", rid)
	}
}

func TestOpenAfterEmptyMemtable(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	windows := runtime.GOOS == "windows"
	if windows {
		var err error
		dir, err = os.MkdirTemp("", "inobi-empty-memtable")
		require.NoError(t, err)
		t.Cleanup(func() { _ = os.RemoveAll(dir) })
	}
	db, err := Open(Options{Dir: dir})
	require.NoError(t, err)
	require.NoError(t, db.KV(1).Set("k", "v", time.Hour))
	require.NoError(t, db.Close())
	empty := filepath.Join(dir, "00099.mem")
	require.NoError(t, os.WriteFile(empty, nil, 0o600))

	db, err = Open(Options{Dir: dir})
	if windows {
		require.ErrorIs(t, err, ErrRepaired)
		return
	}
	require.NoError(t, err)
	defer db.Close() //nolint:errcheck
	v, err := db.KV(1).Get("k")
	require.NoError(t, err)
	assert.Equal(t, "v", v)
}
