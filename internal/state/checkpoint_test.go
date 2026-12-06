package state

import (
	"cmp"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"os/exec"
	"strconv"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func openManual(t *testing.T, dir string, stripeLimit int) *DB {
	t.Helper()
	db, err := Open(Options{Dir: dir, ManualCommit: true, stripeLimit: stripeLimit})
	require.NoError(t, err)
	return db
}

func kvGet(t *testing.T, db *DB, k string) any {
	t.Helper()
	v, err := db.KV(1).Get(k)
	require.NoError(t, err)
	return v
}

func setScore(t *testing.T, db *DB, entity string, score float64) {
	t.Helper()
	require.NoError(t, db.Risk().UpdateContributions("user", entity, func(e *[]RiskContribution) time.Duration {
		*e = []RiskContribution{{RuleID: 1, Score: score}}
		return 0
	}))
}

func score(t *testing.T, db *DB, entity string) any {
	t.Helper()
	c, err := db.Risk().Contributions("user", entity)
	require.NoError(t, err)
	if len(c) == 0 {
		return nil
	}
	return c[0].Score
}

func indexEntries(t *testing.T, db *DB) int {
	t.Helper()
	n := 0
	require.NoError(t, db.read(func(txn *badger.Txn) error {
		return iterateIndex(txn, 0, math.MaxUint64, func(uint64, []byte, [][]byte) { n++ })
	}))
	return n
}

func commitCheckpoint(t *testing.T, db *DB) uint64 {
	t.Helper()
	ts, err := db.Checkpoint()
	require.NoError(t, err)
	require.NoError(t, db.Commit(ts))
	return ts
}

func kvValues(t *testing.T, db *DB, keys ...string) map[string]any {
	t.Helper()
	values := make(map[string]any, len(keys))
	for _, k := range keys {
		values[k] = kvGet(t, db, k)
	}
	return values
}

func sourcePosition(t *testing.T, db *DB) int {
	t.Helper()
	var pos int
	_, err := db.Sources().Load("file:/x", &pos)
	require.NoError(t, err)
	return pos
}

var cacheModes = []struct {
	name        string
	stripeLimit int
}{
	{"cached", 0},
	{"direct", 1},
}

func reopenAfterUncommittedChanges(t *testing.T, stripeLimit int) (*DB, string) {
	t.Helper()
	dir := t.TempDir()
	db := openManual(t, dir, stripeLimit)
	kv := db.KV(1)
	for _, k := range []string{"kept", "changed", "deleted"} {
		require.NoError(t, kv.Set(k, 1.0, 0))
	}
	setScore(t, db, "alice", 1)
	require.NoError(t, db.Sources().Save("file:/x", 1))
	commitCheckpoint(t, db)

	require.NoError(t, kv.Set("changed", 2.0, 0))
	require.NoError(t, kv.Delete("deleted"))
	require.NoError(t, kv.Set("created", 2.0, 0))
	setScore(t, db, "alice", 2)
	setScore(t, db, "bob", 2)
	_, err := db.Checkpoint()
	require.NoError(t, err)

	require.NoError(t, kv.Set("changed", 3.0, 0))
	require.NoError(t, kv.Set("deleted", 3.0, 0))
	setScore(t, db, "alice", 3)
	require.NoError(t, db.Sources().Save("file:/x", 3))
	require.InDelta(t, 3.0, kvGet(t, db, "changed"), 0, "live state sees uncommitted changes")
	require.NoError(t, db.Close())

	return openManual(t, dir, stripeLimit), dir
}

func TestRestoreUndoesUncommittedCheckpoints(t *testing.T) {
	t.Parallel()
	for _, mode := range cacheModes {
		t.Run(mode.name, func(t *testing.T) {
			t.Parallel()
			db, _ := reopenAfterUncommittedChanges(t, mode.stripeLimit)
			defer db.Close() //nolint:errcheck
			assert.Equal(t, map[string]any{"kept": 1.0, "changed": 1.0, "deleted": 1.0, "created": nil},
				kvValues(t, db, "kept", "changed", "deleted", "created"))
			assert.InDelta(t, 1.0, score(t, db, "alice"), 0)
			assert.Nil(t, score(t, db, "bob"))
			assert.Equal(t, 1, sourcePosition(t, db))
			assert.Zero(t, indexEntries(t, db), "restore drops the index")
		})
	}
}

func TestCommitAfterRestore(t *testing.T) {
	t.Parallel()
	for _, mode := range cacheModes {
		t.Run(mode.name, func(t *testing.T) {
			t.Parallel()
			db, dir := reopenAfterUncommittedChanges(t, mode.stripeLimit)
			require.NoError(t, db.KV(1).Set("created", 4.0, 0))
			commitCheckpoint(t, db)
			assert.Zero(t, indexEntries(t, db), "commit drops the index")
			require.NoError(t, db.KV(1).Delete("kept"))
			require.NoError(t, db.Close())

			db = openManual(t, dir, mode.stripeLimit)
			defer db.Close() //nolint:errcheck
			assert.Equal(t, map[string]any{"kept": 1.0, "created": 4.0}, kvValues(t, db, "kept", "created"))
		})
	}
}

func TestFlushCommits(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	db, err := Open(Options{Dir: dir, FlushInterval: time.Hour})
	require.NoError(t, err)
	require.NoError(t, db.KV(1).Set("k", "v", 0))
	setScore(t, db, "alice", 1)
	require.NoError(t, db.Flush())
	assert.Equal(t, db.ckpt.written, db.Committed())
	assert.Zero(t, indexEntries(t, db))
	require.NoError(t, db.Close())

	db, err = Open(Options{Dir: dir})
	require.NoError(t, err)
	defer db.Close() //nolint:errcheck
	assert.Equal(t, "v", kvGet(t, db, "k"))
	assert.InDelta(t, 1.0, score(t, db, "alice"), 0)
}

func TestManualCommitSyncsBeforeReturning(t *testing.T) {
	t.Parallel()
	db := openManual(t, t.TempDir(), 0)
	defer db.Close() //nolint:errcheck
	var synced []uint64
	db.syncLogs = func() error {
		durable, found, err := db.readCommitted()
		require.NoError(t, err)
		require.True(t, found)
		synced = append(synced, durable)
		assert.Less(t, db.Committed(), durable, "Commit must not report the checkpoint committed before syncing")
		return nil
	}
	require.NoError(t, db.KV(1).Set("k", "v", 0))
	ts := commitCheckpoint(t, db)
	assert.Equal(t, []uint64{ts}, synced, "one sync, covering the committed marker")

	require.NoError(t, db.Commit(ts))
	assert.Len(t, synced, 1, "committing the same checkpoint again does not sync")
}

func TestManualCommitFailsWhenSyncFails(t *testing.T) {
	t.Parallel()
	db := openManual(t, t.TempDir(), 0)
	defer db.Close() //nolint:errcheck
	before := db.Committed()
	syncErr := errors.New("disk on fire")
	db.syncLogs = func() error { return syncErr }
	require.NoError(t, db.KV(1).Set("k", "v", 0))
	ts, err := db.Checkpoint()
	require.NoError(t, err)
	require.ErrorIs(t, db.Commit(ts), syncErr)
	assert.Equal(t, before, db.Committed(), "an unsynced checkpoint is not committed")

	db.syncLogs = func() error { return nil }
	require.NoError(t, db.Commit(ts), "the next attempt can commit it")
	assert.Equal(t, ts, db.Committed())
}

func TestAutomaticCommitDoesNotSync(t *testing.T) {
	t.Parallel()
	db, err := Open(Options{Dir: t.TempDir(), FlushInterval: time.Hour})
	require.NoError(t, err)
	defer db.Close() //nolint:errcheck
	db.syncLogs = func() error {
		t.Error("at-most-once flushes should not sync")
		return nil
	}
	require.NoError(t, db.KV(1).Set("k", "v", 0))
	require.NoError(t, db.Flush())
}

func TestCheckpointWithoutChanges(t *testing.T) {
	t.Parallel()
	db := openManual(t, t.TempDir(), 0)
	defer db.Close() //nolint:errcheck
	c1, err := db.Checkpoint()
	require.NoError(t, err)
	c2, err := db.Checkpoint()
	require.NoError(t, err)
	assert.Equal(t, c1, c2, "nothing changed")
	_, err = db.KV(1).Get("k") // reads change nothing
	require.NoError(t, err)
	c3, err := db.Checkpoint()
	require.NoError(t, err)
	assert.Equal(t, c1, c3)
	setScore(t, db, "alice", 1)
	c4, err := db.Checkpoint()
	require.NoError(t, err)
	assert.Greater(t, c4, c1, "a direct write is a change")
	assert.Error(t, db.Commit(c4+1), "not written yet")
}

func TestSameVersionRewriteSurvivesCompaction(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	db := openManual(t, dir, 0)
	key := []byte("h:1:k")
	require.NoError(t, db.updateAt([][]byte{key}, func(txn *badger.Txn) error {
		return txn.Set(key, []byte(`"direct"`))
	}))
	require.NoError(t, db.bdb.Flatten(1))
	require.NoError(t, db.KV(1).Set("k", "cached", 0))
	commitCheckpoint(t, db)
	require.NoError(t, db.Close())

	db = openManual(t, dir, 0)
	require.NoError(t, db.bdb.Flatten(1))
	require.NoError(t, db.Close())
	db = openManual(t, dir, 0)
	defer db.Close() //nolint:errcheck
	assert.Equal(t, "cached", kvGet(t, db, "k"))
}

const (
	modelKeys     = 5000
	modelChanges  = 300
	modelEntities = 500
	modelScores   = 30
)

type modelChange struct {
	kv     bool
	key    string
	value  float64
	delete bool
}

func modelCheckpoint(n int) []modelChange {
	r := rand.New(rand.NewPCG(uint64(n), 7)) //nolint:gosec
	changes := make([]modelChange, 0, modelChanges+modelScores)
	for range modelChanges {
		changes = append(changes, modelChange{kv: true, key: "k" + strconv.Itoa(r.IntN(modelKeys)),
			value: float64(n), delete: r.IntN(10) == 0})
	}
	for range modelScores {
		changes = append(changes, modelChange{key: "e" + strconv.Itoa(r.IntN(modelEntities)), value: float64(n)})
	}
	return changes
}

func modelState(upTo int) map[string]float64 {
	m := make(map[string]float64)
	for n := 1; n <= upTo; n++ {
		for _, c := range modelCheckpoint(n) {
			if c.delete {
				delete(m, c.key)
			} else {
				m[c.key] = c.value
			}
		}
	}
	return m
}

func crashOptions(dir string) Options {
	return Options{Dir: dir, ManualCommit: true, stripeLimit: 16, // 4,096 of 5,000 keys
		badgerOpts: func(o badger.Options) badger.Options {
			return o.WithMemTableSize(1 << 20).WithBaseTableSize(256 << 10).WithNumLevelZeroTables(2).
				WithNumLevelZeroTablesStall(4).WithValueThreshold(1 << 10)
		}}
}

func TestCrashChild(t *testing.T) {
	dir := os.Getenv("STATE_CRASH_DIR")
	if dir == "" {
		t.Skip("run by TestCrashRestoresCommittedCheckpoint")
	}
	db, err := Open(crashOptions(dir))
	require.NoError(t, err)
	n := 0
	if v, err := db.KV(1).Get("n"); err == nil && v != nil {
		n = int(v.(float64)) //nolint:forcetypeassert
	}
	pad := fmt.Sprintf("%0200d", 0)
	var written []uint64
	for {
		n++
		for _, c := range modelCheckpoint(n) {
			switch {
			case !c.kv:
				setScore(t, db, c.key, c.value)
			case c.delete:
				require.NoError(t, db.KV(1).Delete(c.key))
			default:
				require.NoError(t, db.KV(1).Set(c.key, []any{c.value, pad}, 0))
			}
		}
		require.NoError(t, db.KV(1).Set("n", n, 0))
		ts, err := db.Checkpoint()
		require.NoError(t, err)
		if written = append(written, ts); len(written) > 2 {
			require.NoError(t, db.Commit(written[0]))
			written = written[1:]
		}
	}
}

func TestCrashRestoresCommittedCheckpoint(t *testing.T) {
	kills, err := strconv.Atoi(os.Getenv("STATE_CRASH_KILLS"))
	if err != nil {
		t.Skip("set STATE_CRASH_KILLS to run")
	}
	dir := cmp.Or(os.Getenv("STATE_KEEP_DIR"), t.TempDir())
	last := 0
	for i := range kills {
		cmd := exec.Command(os.Args[0], "-test.run", "^TestCrashChild$") //nolint:gosec // the test binary
		cmd.Env = append(os.Environ(), "STATE_CRASH_DIR="+dir)
		require.NoError(t, cmd.Start())
		time.Sleep(time.Duration(300+rand.IntN(1500)) * time.Millisecond) //nolint:gosec
		require.NoError(t, cmd.Process.Kill())
		_ = cmd.Wait()

		start := time.Now()
		db, err := Open(crashOptions(dir))
		require.NoError(t, err)
		restore := time.Since(start)
		n := 0
		if v := kvGet(t, db, "n"); v != nil {
			n = int(v.(float64)) //nolint:forcetypeassert
		}
		require.GreaterOrEqual(t, n, last, "the committed checkpoint never goes back")
		want := modelState(n)
		kv := func(key string) any {
			if v := kvGet(t, db, key); v != nil {
				return v.([]any)[0] //nolint:forcetypeassert
			}
			return nil
		}
		risk := func(key string) any { return score(t, db, key) }
		for _, space := range []struct {
			prefix string
			n      int
			get    func(string) any
		}{{"k", modelKeys, kv}, {"e", modelEntities, risk}} {
			for j := range space.n {
				key := space.prefix + strconv.Itoa(j)
				if w, ok := want[key]; ok {
					require.InDelta(t, w, space.get(key), 0, "kill %d, checkpoint %d, key %s", i, n, key)
				} else {
					require.Nil(t, space.get(key), "kill %d, checkpoint %d, key %s", i, n, key)
				}
			}
		}
		require.NoError(t, db.Close())
		t.Logf("kill %2d: at checkpoint %4d (+%d), opened in %v", i, n, n-last, restore.Round(time.Millisecond))
		last = n
	}
}

func TestCutThenChangeThenWrite(t *testing.T) {
	t.Parallel()
	for _, mode := range cacheModes {
		t.Run(mode.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			db := openManual(t, dir, mode.stripeLimit)
			kv := db.KV(1)
			require.NoError(t, kv.Set("a", 1.0, 0))
			require.NoError(t, kv.Set("b", 1.0, 0))
			setScore(t, db, "alice", 1)
			ts, write := db.Cut()
			require.Error(t, db.Commit(ts), "not written yet")
			done := make(chan error)
			go func() { done <- write() }()

			require.NoError(t, kv.Set("a", 2.0, 0))
			require.NoError(t, kv.Delete("b"))
			setScore(t, db, "alice", 2)
			require.NoError(t, <-done)
			require.NoError(t, db.Commit(ts))
			assert.InDelta(t, 2.0, kvGet(t, db, "a"), 0)
			require.NoError(t, db.Close())

			db = openManual(t, dir, mode.stripeLimit)
			defer db.Close() //nolint:errcheck
			assert.Equal(t, map[string]any{"a": 1.0, "b": 1.0}, kvValues(t, db, "a", "b"))
			assert.InDelta(t, 1.0, score(t, db, "alice"), 0)
		})
	}
}

func TestChangedDuringWriteGoesToNextCheckpoint(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	db := openManual(t, dir, 0)
	kv := db.KV(1)
	require.NoError(t, kv.Set("a", 1.0, 0))
	require.NoError(t, kv.Set("b", 1.0, 0))
	ts, write := db.Cut()
	require.NoError(t, kv.Set("a", 2.0, 0))
	require.NoError(t, write())
	require.NoError(t, db.Commit(ts))

	_, encode := db.kvCache.cut()
	require.NoError(t, kv.Set("c", 3.0, 0))
	db.kvCache.settle(encode(), false)

	commitCheckpoint(t, db)
	_, err := db.Checkpoint()
	require.NoError(t, err)
	require.NoError(t, db.Close())

	db = openManual(t, dir, 0)
	defer db.Close() //nolint:errcheck
	assert.Equal(t, map[string]any{"a": 2.0, "b": 1.0, "c": 3.0}, kvValues(t, db, "a", "b", "c"))
}
