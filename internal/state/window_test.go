package state

import (
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/3vsms/inobi/internal/ruleset"
)

func windowChanges(changes ...Change) Changes {
	return Changes{Count: len(changes), Encode: func() ([]Change, error) { return changes, nil }}
}

func chunkNames(t *testing.T, db *DB, rid int) (string, []string) {
	t.Helper()
	meta, chunks, err := db.Windows().Load(ruleset.RuleID(rid))
	require.NoError(t, err)
	names := make([]string, 0, len(chunks))
	for _, c := range chunks {
		names = append(names, fmt.Sprintf("%d.%d/%s", c.Pane, c.Chunk, c.Data))
	}
	slices.Sort(names)
	return string(meta), names
}

func TestWindowChangesFollowCheckpoints(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	db := openManual(t, dir, 0)
	ts, write := db.Cut(windowChanges(
		Change{Key: WindowMetaKey(5), Value: []byte("m1")},
		Change{Key: WindowChunkKey(5, -3, 0), Value: []byte("x")},
		Change{Key: WindowChunkKey(5, 7, 0), Value: []byte("y")},
		Change{Key: WindowChunkKey(6, 1, 2), Value: []byte("z")},
		Change{Key: WindowChunkKey(50, 1, 0), Value: []byte("v")},
	))
	require.NoError(t, write())
	require.NoError(t, db.Commit(ts))

	ts, write = db.Cut(windowChanges(
		Change{Key: WindowMetaKey(5), Value: []byte("m2")},
		Change{Key: WindowChunkKey(5, -3, 0), Delete: true},
	))
	require.NoError(t, write())
	meta, names := chunkNames(t, db, 5)
	assert.Equal(t, "m2", meta)
	assert.Equal(t, []string{"7.0/y"}, names)
	_ = ts
	require.NoError(t, db.Close())

	db = openManual(t, dir, 0)
	defer db.Close() //nolint:errcheck
	meta, names = chunkNames(t, db, 5)
	assert.Equal(t, "m1", meta)
	assert.Equal(t, []string{"-3.0/x", "7.0/y"}, names)
	rules, err := db.Windows().Rules()
	require.NoError(t, err)
	assert.ElementsMatch(t, []ruleset.RuleID{5, 6, 50}, rules)

	require.NoError(t, db.Windows().Delete(5))
	meta, names = chunkNames(t, db, 5)
	assert.Empty(t, meta)
	assert.Empty(t, names)
	_, names = chunkNames(t, db, 6)
	assert.Equal(t, []string{"1.2/z"}, names)
}

func TestWindowChangesEncodeFailure(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	db := openManual(t, dir, 0)
	require.NoError(t, db.KV(1).Set("k", 1.0, 0))
	ts, write := db.Cut(Changes{Count: 1, Encode: func() ([]Change, error) { return nil, errors.New("boom") }})
	require.Error(t, write())
	require.Error(t, db.Commit(ts))
	commitCheckpoint(t, db)
	require.NoError(t, db.Close())
	db = openManual(t, dir, 0)
	defer db.Close() //nolint:errcheck
	assert.InDelta(t, 1.0, kvGet(t, db, "k"), 0)
}
