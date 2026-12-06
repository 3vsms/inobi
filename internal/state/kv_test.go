package state

import (
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newTestDB(t *testing.T) *DB {
	t.Helper()
	db, err := Open(Options{InMemory: true})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	return db
}

// rawSet writes a value at a full key, bypassing the stores.
func rawSet(t *testing.T, db *DB, key string, value []byte) {
	t.Helper()
	require.NoError(t, db.updateAt([][]byte{[]byte(key)}, func(txn *badger.Txn) error {
		return txn.Set([]byte(key), value)
	}))
}

func TestKVSetAndGet(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)

	tests := []struct {
		name  string
		key   string
		value any
	}{
		{"string", "mykey", "hello"},
		{"empty string", "empty", ""},
		{"number", "num", 1.5},
		{"bool", "bool", true},
		{"map", "map", map[string]any{"a": 1.0, "b": []any{"x"}}},
		{"nil", "nil", nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := db.KV(1).Set(tt.key, tt.value, time.Hour)
			require.NoError(t, err)

			got, err := db.KV(1).Get(tt.key)
			require.NoError(t, err)
			assert.Equal(t, tt.value, got)
		})
	}
}

func TestKVGetUndecodable(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	rawSet(t, db, "h:1:bad", []byte("not json"))

	got, err := db.KV(1).Get("bad")
	require.NoError(t, err)
	assert.Nil(t, got)

	old, err := db.KV(1).Swap("bad", "new", time.Hour)
	require.NoError(t, err)
	assert.Nil(t, old)
}

func TestKVSetUnencodable(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	require.Error(t, db.KV(1).Set("k", make(chan int), time.Hour))
	got, err := db.KV(1).Get("k")
	require.NoError(t, err)
	assert.Nil(t, got, "nothing is written when the value does not encode")
}

func TestKVGetMissingKey(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)

	got, err := db.KV(1).Get("nonexistent")
	require.NoError(t, err)
	assert.Nil(t, got)
}

func TestKVRuleIsolation(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)

	require.NoError(t, db.KV(1).Set("shared", "rule1", time.Hour))
	require.NoError(t, db.KV(12).Set("shared", "rule12", time.Hour))

	v1, err := db.KV(1).Get("shared")
	require.NoError(t, err)
	assert.Equal(t, "rule1", v1)

	v2, err := db.KV(12).Get("shared")
	require.NoError(t, err)
	assert.Equal(t, "rule12", v2)
}

func TestKVSwap(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)

	t.Run("returns nil on first set", func(t *testing.T) {
		old, err := db.KV(1).Swap("gs1", "first", time.Hour)
		require.NoError(t, err)
		assert.Nil(t, old)
	})

	t.Run("returns previous value on second set", func(t *testing.T) {
		_, err := db.KV(1).Swap("gs2", "first", time.Hour)
		require.NoError(t, err)

		old, err := db.KV(1).Swap("gs2", "second", time.Hour)
		require.NoError(t, err)
		assert.Equal(t, "first", old)

		cur, err := db.KV(1).Get("gs2")
		require.NoError(t, err)
		assert.Equal(t, "second", cur)
	})
}

func TestKVAdd(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)

	t.Run("add float64 to empty key", func(t *testing.T) {
		result, err := db.KV(1).Add("counter1", float64(10), time.Hour)
		require.NoError(t, err)
		assert.InDelta(t, 10.0, result, 0.01)
	})

	t.Run("accumulates float64", func(t *testing.T) {
		_, err := db.KV(1).Add("counter2", float64(10), time.Hour)
		require.NoError(t, err)

		result, err := db.KV(1).Add("counter2", float64(5.5), time.Hour)
		require.NoError(t, err)
		assert.InDelta(t, 15.5, result, 0.01)
	})

	t.Run("add int to empty key", func(t *testing.T) {
		result, err := db.KV(1).Add("counter3", int(7), time.Hour)
		require.NoError(t, err)
		assert.InDelta(t, 7.0, result, 0.01)
	})

	t.Run("accumulates int", func(t *testing.T) {
		_, err := db.KV(1).Add("counter4", int(10), time.Hour)
		require.NoError(t, err)

		result, err := db.KV(1).Add("counter4", int(3), time.Hour)
		require.NoError(t, err)
		assert.InDelta(t, 13.0, result, 0.01)
	})

	t.Run("mixed float64 and int", func(t *testing.T) {
		_, err := db.KV(1).Add("counter5", float64(10.5), time.Hour)
		require.NoError(t, err)

		result, err := db.KV(1).Add("counter5", int(4), time.Hour)
		require.NoError(t, err)
		assert.InDelta(t, 14.5, result, 0.01)
	})

	t.Run("bad type returns error", func(t *testing.T) {
		_, err := db.KV(1).Add("counter6", "string", time.Hour)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "bad type")
	})

	t.Run("corrupted value resets to zero", func(t *testing.T) {
		rawSet(t, db, "h:1:corrupt", []byte("not json"))
		result, err := db.KV(1).Add("corrupt", float64(5), time.Hour)
		require.NoError(t, err)
		assert.InDelta(t, 5.0, result, 0.01)
	})
}

func TestKVExists(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)

	t.Run("missing key", func(t *testing.T) {
		exists, err := db.KV(1).Exists("nope")
		require.NoError(t, err)
		assert.False(t, exists)
	})

	t.Run("existing key", func(t *testing.T) {
		require.NoError(t, db.KV(1).Set("present", "yes", time.Hour))
		exists, err := db.KV(1).Exists("present")
		require.NoError(t, err)
		assert.True(t, exists)
	})
}

func TestKVDelete(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)

	t.Run("delete existing key", func(t *testing.T) {
		require.NoError(t, db.KV(1).Set("del1", "val", time.Hour))
		require.NoError(t, db.KV(1).Delete("del1"))

		got, err := db.KV(1).Get("del1")
		require.NoError(t, err)
		assert.Nil(t, got)
	})

	t.Run("delete missing key does not error", func(t *testing.T) {
		err := db.KV(1).Delete("never_existed")
		require.NoError(t, err)
	})
}

func TestKVZeroTTLNeverExpires(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		write func(kv KV) error
		want  any
	}{
		{"set", func(kv KV) error { return kv.Set("k", "v", 0) }, "v"},
		{"swap", func(kv KV) error { _, err := kv.Swap("k", "v", 0); return err }, "v"},
		{"add", func(kv KV) error {
			if _, err := kv.Add("k", 2, 0); err != nil {
				return err
			}
			_, err := kv.Add("k", 3, 0)
			return err
		}, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			db := newTestDB(t)
			kv := db.KV(1)
			require.NoError(t, tt.write(kv))
			if tt.want != nil {
				got, err := kv.Get("k")
				require.NoError(t, err)
				assert.Equal(t, tt.want, got)
			} else {
				total, err := kv.Add("k", 0, 0)
				require.NoError(t, err)
				assert.InDelta(t, 5.0, total, 0)
			}
			require.NoError(t, db.Flush())
			require.NoError(t, db.read(func(txn *badger.Txn) error {
				item, err := txn.Get([]byte("h:1:k"))
				if err != nil {
					return err
				}
				assert.Zero(t, item.ExpiresAt())
				return nil
			}))
		})
	}
}
