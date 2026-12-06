package state

import (
	"encoding/json"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var intCodec = jsonCodec(func(i int) int { return i })

func stored[T any](t *testing.T, db *DB, key []byte) (T, bool) {
	t.Helper()
	v, found, _, err := load(db, jsonCodec(func(v T) T { return v }), key)
	require.NoError(t, err)
	return v, found
}

func putEntry[T any](c *cache[T], k string, e cacheEntry[T]) {
	s := &c.stripes[c.stripeIndex(k)]
	s.mu.Lock()
	defer s.mu.Unlock()
	s.set(k, e)
}

func writeComposite(t *testing.T, db *DB, seq int64) {
	t.Helper()
	err := db.Composites().Update(1, "g", time.Hour, func(items *[]CompositeItem) CompositeUpdate {
		*items = []CompositeItem{{Seq: seq}}
		return CompositeWrite
	})
	require.NoError(t, err)
}

func TestCachedModifyWritesBehind(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	key := ruleKey(NSComposite, 1, "g")

	writeComposite(t, db, 7)
	_, found := stored[[]CompositeItem](t, db, key)
	assert.False(t, found, "nothing is written before a flush")
	e, ok := db.compositeCache.get(string(key))
	require.True(t, ok)
	assert.True(t, e.dirty)

	require.NoError(t, db.Flush())
	items, found := stored[[]CompositeItem](t, db, key)
	require.True(t, found)
	assert.Equal(t, int64(7), items[0].Seq)
	e, _ = db.compositeCache.get(string(key))
	assert.False(t, e.dirty)
}

func TestCachedModifyCloseFlushes(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	db, err := Open(Options{Dir: dir, FlushInterval: time.Hour})
	require.NoError(t, err)
	_, err = db.Timeouts().Check(1, "g", time.Hour)
	require.NoError(t, err)
	require.NoError(t, db.Close())

	db, err = Open(Options{Dir: dir})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })

	suppressed, err := db.Timeouts().Check(1, "g", time.Hour)
	require.NoError(t, err)
	assert.True(t, suppressed, "timeout from the previous run must still apply")
	_, ok := db.timeoutCache.get(string(ruleKey(NSTimeout, 1, "g")))
	assert.True(t, ok, "a value loaded and kept is cached")
}

func TestCachedModifyTombstone(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	key := ruleKey(NSComposite, 1, "g")
	writeComposite(t, db, 1)
	require.NoError(t, db.Flush())

	err := db.Composites().Update(1, "g", time.Hour, func(*[]CompositeItem) CompositeUpdate {
		return CompositeClear
	})
	require.NoError(t, err)

	_, found := stored[[]CompositeItem](t, db, key)
	assert.True(t, found, "Badger still holds the value until the flush")
	err = db.Composites().Update(1, "g", time.Hour, func(items *[]CompositeItem) CompositeUpdate {
		assert.Empty(t, *items, "the tombstone must hide the stored value")
		return CompositeKeep
	})
	require.NoError(t, err)

	require.NoError(t, db.Flush())
	_, found = stored[[]CompositeItem](t, db, key)
	assert.False(t, found)
	_, ok := db.compositeCache.get(string(key))
	assert.False(t, ok, "a flushed tombstone is dropped")
}

func TestCachedModifyKeepLeavesStoredValue(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	key := ruleKey(NSComposite, 1, "g")
	data, err := json.Marshal(ETCompositeState{Parts: [][]CompositeItem{{{Seq: 1}}}})
	require.NoError(t, err)
	rawSet(t, db, string(key), data)

	for range 2 { // Badger read, then cache hit.
		err = db.Composites().UpdateET(1, "g", time.Hour, func(st *ETCompositeState) CompositeUpdate {
			require.Len(t, st.Parts[0], 1)
			assert.Equal(t, int64(1), st.Parts[0][0].Seq)
			return CompositeKeep
		})
		require.NoError(t, err)
	}

	e, _ := db.etCompositeCache.get(string(key))
	assert.Equal(t, int64(1), e.v.Parts[0][0].Seq)
	assert.False(t, e.dirty, "a value only read is not written back")
}

func TestCachedModifySharedWithFlush(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	key := ruleKey(NSComposite, 1, "g")
	update := func(fn func(st *ETCompositeState)) {
		require.NoError(t, db.Composites().UpdateET(1, "g", time.Hour, func(st *ETCompositeState) CompositeUpdate {
			fn(st)
			return CompositeWrite
		}))
	}
	update(func(st *ETCompositeState) {
		st.Parts = [][]CompositeItem{make([]CompositeItem, 1, 4)}
		st.Parts[0][0].Seq = 1
	})

	snaps := db.etCompositeCache.snapshot()
	require.Len(t, snaps, 1)
	update(func(st *ETCompositeState) {
		st.Parts[0][0].Seq = 2
		st.Parts[0] = append(st.Parts[0], CompositeItem{Seq: 3})
	})
	assert.Equal(t, []CompositeItem{{Seq: 1}}, snaps[0].v.Parts[0], "snapshot changed by a later update")
	e, _ := db.etCompositeCache.get(string(key))
	assert.False(t, e.shared, "the clone made for the update is not shared")
	db.etCompositeCache.release(snaps)

	// Released while unchanged: no longer shared, so updates work in place.
	snaps = db.etCompositeCache.snapshot()
	e, _ = db.etCompositeCache.get(string(key))
	assert.True(t, e.shared)
	db.etCompositeCache.release(snaps)
	e, _ = db.etCompositeCache.get(string(key))
	assert.False(t, e.shared)
	before := &e.v.Parts[0][0]
	update(func(st *ETCompositeState) { st.Parts[0][0].Seq = 4 })
	e, _ = db.etCompositeCache.get(string(key))
	assert.Same(t, before, &e.v.Parts[0][0], "unshared value was cloned")
	assert.Equal(t, int64(4), e.v.Parts[0][0].Seq)
}

func TestCachedModifyConcurrentInPlace(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	const (
		workers = 8
		rounds  = 300
		keys    = 3
	)
	var wg sync.WaitGroup
	for w := range workers {
		wg.Go(func() {
			for i := range rounds {
				group := strconv.Itoa((w + i) % keys)
				require.NoError(t, db.Composites().UpdateET(1, group, time.Hour, func(st *ETCompositeState) CompositeUpdate {
					if len(st.Parts) == 0 {
						st.Parts = make([][]CompositeItem, 1)
					}
					p := st.Parts[0]
					for j := range p {
						p[j].Seq++
					}
					st.Parts[0] = append(p, CompositeItem{Seq: 1})
					return CompositeWrite
				}))
				if i%25 == 0 {
					assert.NoError(t, db.Flush())
				}
			}
		})
	}
	wg.Wait()
	require.NoError(t, db.Flush())

	for k := range keys {
		key := ruleKey(NSComposite, 1, strconv.Itoa(k))
		v, found := stored[ETCompositeState](t, db, key)
		require.True(t, found)
		n := len(v.Parts[0])
		assert.Equal(t, workers*rounds/keys, n)
		for j, it := range v.Parts[0] {
			assert.Equal(t, int64(n-j), it.Seq, "item %d of key %d", j, k)
		}
	}
}

func TestCachedModifyExpiredEntryHidesBadger(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	key := ruleKey(NSTimeout, 1, "g")
	data, err := json.Marshal(time.Now().Add(time.Hour))
	require.NoError(t, err)
	rawSet(t, db, string(key), data)
	putEntry(db.timeoutCache, string(key), cacheEntry[time.Time]{
		v:         time.Now().Add(time.Hour),
		expiresAt: uint64(time.Now().Add(-time.Second).Unix()), //nolint:gosec // test value
		dirty:     true,
	})

	suppressed, err := db.Timeouts().Check(1, "g", time.Hour)
	require.NoError(t, err)
	assert.False(t, suppressed, "an expired entry is gone, whatever Badger still holds")
}

func TestCachedModifyMatchesBadgerExpiry(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	key := ruleKey(NSTimeout, 1, "g")

	_, err := db.Timeouts().Check(1, "g", time.Hour)
	require.NoError(t, err)
	require.NoError(t, db.Flush())

	var badgerExp uint64
	require.NoError(t, db.read(func(txn *badger.Txn) error {
		item, err := txn.Get(key)
		if err != nil {
			return err
		}
		badgerExp = item.ExpiresAt()
		return nil
	}))
	e, _ := db.timeoutCache.get(string(key))
	assert.Equal(t, badgerExp, e.expiresAt)
}

func TestCacheSweepKeepsDirty(t *testing.T) {
	t.Parallel()
	c := newCache(intCodec)
	now := time.Now()
	past := uint64(now.Add(-time.Second).Unix()) //nolint:gosec // test value
	future := uint64(now.Add(time.Hour).Unix())  //nolint:gosec // test value
	putEntry(c, "old", cacheEntry[int]{v: 1, expiresAt: past})
	putEntry(c, "old-dirty", cacheEntry[int]{v: 2, expiresAt: past, dirty: true})
	putEntry(c, "live", cacheEntry[int]{v: 3, expiresAt: future})
	putEntry(c, "forever", cacheEntry[int]{v: 4})

	for i := range c.stripes {
		c.stripes[i].sweep(now)
	}
	_, ok := c.get("old")
	assert.False(t, ok)
	for _, k := range []string{"old-dirty", "live", "forever"} {
		_, ok = c.get(k)
		assert.True(t, ok, k)
	}
}

func TestSettle(t *testing.T) {
	t.Parallel()
	c := newCache(intCodec)
	putEntry(c, "a", cacheEntry[int]{v: 1, dirty: true})
	putEntry(c, "b", cacheEntry[int]{v: 2, dirty: true})

	t.Run("failed write keeps entries dirty", func(t *testing.T) {
		c.settle(c.pending(), false)
		e, _ := c.get("a")
		assert.True(t, e.dirty)
	})
	t.Run("entry changed during the flush stays dirty", func(t *testing.T) {
		items := c.pending()
		putEntry(c, "a", cacheEntry[int]{v: 10, dirty: true})
		c.settle(items, true)
		a, _ := c.get("a")
		assert.True(t, a.dirty)
		assert.Equal(t, 10, a.v)
		b, _ := c.get("b")
		assert.False(t, b.dirty)
	})
}

func TestCachedModifyFullStripeWritesDirectly(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	c := newCache(intCodec)
	key := []byte("x:full")
	s := &c.stripes[c.stripeIndex(string(key))]
	for i := range cacheMaxEntries / cacheStripes {
		s.entries["filler"+strconv.Itoa(i)] = cacheEntry[int]{dirty: true}
	}

	err := cachedModify(db, c, db.op.add, key, func(v *int, _ bool) (action, time.Duration) {
		*v = 5
		return write, time.Hour
	})
	require.NoError(t, err)

	v, found := stored[int](t, db, key)
	require.True(t, found, "written straight to Badger")
	assert.Equal(t, 5, v)
	_, ok := c.get(string(key))
	assert.False(t, ok)
}

func TestCachedModifyFullStripeEvictsStored(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	c := newCache(intCodec)
	key := []byte("x:evict")
	s := &c.stripes[c.stripeIndex(string(key))]
	limit := cacheMaxEntries / cacheStripes
	for i := range limit {
		s.entries["filler"+strconv.Itoa(i)] = cacheEntry[int]{}
	}

	err := cachedModify(db, c, db.op.add, key, func(v *int, _ bool) (action, time.Duration) {
		*v = 5
		return write, time.Hour
	})
	require.NoError(t, err)

	e, ok := c.get(string(key))
	require.True(t, ok, "cached after evicting the stored entry")
	assert.Equal(t, 5, e.v)
	assert.True(t, e.dirty)
	assert.Len(t, s.entries, limit, "one stored entry was evicted")
	_, found := stored[int](t, db, key)
	assert.False(t, found, "not written until the next flush")
}

func TestCachedModifyConcurrent(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	c := newCache(intCodec)
	db.caches = append(db.caches, c)
	const (
		workers = 8
		rounds  = 200
		keys    = 5
	)
	incr := func(k int) {
		key := []byte("x:" + strconv.Itoa(k))
		err := cachedModify(db, c, db.op.add, key, func(v *int, _ bool) (action, time.Duration) {
			*v++
			return write, time.Hour
		})
		require.NoError(t, err)
	}

	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for i := range rounds {
				incr(i % keys)
				if i%50 == 0 {
					assert.NoError(t, db.Flush())
				}
			}
		})
	}
	wg.Wait()
	require.NoError(t, db.Flush())

	for k := range keys {
		key := []byte("x:" + strconv.Itoa(k))
		v, found := stored[int](t, db, key)
		require.True(t, found)
		assert.Equal(t, workers*rounds/keys, v)
		e, _ := c.get(string(key))
		assert.Equal(t, v, e.v)
		assert.False(t, e.dirty)
	}
}

func (c *cache[T]) pending() []flushItem {
	_, encode := c.cut()
	return encode()
}
