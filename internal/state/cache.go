package state

import (
	"bytes"
	"encoding/json"
	"errors"
	"hash/maphash"
	"strconv"
	"sync"
	"time"

	"github.com/dgraph-io/badger/v4"
)

const (
	cacheStripes       = 256
	cacheMaxEntries    = 1 << 20 // Across all stripes.
	cacheSweepInterval = time.Minute
	cacheEvictSample   = 8
)

// cache keeps the values of one namespace in memory and writes changes to
// Badger in the background (see DB.Flush). Until a change is flushed the cache
// is the only up-to-date copy, so every key of a cached namespace must be
// modified exclusively through cachedModify.
//
// Keys are spread over stripes. A stripe is locked for a whole
// read-modify-write, which serializes updates of one key, but the lock is only
// held across Badger I/O when a key is read for the first time.
//
// Values are modified in place. They are cloned only while a flush is encoding
// them outside the stripe lock (see cacheEntry.shared).
type cache[T any] struct {
	stripes     [cacheStripes]cacheStripe[T]
	seed        maphash.Seed
	codec       codec[T]
	stripeLimit int
	lastSnap    int // size of the last snapshot
}

type codec[T any] struct {
	clone  func(T) T
	encode func(T) ([]byte, error)
	decode func([]byte) (T, bool)
}

func jsonCodec[T any](clone func(T) T) codec[T] {
	return codec[T]{
		clone:  clone,
		encode: func(v T) ([]byte, error) { return json.Marshal(v) },
		decode: func(b []byte) (T, bool) {
			var v T
			if err := json.Unmarshal(b, &v); err != nil {
				var zero T
				return zero, false
			}
			return v, true
		},
	}
}

var rawCodec = codec[[]byte]{
	clone:  func(b []byte) []byte { return b },
	encode: func(b []byte) ([]byte, error) { return b, nil },
	decode: func(b []byte) ([]byte, bool) { return b, true },
}

type cacheStripe[T any] struct {
	mu        sync.Mutex
	entries   map[string]cacheEntry[T]
	listed    []string
	ver       uint64
	lastSweep time.Time
}

type cacheEntry[T any] struct {
	v         T
	expiresAt uint64
	ver       uint64
	dirty     bool
	deleted   bool
	shared    bool
	listed    bool
}

func newCache[T any](c codec[T]) *cache[T] {
	ch := &cache[T]{seed: maphash.MakeSeed(), codec: c, stripeLimit: cacheMaxEntries / cacheStripes}
	for i := range ch.stripes {
		ch.stripes[i].entries = make(map[string]cacheEntry[T])
	}
	return ch
}

func (c *cache[T]) stripeIndex(k string) int {
	return int(maphash.String(c.seed, k) % cacheStripes)
}

func (c *cache[T]) get(k string) (cacheEntry[T], bool) {
	s := &c.stripes[c.stripeIndex(k)]
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.entries[k]
	return e, ok
}

func (c *cache[T]) reset() {
	for i := range c.stripes {
		s := &c.stripes[i]
		s.mu.Lock()
		clear(s.entries)
		s.listed = s.listed[:0]
		s.mu.Unlock()
	}
}

func (e cacheEntry[T]) expired(now time.Time) bool {
	return e.expiresAt != 0 && e.expiresAt <= uint64(now.Unix()) //nolint:gosec // Unix time is positive
}

func (s *cacheStripe[T]) hasRoom(limit int) bool {
	return len(s.entries) < limit
}

func (s *cacheStripe[T]) set(k string, e cacheEntry[T]) {
	s.ver++
	e.ver = s.ver
	if prev, ok := s.entries[k]; ok && prev.listed {
		e.listed = true
	} else if e.dirty {
		s.list(k, &e)
	}
	s.entries[k] = e
}

func (s *cacheStripe[T]) list(k string, e *cacheEntry[T]) {
	s.listed = append(s.listed, k)
	e.listed = true
}

// sweep drops expired entries that are already stored.
func (s *cacheStripe[T]) sweep(now time.Time) {
	if now.Sub(s.lastSweep) < cacheSweepInterval {
		return
	}
	s.lastSweep = now
	for k, e := range s.entries {
		if !e.dirty && e.expired(now) {
			delete(s.entries, k)
		}
	}
}

func (s *cacheStripe[T]) evictClean() bool {
	n := 0
	for k, e := range s.entries {
		if !e.dirty {
			delete(s.entries, k)
			return true
		}
		if n++; n == cacheEvictSample {
			break
		}
	}
	return false
}

// expiryAfter returns 0, meaning no expiry, for a ttl of 0 or less.
func expiryAfter(now time.Time, ttl time.Duration) uint64 {
	if ttl <= 0 {
		return 0
	}
	return uint64(now.Add(ttl).Unix()) //nolint:gosec // Unix time is positive
}

func newEntry(key, data []byte, ttl time.Duration) *badger.Entry {
	e := badger.NewEntry(key, data)
	e.ExpiresAt = expiryAfter(time.Now(), ttl)
	return e
}

func cachedModify[T any](db *DB, c *cache[T], o *op, key []byte,
	fn func(v *T, found bool) (action, time.Duration)) error {
	k := string(key)
	s := &c.stripes[c.stripeIndex(k)]
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now()
	s.sweep(now)

	var (
		v     T
		found bool
	)
	e, cached := s.entries[k]
	switch {
	case cached && (e.deleted || e.expired(now)):
		// The cache knows the key is gone; Badger may still hold an older value.
	case cached:
		v, found = e.v, true
		if e.shared {
			v = c.codec.clone(v)
		}
	case !s.hasRoom(c.stripeLimit) && !s.evictClean():
		// Every entry is waiting to be flushed.
		return directModify(db, c.codec, o, key, fn)
	default:
		var (
			expiresAt uint64
			err       error
		)
		if v, found, expiresAt, err = load(db, c.codec, key); err != nil {
			return db.record(o, key, err)
		}
		if found {
			s.set(k, cacheEntry[T]{v: v, expiresAt: expiresAt})
			cached = true
		}
	}

	act, ttl := fn(&v, found)
	switch act {
	case write:
		s.set(k, cacheEntry[T]{v: v, expiresAt: expiryAfter(now, ttl), dirty: true})
	case remove:
		if found || cached {
			s.set(k, cacheEntry[T]{deleted: true, dirty: true})
		}
	default:
	}
	return db.record(o, key, nil)
}

func directModify[T any](db *DB, cd codec[T], o *op, key []byte,
	fn func(v *T, found bool) (action, time.Duration)) error {
	return db.update(o, [][]byte{key}, func(txn *badger.Txn) error {
		var (
			v     T
			found bool
		)
		item, err := txn.Get(key)
		switch {
		case errors.Is(err, badger.ErrKeyNotFound):
		case err != nil:
			return err
		default:
			if err := item.Value(func(b []byte) error {
				v, found = cd.decode(b)
				if found {
					v = cd.clone(v)
				}
				return nil
			}); err != nil {
				return err
			}
		}
		act, ttl := fn(&v, found)
		switch act {
		case write:
			data, err := cd.encode(v)
			if err != nil {
				return err
			}
			return txn.SetEntry(newEntry(key, data, ttl))
		case remove:
			return txn.Delete(key)
		default:
			return nil
		}
	})
}

func load[T any](db *DB, cd codec[T], key []byte) (v T, found bool, expiresAt uint64, err error) {
	err = db.read(func(txn *badger.Txn) error {
		item, err := txn.Get(key)
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		expiresAt = item.ExpiresAt()
		b, err := item.ValueCopy(nil)
		if err != nil {
			return err
		}
		v, found = cd.decode(b)
		return nil
	})
	return v, found, expiresAt, err
}

type flushItem struct {
	key       []byte
	data      []byte
	expiresAt uint64
	deleted   bool
	stripe    int
	ver       uint64
	encodeErr error
}

type flushable interface {
	cut() (n int, encode func() []flushItem)
	settle(items []flushItem, stored bool)
	reset()
}

type cacheSnap[T any] struct {
	key       string
	v         T
	expiresAt uint64
	ver       uint64
	stripe    int32
	deleted   bool
}

func (c *cache[T]) cut() (int, func() []flushItem) {
	snaps := c.snapshot()
	return len(snaps), func() []flushItem {
		items := make([]flushItem, len(snaps))
		for i := range snaps {
			sn := &snaps[i]
			items[i] = flushItem{key: []byte(sn.key), expiresAt: sn.expiresAt, deleted: sn.deleted,
				stripe: int(sn.stripe), ver: sn.ver}
			if !sn.deleted {
				items[i].data, items[i].encodeErr = c.codec.encode(sn.v)
			}
		}
		c.release(snaps)
		return items
	}
}

func (c *cache[T]) snapshot() []cacheSnap[T] {
	snaps := make([]cacheSnap[T], 0, c.lastSnap+c.lastSnap/4)
	for i := range c.stripes {
		s := &c.stripes[i]
		s.mu.Lock()
		for _, k := range s.listed {
			e, ok := s.entries[k]
			if !ok || !e.listed {
				continue
			}
			e.listed = false
			snaps = append(snaps, cacheSnap[T]{key: k, v: e.v, expiresAt: e.expiresAt, ver: e.ver,
				stripe: int32(i), deleted: e.deleted}) //nolint:gosec // i < cacheStripes
			if !e.deleted {
				e.shared = true
			}
			s.entries[k] = e
		}
		clear(s.listed)
		s.listed = s.listed[:0]
		s.mu.Unlock()
	}
	c.lastSnap = len(snaps)
	return snaps
}

func (c *cache[T]) release(snaps []cacheSnap[T]) {
	for i := 0; i < len(snaps); {
		s := &c.stripes[snaps[i].stripe]
		s.mu.Lock()
		for ; i < len(snaps) && &c.stripes[snaps[i].stripe] == s; i++ {
			k := snaps[i].key
			if e, ok := s.entries[k]; ok && e.ver == snaps[i].ver {
				e.shared = false
				s.entries[k] = e
			}
		}
		s.mu.Unlock()
	}
}

func (c *cache[T]) settle(items []flushItem, stored bool) {
	for _, it := range items {
		s := &c.stripes[it.stripe]
		s.mu.Lock()
		k := string(it.key)
		if !stored && it.encodeErr == nil {
			if e, ok := s.entries[k]; ok && e.ver == it.ver && !e.listed {
				s.list(k, &e)
				s.entries[k] = e
			}
			s.mu.Unlock()
			continue
		}
		if e, ok := s.entries[k]; ok && e.ver == it.ver {
			if e.deleted {
				delete(s.entries, k)
			} else {
				e.dirty = false
				s.entries[k] = e
			}
		}
		s.mu.Unlock()
	}
}

// Flush writes all pending changes as a checkpoint, and commits it unless
// commits are manual.
func (db *DB) Flush() error {
	ts, err := db.Checkpoint()
	if err != nil || db.manualCommit {
		return err
	}
	return db.Commit(ts)
}

func (db *DB) runFlusher(interval time.Duration) {
	defer close(db.flusherDone)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			_ = db.Flush()
		case <-db.stopFlusher:
			return
		}
	}
}

func (db *DB) countLargeValue(key []byte, size int) {
	if db.largeValues == nil || size <= LargeValueSize || bytes.HasPrefix(key, []byte(NSWindow+string(keySep))) {
		return
	}
	if _, rid, _, ok := parseRuleKey(string(key)); ok {
		db.largeValues.WithLabelValues(strconv.Itoa(int(rid))).Inc()
	}
}
