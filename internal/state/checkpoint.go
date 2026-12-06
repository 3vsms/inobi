package state

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/maphash"
	"math"
	"slices"
	"sync"

	"github.com/dgraph-io/badger/v4"
)

// State is checkpointed on Badger's managed (versioned) mode.

var (
	ckptCommittedKey = []byte(NSMeta + ":ckpt:committed")
	// ckptIndexPrefix + checkpoint (8 bytes, big-endian) + kind + suffix:
	// - indexKey + key, empty value: key was written directly;
	// - indexBatch + sequence (4 bytes): the value lists the keys of a
	//   cached batch, each preceded by its length as a uvarint.
	ckptIndexPrefix = []byte(NSMeta + ":ckpt:index:")
)

const (
	indexKey       = 'k'
	indexBatch     = 'b'
	indexChunkSize = 64 << 10
	keyLockStripes = 256
)

// checkpoints tracks the checkpoint versions of a DB.
type checkpoints struct {
	mu        sync.RWMutex
	cur       uint64
	committed uint64
	last      uint64
	written   uint64

	indexMu sync.Mutex
	indexed map[string]struct{}
	changed bool

	keyLocks [keyLockStripes]sync.Mutex
	seed     maphash.Seed
}

func indexPrefixAt(ts uint64) []byte {
	return binary.BigEndian.AppendUint64(slices.Clip(ckptIndexPrefix), ts)
}

// RestoreStats describes what opening the state undid.
type RestoreStats struct {
	Committed uint64 // the checkpoint returned to
	Undone    int    // keys changed after it
}

func (db *DB) restore() (RestoreStats, error) {
	c := &db.ckpt
	committed, found, err := db.readCommitted()
	if err != nil {
		return RestoreStats{}, err
	}
	maxVersion := db.bdb.MaxVersion()
	if !found {
		committed = max(maxVersion, 1)
		if err := db.setCommitted(committed); err != nil {
			return RestoreStats{}, err
		}
	}
	stats := RestoreStats{Committed: committed}

	dirty := make(map[string]struct{})
	var stale [][]byte
	txn := db.bdb.NewTransactionAt(math.MaxUint64, false)
	err = iterateIndex(txn, 0, math.MaxUint64, func(ts uint64, indexKey []byte, keys [][]byte) {
		stale = append(stale, indexKey)
		if ts > committed {
			for _, k := range keys {
				dirty[string(k)] = struct{}{}
			}
		}
	})
	txn.Discard()
	if err != nil {
		return stats, err
	}

	undoTs := max(maxVersion, committed) + 1
	if len(dirty) > 0 {
		if err := db.undo(dirty, committed, undoTs); err != nil {
			return stats, err
		}
		stats.Undone = len(dirty)
		if err := db.setCommitted(undoTs); err != nil {
			return stats, err
		}
		committed = undoTs
		undoTs++
	}
	if err := db.deleteAt(stale, committed); err != nil {
		return stats, err
	}
	c.committed, c.last, c.written, c.cur = committed, committed, committed, undoTs
	c.indexed = make(map[string]struct{})
	db.bdb.SetDiscardTs(committed)
	return stats, nil
}

func (db *DB) undo(keys map[string]struct{}, committed, undoTs uint64) error {
	txn := db.bdb.NewTransactionAt(committed, false)
	defer txn.Discard()
	wb := db.bdb.NewWriteBatchAt(undoTs)
	defer wb.Cancel()
	for k := range keys {
		key := []byte(k)
		item, err := txn.Get(key)
		if errors.Is(err, badger.ErrKeyNotFound) {
			if err := wb.DeleteAt(key, undoTs); err != nil {
				return err
			}
			continue
		}
		if err != nil {
			return err
		}
		v, err := item.ValueCopy(nil)
		if err != nil {
			return err
		}
		e := badger.NewEntry(key, v)
		e.ExpiresAt = item.ExpiresAt()
		if err := wb.SetEntryAt(e, undoTs); err != nil {
			return err
		}
	}
	return wb.Flush()
}

func iterateIndex(txn *badger.Txn, from, to uint64, fn func(ts uint64, indexKey []byte, keys [][]byte)) error {
	opts := badger.DefaultIteratorOptions
	opts.Prefix = ckptIndexPrefix
	it := txn.NewIterator(opts)
	defer it.Close()
	for it.Seek(indexPrefixAt(from)); it.Valid(); it.Next() {
		item := it.Item()
		rest := item.Key()[len(ckptIndexPrefix):]
		if len(rest) < 9 {
			return fmt.Errorf("bad checkpoint index key %q", item.Key())
		}
		ts := binary.BigEndian.Uint64(rest)
		if ts > to {
			return nil
		}
		var keys [][]byte
		switch rest[8] {
		case indexKey:
			keys = [][]byte{slices.Clone(rest[9:])}
		case indexBatch:
			v, err := item.ValueCopy(nil)
			if err != nil {
				return err
			}
			if keys, err = decodeKeyList(v); err != nil {
				return fmt.Errorf("checkpoint index %q: %w", item.Key(), err)
			}
		default:
			return fmt.Errorf("bad checkpoint index key %q", item.Key())
		}
		fn(ts, item.KeyCopy(nil), keys)
	}
	return nil
}

func decodeKeyList(b []byte) ([][]byte, error) {
	var keys [][]byte
	for len(b) > 0 {
		n, w := binary.Uvarint(b)
		if w <= 0 || uint64(len(b)-w) < n { //nolint:gosec
			return nil, errors.New("truncated key list")
		}
		keys = append(keys, b[w:w+int(n)]) //nolint:gosec
		b = b[w+int(n):]                   //nolint:gosec
	}
	return keys, nil
}

func (db *DB) readCommitted() (uint64, bool, error) {
	txn := db.bdb.NewTransactionAt(math.MaxUint64, false)
	defer txn.Discard()
	item, err := txn.Get(ckptCommittedKey)
	if errors.Is(err, badger.ErrKeyNotFound) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	v, err := item.ValueCopy(nil)
	if err != nil {
		return 0, false, err
	}
	if len(v) != 8 {
		return 0, false, fmt.Errorf("bad committed checkpoint %x", v)
	}
	return binary.BigEndian.Uint64(v), true, nil
}

func (db *DB) setCommitted(ts uint64) error {
	txn := db.bdb.NewTransactionAt(math.MaxUint64, true)
	defer txn.Discard()
	if err := txn.Set(ckptCommittedKey, binary.BigEndian.AppendUint64(nil, ts)); err != nil {
		return err
	}
	return txn.CommitAt(ts, nil)
}

func (db *DB) deleteAt(keys [][]byte, ts uint64) error {
	if len(keys) == 0 {
		return nil
	}
	wb := db.bdb.NewWriteBatchAt(ts)
	defer wb.Cancel()
	for _, k := range keys {
		if err := wb.DeleteAt(k, ts); err != nil {
			return err
		}
	}
	return wb.Flush()
}

func (db *DB) Checkpoint() (uint64, error) {
	ts, write := db.Cut()
	return ts, write()
}

func (db *DB) Cut(extra ...Changes) (ts uint64, write func() error) {
	db.flushMu.Lock()
	ts, w := db.cut(extra...)
	return ts, func() error {
		defer db.flushMu.Unlock()
		return w()
	}
}

func (db *DB) cut(extra ...Changes) (uint64, func() error) {
	c := &db.ckpt
	encoders := make([]func() []flushItem, len(db.caches))
	total := 0
	for i, ch := range db.caches {
		var n int
		n, encoders[i] = ch.cut()
		total += n
	}
	for _, x := range extra {
		total += x.Count
	}

	c.mu.Lock()
	c.indexMu.Lock()
	changed := c.changed || total > 0
	ts := c.cur
	if changed {
		c.cur++
		c.last = ts
		c.indexed = make(map[string]struct{})
		c.changed = false
	} else {
		ts = c.last
	}
	c.indexMu.Unlock()
	c.mu.Unlock()

	return ts, func() error {
		batches := make([][]flushItem, len(encoders), len(encoders)+len(extra))
		for i, encode := range encoders {
			batches[i] = encode()
		}
		var err error
		for _, x := range extra {
			if x.Encode == nil || err != nil {
				continue
			}
			var changes []Change
			if changes, err = x.Encode(); err == nil {
				items := make([]flushItem, len(changes))
				for i, ch := range changes {
					items[i] = flushItem{key: ch.Key, data: ch.Value, deleted: ch.Delete}
				}
				batches = append(batches, items)
			}
		}
		if err != nil {
			for i, ch := range db.caches {
				ch.settle(batches[i], false)
			}
		} else if total > 0 {
			err = db.writeIndex(ts, batches)
			if err == nil {
				err = db.writeBatches(ts, batches)
			}
			for i, ch := range db.caches {
				ch.settle(batches[i], err == nil)
			}
		}
		if err == nil {
			c.mu.Lock()
			c.written = max(c.written, ts)
			c.mu.Unlock()
		}
		return db.record(db.op.flush, nil, err)
	}
}

func (db *DB) writeIndex(ts uint64, batches [][]flushItem) error {
	wb := db.bdb.NewWriteBatchAt(ts)
	defer wb.Cancel()
	var (
		seq   uint32
		chunk []byte
	)
	put := func() error {
		key := binary.BigEndian.AppendUint32(append(indexPrefixAt(ts), indexBatch), seq)
		seq++
		err := wb.SetEntryAt(badger.NewEntry(key, chunk), ts)
		chunk = nil
		return err
	}
	for _, items := range batches {
		for _, it := range items {
			if it.encodeErr != nil {
				continue
			}
			chunk = binary.AppendUvarint(chunk, uint64(len(it.key)))
			chunk = append(chunk, it.key...)
			if len(chunk) >= indexChunkSize {
				if err := put(); err != nil {
					return err
				}
			}
		}
	}
	if len(chunk) > 0 {
		if err := put(); err != nil {
			return err
		}
	}
	return wb.Flush()
}

func (db *DB) writeBatches(ts uint64, batches [][]flushItem) error {
	wb := db.bdb.NewWriteBatchAt(ts)
	defer wb.Cancel()
	for _, items := range batches {
		for _, it := range items {
			var err error
			switch {
			case it.encodeErr != nil:
				db.logger.Error("state value could not be encoded, change dropped",
					"key", string(it.key), "error", it.encodeErr)
			case it.deleted:
				err = wb.DeleteAt(it.key, ts)
			default:
				db.countLargeValue(it.key, len(it.data))
				entry := badger.NewEntry(it.key, it.data)
				entry.ExpiresAt = it.expiresAt
				err = wb.SetEntryAt(entry, ts)
			}
			if err != nil {
				return err
			}
		}
	}
	return wb.Flush()
}

func (db *DB) Commit(ts uint64) error {
	db.commitMu.Lock()
	defer db.commitMu.Unlock()
	c := &db.ckpt
	c.mu.RLock()
	prev, written := c.committed, c.written
	c.mu.RUnlock()
	if ts <= prev {
		return nil
	}
	if ts > written {
		return fmt.Errorf("checkpoint %d is not written yet (last %d)", ts, written)
	}
	err := db.setCommitted(ts)
	if err == nil && db.manualCommit {
		err = db.syncLogs()
	}
	if err == nil {
		c.mu.Lock()
		c.committed = ts
		c.mu.Unlock()
		db.bdb.SetDiscardTs(ts)
		err = db.dropIndex(prev+1, ts)
	}
	return db.record(db.op.commit, nil, err)
}

func (db *DB) dropIndex(from, to uint64) error {
	var keys [][]byte
	txn := db.bdb.NewTransactionAt(math.MaxUint64, false)
	err := iterateIndex(txn, from, to, func(_ uint64, indexKey []byte, _ [][]byte) {
		keys = append(keys, indexKey)
	})
	txn.Discard()
	if err != nil {
		return err
	}
	return db.deleteAt(keys, to)
}

func (db *DB) Committed() uint64 {
	db.ckpt.mu.RLock()
	defer db.ckpt.mu.RUnlock()
	return db.ckpt.committed
}

func (c *checkpoints) lockKeys(keys [][]byte) func() {
	stripes := make([]int, 0, len(keys))
	for _, k := range keys {
		stripes = append(stripes, int(maphash.Bytes(c.seed, k)%keyLockStripes))
	}
	slices.Sort(stripes)
	stripes = slices.Compact(stripes)
	for _, s := range stripes {
		c.keyLocks[s].Lock()
	}
	return func() {
		for _, s := range slices.Backward(stripes) {
			c.keyLocks[s].Unlock()
		}
	}
}

func (db *DB) update(o *op, keys [][]byte, fn func(*badger.Txn) error) error {
	var errKey []byte
	if len(keys) == 1 {
		errKey = keys[0]
	}
	return db.record(o, errKey, db.updateAt(keys, fn))
}

func (db *DB) updateAt(keys [][]byte, fn func(*badger.Txn) error) error {
	c := &db.ckpt
	unlock := c.lockKeys(keys)
	defer unlock()
	c.mu.RLock()
	defer c.mu.RUnlock()
	ts := c.cur

	txn := db.bdb.NewTransactionAt(math.MaxUint64, true)
	defer txn.Discard()
	if err := fn(txn); err != nil {
		return err
	}

	var fresh []string
	c.indexMu.Lock()
	for _, k := range keys {
		if _, ok := c.indexed[string(k)]; !ok {
			fresh = append(fresh, string(k))
		}
	}
	c.changed = c.changed || len(keys) > 0
	c.indexMu.Unlock()
	for _, k := range fresh {
		ik := append(append(indexPrefixAt(ts), indexKey), k...)
		if err := txn.Set(ik, nil); err != nil {
			return err
		}
	}
	if err := txn.CommitAt(ts, nil); err != nil {
		return err
	}
	c.indexMu.Lock()
	for _, k := range fresh {
		c.indexed[k] = struct{}{}
	}
	c.indexMu.Unlock()
	return nil
}

func (db *DB) view(o *op, key []byte, fn func(*badger.Txn) error) error {
	return db.record(o, key, db.read(fn))
}

func (db *DB) read(fn func(*badger.Txn) error) error {
	txn := db.bdb.NewTransactionAt(math.MaxUint64, false)
	defer txn.Discard()
	return fn(txn)
}
