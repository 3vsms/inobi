// Package state owns everything Inobi persists.
package state

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/maphash"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/prometheus/client_golang/prometheus"
)

// FormatVersion must be bumped whenever the key layout or a value encoding
// changes incompatibly.
const FormatVersion = 1

var versionKey = []byte(NSMeta + ":format_version")

var (
	ErrFormatVersion = errors.New("unsupported state format version")
	ErrNotExist      = errors.New("no state database")
	ErrInUse         = errors.New("state directory in use, ensure inobi is not running")
	ErrRepaired      = errors.New("an empty memtable left by a crash was repaired; start again")
)

const (
	LargeValueSize       = 1 << 20
	gcDiscardRatio       = 0.5
	gcInterval           = 10 * time.Minute
	DefaultFlushInterval = time.Second
)

type Options struct {
	Dir           string
	MustExist     bool
	InMemory      bool
	SyncWrites    bool
	FlushInterval time.Duration

	ManualCommit bool
	Logger       *slog.Logger
	Operations   *prometheus.CounterVec // Has "operation" and "status" labels.
	LargeValues  *prometheus.CounterVec // Has a "rule_id" label.

	stripeLimit int
	badgerOpts  func(badger.Options) badger.Options
}

type DB struct {
	bdb    *badger.DB
	logger *slog.Logger
	ops    *prometheus.CounterVec
	op     ops

	largeValues *prometheus.CounterVec

	compositeCache   *cache[[]CompositeItem]
	etCompositeCache *cache[ETCompositeState]
	timeoutCache     *cache[time.Time]
	kvCache          *cache[[]byte]
	caches           []flushable

	ckpt         checkpoints
	manualCommit bool
	syncLogs     func() error
	flushMu      sync.Mutex // serializes checkpoints
	commitMu     sync.Mutex
	stopFlusher  chan struct{}
	flusherDone  chan struct{}
	closeOnce    sync.Once
}

type ops struct {
	get, set, getset, add, exists, delete       *op
	composite, etComposite, timeout             *op
	riskContribute, riskRead                    *op
	riskLevelGet, riskLevelSet, riskLevelDelete *op
	sourceLoad, sourceSave                      *op
	flush, commit                               *op
}

func Open(opts Options) (*DB, error) {
	var bopts badger.Options
	if opts.InMemory {
		bopts = badger.DefaultOptions("").WithInMemory(true)
	} else {
		if opts.MustExist {
			if _, err := os.Stat(filepath.Join(opts.Dir, "MANIFEST")); err != nil {
				return nil, fmt.Errorf("%w in %s", ErrNotExist, opts.Dir)
			}
		}
		if err := os.MkdirAll(opts.Dir, 0700); err != nil {
			return nil, err
		}
		bopts = badger.DefaultOptions(opts.Dir)
		bopts.SyncWrites = opts.SyncWrites
	}
	if opts.badgerOpts != nil {
		bopts = opts.badgerOpts(bopts)
	}

	bopts = bopts.WithDetectConflicts(false)
	bopts.Logger = nil
	bdb, err := badger.OpenManaged(bopts)
	if err != nil && strings.Contains(err.Error(), "while opening memtables") &&
		strings.HasSuffix(err.Error(), "Create a new file") {
		if runtime.GOOS == "windows" {
			return nil, fmt.Errorf("%w (%s)", ErrRepaired, opts.Dir)
		}
		bdb, err = badger.OpenManaged(bopts)
	}
	if err != nil {
		if strings.Contains(err.Error(), "Another process is using this Badger database") {
			return nil, fmt.Errorf("%w (%s)", ErrInUse, opts.Dir)
		}
		return nil, err
	}
	db := &DB{
		bdb:              bdb,
		manualCommit:     opts.ManualCommit,
		syncLogs:         bdb.Sync,
		logger:           opts.Logger,
		ops:              opts.Operations,
		largeValues:      opts.LargeValues,
		compositeCache:   newCache(jsonCodec(slices.Clone[[]CompositeItem])),
		etCompositeCache: newCache(jsonCodec(cloneETCompositeState)),
		timeoutCache:     newCache(jsonCodec(func(t time.Time) time.Time { return t })),
		kvCache:          newCache(rawCodec),
		stopFlusher:      make(chan struct{}),
		flusherDone:      make(chan struct{}),
	}
	db.caches = []flushable{db.compositeCache, db.etCompositeCache, db.timeoutCache, db.kvCache}
	if opts.stripeLimit > 0 {
		db.kvCache.stripeLimit = opts.stripeLimit
	}
	if db.logger == nil {
		db.logger = slog.New(slog.DiscardHandler)
	}
	db.op = ops{
		get:             db.newOp("get"),
		set:             db.newOp("set"),
		getset:          db.newOp("getset"),
		add:             db.newOp("add"),
		exists:          db.newOp("exists"),
		delete:          db.newOp("delete"),
		composite:       db.newOp("update_composite"),
		etComposite:     db.newOp("update_et_composite"),
		timeout:         db.newOp("check_timeout"),
		riskContribute:  db.newOp("risk_contribute"),
		riskRead:        db.newOp("risk_read"),
		riskLevelGet:    db.newOp("risk_level_get"),
		riskLevelSet:    db.newOp("risk_level_set"),
		riskLevelDelete: db.newOp("risk_level_delete"),
		sourceLoad:      db.newOp("source_load"),
		sourceSave:      db.newOp("source_save"),
		flush:           db.newOp("flush"),
		commit:          db.newOp("commit"),
	}
	db.ckpt.seed = maphash.MakeSeed()
	stats, err := db.restore()
	if err != nil {
		_ = bdb.Close()
		return nil, fmt.Errorf("restoring state checkpoint: %w", err)
	}
	if stats.Undone > 0 {
		db.logger.Info("state: returned to the last committed checkpoint",
			"checkpoint", stats.Committed, "undone_keys", stats.Undone)
	}
	if err := db.checkVersion(); err != nil {
		_ = bdb.Close()
		return nil, err
	}
	interval := opts.FlushInterval
	if interval <= 0 {
		interval = DefaultFlushInterval
	}
	if db.manualCommit {
		close(db.flusherDone)
	} else {
		go db.runFlusher(interval)
	}
	return db, nil
}

func (db *DB) checkVersion() error {
	return db.updateAt(nil, func(txn *badger.Txn) error {
		item, err := txn.Get(versionKey)
		if errors.Is(err, badger.ErrKeyNotFound) {
			return txn.Set(versionKey, binary.AppendUvarint(nil, FormatVersion))
		}
		if err != nil {
			return fmt.Errorf("reading state format version: %w", err)
		}
		var version uint64
		err = item.Value(func(val []byte) error {
			v, n := binary.Uvarint(val)
			if n <= 0 || n != len(val) {
				return fmt.Errorf("%w: unreadable version value %x", ErrFormatVersion, val)
			}
			version = v
			return nil
		})
		if err != nil {
			return err
		}
		if version != FormatVersion {
			return fmt.Errorf("%w: state directory has version %d, this build uses version %d; "+
				"clear the state directory to start fresh", ErrFormatVersion, version, FormatVersion)
		}
		return nil
	})
}

func (db *DB) Close() error {
	var err error
	db.closeOnce.Do(func() {
		close(db.stopFlusher)
		<-db.flusherDone
		flushErr := db.Flush()
		err = errors.Join(flushErr, db.bdb.Close())
	})
	return err
}

func (db *DB) RunGC(ctx context.Context) {
	ticker := time.NewTicker(gcInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			for {
				err := db.bdb.RunValueLogGC(gcDiscardRatio)
				if err != nil {
					if !errors.Is(err, badger.ErrNoRewrite) {
						db.logger.Error("state GC failed", "error", err)
					}
					break
				}
			}
		case <-ctx.Done():
			return
		}
	}
}

type op struct {
	name    string
	success prometheus.Counter
	failure prometheus.Counter
}

func (db *DB) newOp(name string) *op {
	o := &op{name: name}
	if db.ops != nil {
		o.success = db.ops.WithLabelValues(name, "success")
		o.failure = db.ops.WithLabelValues(name, "error")
	}
	return o
}

func (db *DB) record(o *op, key []byte, err error) error {
	if err != nil {
		if o.failure != nil {
			o.failure.Inc()
		}
		db.logger.Error("state operation failed", "operation", o.name, "key", string(key), "error", err)
		return err
	}
	if o.success != nil {
		o.success.Inc()
	}
	return nil
}

// getJSON treats a value that does not decode as missing.
func getJSON[T any](txn *badger.Txn, key []byte, v *T) (bool, error) {
	item, err := txn.Get(key)
	if errors.Is(err, badger.ErrKeyNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return decodeItem(item, v), nil
}

func decodeItem[T any](item *badger.Item, v *T) bool {
	err := item.Value(func(val []byte) error {
		return json.Unmarshal(val, v)
	})
	if err != nil {
		var zero T
		*v = zero
		return false
	}
	return true
}

func setJSON(txn *badger.Txn, key []byte, v any, ttl time.Duration) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return txn.SetEntry(newEntry(key, data, ttl))
}

type action int

const (
	keep action = iota
	write
	remove
)

func modify[T any](db *DB, o *op, key []byte, fn func(v *T, found bool) (action, time.Duration)) error {
	return db.update(o, [][]byte{key}, func(txn *badger.Txn) error {
		var v T
		found, err := getJSON(txn, key, &v)
		if err != nil {
			return err
		}
		act, ttl := fn(&v, found)
		switch act {
		case write:
			return setJSON(txn, key, v, ttl)
		case remove:
			return txn.Delete(key)
		default:
			return nil
		}
	})
}
