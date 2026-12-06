package state

import (
	"cmp"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/dgraph-io/badger/v4"

	"github.com/3vsms/inobi/internal/ruleset"
)

type Kind string

const (
	KindKV        Kind = "kv"
	KindComposite Kind = "composite"
	KindTimeout   Kind = "timeout"
	KindRisk      Kind = "risk"
	KindSource    Kind = "source"
	KindWindow    Kind = "window"
)

var Kinds = []Kind{KindKV, KindComposite, KindTimeout, KindRisk, KindSource, KindWindow}

var kindNamespaces = map[Kind][]string{
	KindKV:        {NSKV},
	KindComposite: {NSComposite},
	KindTimeout:   {NSTimeout},
	KindRisk:      {NSRisk, NSRiskAlertedLevel},
	KindSource:    {NSSource},
	KindWindow:    {NSWindow},
}

func (k Kind) RuleScoped() bool {
	return k == KindKV || k == KindComposite || k == KindTimeout || k == KindWindow
}

func kindOf(ns string) (Kind, bool) {
	for k, nss := range kindNamespaces {
		if slices.Contains(nss, ns) {
			return k, true
		}
	}
	return "", false
}

type Filter struct {
	// Empty means every kind, or every rule-scoped kind when RuleID is set.
	Kinds  []Kind
	RuleID *ruleset.RuleID
}

func (f Filter) prefixes() ([][]byte, error) {
	kinds := f.Kinds
	if len(kinds) == 0 {
		kinds = Kinds
		if f.RuleID != nil {
			kinds = []Kind{KindKV, KindComposite, KindTimeout, KindWindow}
		}
	}
	var pfxs [][]byte
	for _, k := range kinds {
		nss, ok := kindNamespaces[k]
		if !ok {
			return nil, fmt.Errorf("unknown state kind %q", k)
		}
		if f.RuleID != nil && !k.RuleScoped() {
			return nil, fmt.Errorf("%s state is not per rule", k)
		}
		for _, ns := range nss {
			if f.RuleID != nil {
				pfxs = append(pfxs, rulePrefix(ns, *f.RuleID))
			} else {
				pfxs = append(pfxs, []byte(ns+string(keySep)))
			}
		}
	}
	return pfxs, nil
}

type Usage struct {
	Kind   Kind
	RuleID ruleset.RuleID
	Keys   int64
	Bytes  int64
}

type Entry struct {
	Kind      Kind
	RuleID    ruleset.RuleID
	Key       string
	ExpiresAt time.Time // zero if the entry does not expire
	Size      int64
	Value     []byte
}

func (db *DB) Usage(filter Filter) ([]Usage, error) {
	type group struct {
		kind Kind
		rid  ruleset.RuleID
	}
	usage := map[group]*Usage{}
	err := db.iterate(filter, false, func(e Entry) error {
		g := group{e.Kind, e.RuleID}
		u := usage[g]
		if u == nil {
			u = &Usage{Kind: e.Kind, RuleID: e.RuleID}
			usage[g] = u
		}
		u.Keys++
		u.Bytes += e.Size
		return nil
	})
	if err != nil {
		return nil, err
	}
	result := make([]Usage, 0, len(usage))
	for _, u := range usage {
		result = append(result, *u)
	}
	slices.SortFunc(result, func(a, b Usage) int {
		return cmp.Or(
			cmp.Compare(boolInt(a.RuleID == 0), boolInt(b.RuleID == 0)),
			cmp.Compare(a.RuleID, b.RuleID),
			cmp.Compare(slices.Index(Kinds, a.Kind), slices.Index(Kinds, b.Kind)),
		)
	})
	return result, nil
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func (db *DB) Entries(filter Filter) ([]Entry, error) {
	var entries []Entry
	err := db.iterate(filter, true, func(e Entry) error {
		entries = append(entries, e)
		return nil
	})
	return entries, err
}

func (db *DB) DeleteEntries(filter Filter) (int, error) {
	var keys [][]byte
	err := db.iterate(filter, false, func(e Entry) error {
		keys = append(keys, []byte(e.Key))
		return nil
	})
	if err != nil {
		return 0, err
	}
	if err := db.deleteKeys(keys); err != nil {
		return 0, err
	}
	return len(keys), nil
}

func (db *DB) deleteKeys(keys [][]byte) error {
	const batchSize = 1000
	for len(keys) > 0 {
		n := min(len(keys), batchSize)
		batch := keys[:n]
		keys = keys[n:]
		err := db.update(db.op.delete, batch, func(txn *badger.Txn) error {
			for _, k := range batch {
				if err := txn.Delete(k); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return fmt.Errorf("failed to delete state: %w", err)
		}
	}
	for _, c := range db.caches {
		c.reset()
	}
	return nil
}

func (db *DB) iterate(filter Filter, withValues bool, fn func(Entry) error) error {
	prefixes, err := filter.prefixes()
	if err != nil {
		return err
	}
	if err := db.Flush(); err != nil {
		return err
	}
	err = db.read(func(txn *badger.Txn) error {
		iter := txn.NewIterator(badger.DefaultIteratorOptions)
		defer iter.Close()
		for _, pfx := range prefixes {
			for iter.Seek(pfx); iter.ValidForPrefix(pfx); iter.Next() {
				e, err := parseEntry(iter.Item(), withValues)
				if err != nil {
					return err
				}
				if err := fn(e); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("failed to read state: %w", err)
	}
	return nil
}

func parseEntry(item *badger.Item, withValue bool) (Entry, error) {
	key := string(item.Key())
	ns, _, _ := strings.Cut(key, string(keySep))
	kind, ok := kindOf(ns)
	if !ok {
		return Entry{}, fmt.Errorf("bad key %q", key)
	}
	e := Entry{Kind: kind, Key: key, Size: item.EstimatedSize()}
	if kind.RuleScoped() {
		_, rid, _, ok := parseRuleKey(key)
		if !ok {
			return Entry{}, fmt.Errorf("bad key %q", key)
		}
		e.RuleID = rid
	}
	if exp := item.ExpiresAt(); exp > 0 {
		e.ExpiresAt = time.Unix(int64(exp), 0) //nolint:gosec
	}
	if withValue {
		v, err := item.ValueCopy(nil)
		if err != nil {
			return Entry{}, fmt.Errorf("bad key %q: could not read value", key)
		}
		if ns == NSRiskAlertedLevel && len(v) == 1 {
			v = strconv.AppendInt(nil, int64(v[0]), 10)
		}
		e.Value = v
	}
	return e, nil
}
