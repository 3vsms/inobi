package state

import (
	"encoding/json"
	"errors"
	"time"

	"github.com/3vsms/inobi/internal/ruleset"
)

type KV struct {
	db     *DB
	prefix []byte
}

func (db *DB) KV(rid ruleset.RuleID) KV {
	return KV{db: db, prefix: rulePrefix(NSKV, rid)}
}

func (kv KV) key(k string) []byte {
	b := make([]byte, 0, len(kv.prefix)+len(k))
	b = append(b, kv.prefix...)
	return append(b, k...)
}

func (kv KV) modify(o *op, k string, fn func(raw *[]byte, found bool) (action, time.Duration)) error {
	return cachedModify(kv.db, kv.db.kvCache, o, kv.key(k), fn)
}

func decodeAs[T any](raw []byte, v *T) bool {
	if err := json.Unmarshal(raw, v); err != nil {
		var zero T
		*v = zero
		return false
	}
	return true
}

func (kv KV) Get(k string) (any, error) {
	var value any
	err := kv.modify(kv.db.op.get, k, func(raw *[]byte, found bool) (action, time.Duration) {
		value = nil
		if found {
			decodeAs(*raw, &value)
		}
		return keep, 0
	})
	if err != nil {
		return nil, err
	}
	return value, nil
}

func (kv KV) Set(k string, value any, ttl time.Duration) error {
	data, err := json.Marshal(value)
	if err != nil {
		return kv.db.record(kv.db.op.set, kv.key(k), err)
	}
	return kv.modify(kv.db.op.set, k, func(raw *[]byte, _ bool) (action, time.Duration) {
		*raw = data
		return write, ttl
	})
}

func (kv KV) Swap(k string, value any, ttl time.Duration) (any, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return nil, kv.db.record(kv.db.op.getset, kv.key(k), err)
	}
	var prev []byte
	err = kv.modify(kv.db.op.getset, k, func(raw *[]byte, found bool) (action, time.Duration) {
		prev = nil
		if found {
			prev = *raw
		}
		*raw = data
		return write, ttl
	})
	if err != nil || prev == nil {
		return nil, err
	}
	var old any
	decodeAs(prev, &old)
	return old, nil
}

func (kv KV) Exists(k string) (bool, error) {
	var exists bool
	err := kv.modify(kv.db.op.exists, k, func(_ *[]byte, found bool) (action, time.Duration) {
		exists = found
		return keep, 0
	})
	return exists, err
}

func (kv KV) Delete(k string) error {
	return kv.modify(kv.db.op.delete, k, func(_ *[]byte, _ bool) (action, time.Duration) {
		return remove, 0
	})
}

type addEntry struct {
	Timestamp time.Time `json:"t"`
	Value     float64   `json:"v"`
}

var ErrBadType = errors.New("bad type")

func (kv KV) Add(k string, val any, ttl time.Duration) (float64, error) {
	var delta float64
	switch v := val.(type) {
	case float64:
		delta = v
	case int:
		delta = float64(v)
	default:
		return 0, ErrBadType
	}
	var (
		total  float64
		encErr error
	)
	err := kv.modify(kv.db.op.add, k, func(raw *[]byte, found bool) (action, time.Duration) {
		var e addEntry
		now := time.Now()
		if !found || !decodeAs(*raw, &e) || (ttl > 0 && e.Timestamp.Before(now.Add(-ttl))) {
			e = addEntry{Timestamp: now}
		}
		e.Value += delta
		total = e.Value
		data, err := json.Marshal(e)
		if encErr = err; err != nil {
			return keep, 0
		}
		*raw = data
		if ttl <= 0 {
			return write, 0
		}
		return write, ttl + time.Minute
	})
	if err == nil {
		err = encErr
	}
	if err != nil {
		return 0, err
	}
	return total, nil
}
