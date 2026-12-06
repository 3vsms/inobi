package state

import (
	"encoding/json"
	"errors"
	"strings"

	"github.com/dgraph-io/badger/v4"
)

type Sources struct{ db *DB }

func (db *DB) Sources() Sources { return Sources{db: db} }

func sourceKey(id string) []byte {
	return []byte(NSSource + string(keySep) + id)
}

// Load reports false if nothing is saved for id or the saved value does not decode.
func (s Sources) Load(id string, v any) (bool, error) {
	key := sourceKey(id)
	var found bool
	err := s.db.view(s.db.op.sourceLoad, key, func(txn *badger.Txn) error {
		item, err := txn.Get(key)
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		found = item.Value(func(val []byte) error { return json.Unmarshal(val, v) }) == nil
		return nil
	})
	return found, err
}

func (s Sources) Save(id string, v any) error {
	key := sourceKey(id)
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return s.db.update(s.db.op.sourceSave, [][]byte{key}, func(txn *badger.Txn) error {
		return txn.Set(key, data)
	})
}

type SourcePosition struct {
	ID    string
	Value []byte
}

func (s Sources) List() ([]SourcePosition, error) {
	var result []SourcePosition
	err := s.db.iterate(Filter{Kinds: []Kind{KindSource}}, true, func(e Entry) error {
		result = append(result, SourcePosition{ID: strings.TrimPrefix(e.Key, NSSource+string(keySep)), Value: e.Value})
		return nil
	})
	return result, err
}

// Delete reports whether a position was saved for id.
func (s Sources) Delete(id string) (bool, error) {
	key := sourceKey(id)
	found := false
	err := s.db.update(s.db.op.delete, [][]byte{key}, func(txn *badger.Txn) error {
		_, err := txn.Get(key)
		if errors.Is(err, badger.ErrKeyNotFound) {
			found = false
			return nil
		}
		if err != nil {
			return err
		}
		found = true
		return txn.Delete(key)
	})
	return found, err
}
