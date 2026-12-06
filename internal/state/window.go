package state

import (
	"bytes"
	"fmt"
	"strconv"

	"github.com/3vsms/inobi/internal/ruleset"

	"github.com/dgraph-io/badger/v4"
)

// Windows is the saved contents of aggregation windows.
type Windows struct{ db *DB }

func (db *DB) Windows() Windows { return Windows{db: db} }

const windowMetaTail = "m"

func WindowMetaKey(rid ruleset.RuleID) []byte {
	return ruleKey(NSWindow, rid, windowMetaTail)
}

func WindowChunkKey(rid ruleset.RuleID, pane int64, chunk int) []byte {
	b := appendRulePrefix(make([]byte, 0, 48), NSWindow, rid)
	b = strconv.AppendInt(b, pane, 10)
	b = append(b, keySep)
	return strconv.AppendInt(b, int64(chunk), 10)
}

type WindowChunk struct {
	Pane  int64
	Chunk int
	Data  []byte
}

func (w Windows) Load(rid ruleset.RuleID) (meta []byte, chunks []WindowChunk, err error) {
	pfx := rulePrefix(NSWindow, rid)
	err = w.db.read(func(txn *badger.Txn) error {
		iter := txn.NewIterator(badger.IteratorOptions{Prefix: pfx, PrefetchValues: true, PrefetchSize: 100})
		defer iter.Close()
		for iter.Rewind(); iter.Valid(); iter.Next() {
			item := iter.Item()
			tail := item.Key()[len(pfx):]
			val, err := item.ValueCopy(nil)
			if err != nil {
				return err
			}
			if string(tail) == windowMetaTail {
				meta = val
				continue
			}
			c, err := parseWindowChunk(tail)
			if err != nil {
				return fmt.Errorf("window of rule %d: %w", rid, err)
			}
			c.Data = val
			chunks = append(chunks, c)
		}
		return nil
	})
	return meta, chunks, err
}

func parseWindowChunk(tail []byte) (WindowChunk, error) {
	paneStr, chunkStr, ok := bytes.Cut(tail, []byte{keySep})
	pane, err1 := strconv.ParseInt(string(paneStr), 10, 64)
	chunk, err2 := strconv.Atoi(string(chunkStr))
	if !ok || err1 != nil || err2 != nil || chunk < 0 {
		return WindowChunk{}, fmt.Errorf("malformed chunk key %q", tail)
	}
	return WindowChunk{Pane: pane, Chunk: chunk}, nil
}

func (w Windows) Rules() ([]ruleset.RuleID, error) {
	var rules []ruleset.RuleID
	err := w.db.read(func(txn *badger.Txn) error {
		pfx := []byte(NSWindow + string(keySep))
		iter := txn.NewIterator(badger.IteratorOptions{Prefix: pfx})
		defer iter.Close()
		for iter.Rewind(); iter.Valid(); {
			_, rid, _, ok := parseRuleKey(string(iter.Item().Key()))
			if !ok {
				iter.Next()
				continue
			}
			rules = append(rules, rid)
			next := appendRulePrefix(nil, NSWindow, rid)
			next[len(next)-1]++
			iter.Seek(next)
		}
		return nil
	})
	return rules, err
}

func (w Windows) Delete(rid ruleset.RuleID) error {
	_, err := w.db.DeleteEntries(Filter{Kinds: []Kind{KindWindow}, RuleID: &rid})
	return err
}

type Change struct {
	Key, Value []byte
	Delete     bool
}

type Changes struct {
	Count  int
	Encode func() ([]Change, error)
}
