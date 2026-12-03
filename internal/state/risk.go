package state

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/dgraph-io/badger/v4"

	"github.com/3vsms/inobi/internal/ruleset"
)

type RiskContribution struct {
	RuleID      ruleset.RuleID `json:"r"`
	EntityIndex int            `json:"i"`
	Score       float64        `json:"s"`
	Scaling     float64        `json:"sc"`
	TTLSeconds  int64          `json:"ttl"`
	Decay       string         `json:"d"`
	CreatedAt   int64          `json:"t"`
}

type Risk struct{ db *DB }

func (db *DB) Risk() Risk { return Risk{db: db} }

func (r Risk) Contributions(entityType, entityValue string) ([]RiskContribution, error) {
	key := entityKey(NSRisk, entityType, entityValue)
	var entries []RiskContribution
	err := r.db.view(r.db.op.riskRead, key, func(txn *badger.Txn) error {
		_, err := getJSON(txn, key, &entries)
		return err
	})
	if err != nil {
		return nil, err
	}
	return entries, nil
}

func (r Risk) UpdateContributions(entityType, entityValue string,
	fn func(entries *[]RiskContribution) time.Duration) error {
	key := entityKey(NSRisk, entityType, entityValue)
	return modify(r.db, r.db.op.riskContribute, key, func(entries *[]RiskContribution, _ bool) (action, time.Duration) {
		return write, fn(entries)
	})
}

func (r Risk) AlertedLevel(entityType, entityValue string) (int, bool, error) {
	key := entityKey(NSRiskAlertedLevel, entityType, entityValue)
	var (
		rank  int
		found bool
	)
	err := r.db.view(r.db.op.riskLevelGet, key, func(txn *badger.Txn) error {
		item, err := txn.Get(key)
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		found = true
		return item.Value(func(val []byte) error {
			if len(val) > 0 {
				rank = int(val[0])
			}
			return nil
		})
	})
	return rank, found, err
}

func (r Risk) SetAlertedLevel(entityType, entityValue string, rank int, ttl time.Duration) error {
	if rank < 0 || rank > 255 {
		return fmt.Errorf("rank %d out of byte range", rank)
	}
	key := entityKey(NSRiskAlertedLevel, entityType, entityValue)
	return r.db.update(r.db.op.riskLevelSet, key, func(txn *badger.Txn) error {
		return txn.SetEntry(newEntry(key, []byte{byte(rank)}, ttl)) //nolint:gosec // range checked above
	})
}

func (r Risk) DeleteAlertedLevel(entityType, entityValue string) error {
	key := entityKey(NSRiskAlertedLevel, entityType, entityValue)
	return r.db.update(r.db.op.riskLevelDelete, key, func(txn *badger.Txn) error {
		return txn.Delete(key)
	})
}

type RiskEntity struct {
	Type          string
	Value         string
	Contributions []RiskContribution
	AlertedLevel  int
	Alerted       bool
}

func (r Risk) Entities() ([]RiskEntity, error) {
	type ref struct{ typ, val string }
	byRef := map[ref]*RiskEntity{}
	err := r.db.iterate(Filter{Kinds: []Kind{KindRisk}}, true, func(e Entry) error {
		ns, rest, _ := strings.Cut(e.Key, string(keySep))
		typ, val, ok := splitEscaped(rest)
		if !ok {
			return fmt.Errorf("bad key %q", e.Key)
		}
		ent := byRef[ref{typ, val}]
		if ent == nil {
			ent = &RiskEntity{Type: typ, Value: val}
			byRef[ref{typ, val}] = ent
		}
		if ns == NSRiskAlertedLevel {
			ent.Alerted = true
			ent.AlertedLevel, _ = strconv.Atoi(string(e.Value))
			return nil
		}
		_ = json.Unmarshal(e.Value, &ent.Contributions)
		return nil
	})
	if err != nil {
		return nil, err
	}
	result := make([]RiskEntity, 0, len(byRef))
	for _, ent := range byRef {
		result = append(result, *ent)
	}
	slices.SortFunc(result, func(a, b RiskEntity) int {
		return cmp.Or(cmp.Compare(a.Type, b.Type), cmp.Compare(a.Value, b.Value))
	})
	return result, nil
}

func (r Risk) Delete(entityType, entityValue string) (bool, error) {
	keys := [][]byte{
		entityKey(NSRisk, entityType, entityValue),
		entityKey(NSRiskAlertedLevel, entityType, entityValue),
	}
	found := false
	err := r.db.update(r.db.op.delete, keys[0], func(txn *badger.Txn) error {
		found = false
		for _, k := range keys {
			_, err := txn.Get(k)
			if errors.Is(err, badger.ErrKeyNotFound) {
				continue
			}
			if err != nil {
				return err
			}
			found = true
			if err := txn.Delete(k); err != nil {
				return err
			}
		}
		return nil
	})
	return found, err
}

func splitEscaped(s string) (string, string, bool) {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '\\':
			i++
			if i == len(s) {
				return "", "", false
			}
			b.WriteByte(s[i])
		case keySep:
			return b.String(), s[i+1:], true
		default:
			b.WriteByte(s[i])
		}
	}
	return "", "", false
}
