package state

import (
	"context"
	"log/slog"
	"time"

	"github.com/3vsms/inobi/internal/ruleset"
)

type Timeouts struct{ db *DB }

func (db *DB) Timeouts() Timeouts { return Timeouts{db: db} }

// Check starts a new suppression period when the alert is not suppressed.
func (t Timeouts) Check(rid ruleset.RuleID, group string, timeout time.Duration) (bool, error) {
	key := ruleKey(NSTimeout, rid, group)
	var suppressed bool
	err := cachedModify(t.db, t.db.timeoutCache, t.db.op.timeout, key, func(end *time.Time, _ bool) (action, time.Duration) {
		now := time.Now()
		suppressed = now.Before(*end)
		if suppressed {
			return keep, 0
		}
		*end = now.Add(timeout)
		return write, timeout
	})
	if err != nil {
		return false, err
	}
	if t.db.logger.Enabled(context.Background(), slog.LevelDebug) {
		if suppressed {
			t.db.logger.Debug("alert suppressed", "key", string(key))
		} else {
			t.db.logger.Debug("new alert timeout set", "key", string(key), "timeout", timeout)
		}
	}
	return suppressed, nil
}
