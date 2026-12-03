package engine

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/3vsms/inobi/internal/ruleset"
)

const (
	logSummaryInterval = time.Minute
	logSnippetLen      = 256
	noRule             = ruleset.RuleID(-1)
)

type logKey struct {
	msg    string
	ruleID ruleset.RuleID
	attr   string
	value  any
}

func (k logKey) attrs() []any {
	var a []any
	if k.ruleID != noRule {
		a = append(a, "rule_id", k.ruleID)
	}
	if k.attr != "" {
		a = append(a, k.attr, k.value)
	}
	return a
}

type logSite struct {
	level      slog.Level
	active     atomic.Bool // reported since the last flush
	armed      atomic.Bool // the next report is logged in full
	suppressed atomic.Int64
	mu         sync.Mutex
	sample     error
}

type logLimiter struct {
	logger *extendedLogger
	sites  sync.Map // logKey -> *logSite
}

func newLogLimiter(logger *extendedLogger) *logLimiter {
	return &logLimiter{logger: logger}
}

func (l *logLimiter) allow(level slog.Level, k logKey, err error) bool {
	if l == nil {
		return true
	}
	v, ok := l.sites.Load(k)
	if !ok {
		s := &logSite{level: level}
		s.active.Store(true)
		if v, ok = l.sites.LoadOrStore(k, s); !ok {
			return true
		}
	}
	s := v.(*logSite) //nolint:forcetypeassert // the map only holds sites
	if !s.active.Load() {
		s.active.Store(true)
	}
	if s.armed.Load() && s.armed.CompareAndSwap(true, false) {
		return true
	}
	if s.suppressed.Add(1) == 1 {
		s.mu.Lock()
		s.sample = err
		s.mu.Unlock()
	}
	return false
}

func (l *logLimiter) flush() {
	l.sites.Range(func(k, v any) bool {
		key := k.(logKey) //nolint:forcetypeassert // the map only holds logKeys
		s := v.(*logSite) //nolint:forcetypeassert // the map only holds sites
		if n := s.suppressed.Swap(0); n > 0 {
			s.mu.Lock()
			sample := s.sample
			s.sample = nil
			s.mu.Unlock()
			args := append(key.attrs(), "suppressed", n)
			if sample != nil {
				args = append(args, "sample_error", sample)
			}
			l.logger.Log(context.Background(), s.level, key.msg, args...)
		}
		if !s.active.Swap(false) {
			s.armed.Store(true)
		}
		return true
	})
}

func (l *logLimiter) run(ctx context.Context) {
	ticker := time.NewTicker(logSummaryInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			l.flush()
		case <-ctx.Done():
			l.flush()
			return
		}
	}
}

func (de *DetectionEngine) debugAttr(key string, v any) slog.Attr {
	if de.Logger.Enabled(context.Background(), slog.LevelDebug) {
		return slog.Any(key, v)
	}
	return slog.Attr{}
}

func snippet(s string) string {
	if len(s) <= logSnippetLen {
		return s
	}
	return s[:logSnippetLen] + "..."
}
