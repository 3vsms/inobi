package engine

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/3vsms/inobi/internal/config"
	"github.com/3vsms/inobi/internal/ruleset"
	"github.com/3vsms/inobi/internal/streams"
	ext "github.com/3vsms/inobi/internal/streams/extension"
)

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type slowSink struct {
	in   chan any
	done chan struct{}
}

func newSlowSink(ctx context.Context) *slowSink {
	s := &slowSink{in: make(chan any), done: make(chan struct{})}
	go func() {
		defer close(s.done)
		for range s.in {
			select {
			case <-ctx.Done():
			case <-time.After(2 * time.Millisecond):
			}
		}
	}()
	return s
}

func (s *slowSink) In() chan<- any { return s.in }

func (s *slowSink) AwaitCompletion() { <-s.done }

func TestShutdown_StateOutlivesPipeline(t *testing.T) {
	t.Parallel()
	rules := map[ruleset.RuleID]*ruleset.Rule{
		1: {ID: 1, Title: "Risky", Type: ruleset.TypeEvent, Level: ruleset.LevelLow, Alert: new(true),
			Risk:     []ruleset.RiskEntry{{EntityType: "user", RawField: "user", Score: 1, Field: []string{"user"}}},
			EventDtx: &ruleset.EventDtx{Match: "true"}},
	}
	logs := &lockedBuffer{}
	cfg := config.NewTestConfig("", nil)
	cfg.Logging = config.LoggingConfig{Type: config.LoggingStdout, Level: config.LoggingError, Writer: logs}
	cfg.ShutdownTimeout = 50 * time.Millisecond
	cfg.Risk = &config.RiskConfig{Defaults: config.RiskDefaults{TTL: time.Hour, Decay: config.RiskDecayNone}}
	cfg.Outputs = []config.OutputConfig{{
		Type: config.OutputKafka, Events: []config.EventType{config.EventTypeAlerts}, BufferSize: new(1),
	}}
	synctest.Test(t, func(t *testing.T) {
		de, err := NewDetectionEngine(cfg, rules, "")
		require.NoError(t, err)
		in := make(chan any)
		lc := de.NewLifecycle(t.Context())
		defer lc.Close()
		runErr := make(chan error, 1)
		go func() {
			runErr <- de.RunWithSourceSinks(lc, ext.NewChanSource(in),
				[]streams.Sink{newSlowSink(lc.Delivery)})
		}()

		for i := range 3000 {
			in <- fmt.Sprintf(`{"user": "u%d"}`, i)
		}
		lc.StopIngest()
		close(in)
		require.NoError(t, <-runErr)
		synctest.Wait()
		assert.Zero(t, strings.Count(logs.String(), "DB Closed"),
			"pipeline stages used the state database after it was closed")
	})
}
