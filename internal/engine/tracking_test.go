package engine

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/goccy/go-yaml"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/3vsms/inobi/internal/ack"
	"github.com/3vsms/inobi/internal/config"
	"github.com/3vsms/inobi/internal/ruleset"
	"github.com/3vsms/inobi/internal/streams"
	ext "github.com/3vsms/inobi/internal/streams/extension"
)

type ackSink struct {
	in   chan any
	done chan struct{}

	mu       sync.Mutex
	tracked  int
	payloads []ack.Payload
}

const ackBatchSize = 7

func newAckSink() *ackSink {
	s := &ackSink{in: make(chan any), done: make(chan struct{})}
	go func() {
		defer close(s.done)
		var batch []*ack.Handle
		releaseNewestFirst := func() {
			for i := len(batch) - 1; i >= 0; i-- {
				batch[i].Done()
			}
			batch = batch[:0]
		}
		for {
			select {
			case element, ok := <-s.in:
				if !ok {
					releaseNewestFirst()
					return
				}
				s.mu.Lock()
				if p, isPayload := element.(ack.Payload); isPayload {
					s.payloads = append(s.payloads, p)
					if p.Handle != nil {
						s.tracked++
						batch = append(batch, p.Handle)
					}
				}
				s.mu.Unlock()
				if len(batch) == ackBatchSize {
					releaseNewestFirst()
				}
			case <-time.After(5 * time.Millisecond):
				releaseNewestFirst()
			}
		}
	}()
	return s
}

func (s *ackSink) In() chan<- any   { return s.in }
func (s *ackSink) AwaitCompletion() { <-s.done }

func (s *ackSink) trackedCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.tracked
}

func loadExampleEvents(t testing.TB, dir string) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, "*.yaml"))
	require.NoError(t, err)
	require.NotEmpty(t, files)
	var events []string
	for _, f := range files {
		raw, err := os.ReadFile(f) //nolint:gosec
		require.NoError(t, err)
		var doc struct {
			Tests []struct {
				Events []string `yaml:"events"`
			} `yaml:"tests"`
		}
		require.NoError(t, yaml.Unmarshal(raw, &doc), f)
		for _, tc := range doc.Tests {
			events = append(events, tc.Events...)
		}
	}
	return append(events,
		"not json",
		"{}",
		`{"unrelated": true}`,
		`{"action": "login-success", "user": {"name": "nobody"}}`,
	)
}

func startEngine(t testing.TB, de *DetectionEngine, source streams.Source, sinks ...streams.Sink) (wait func()) {
	t.Helper()
	lc := de.NewLifecycle(t.Context())
	t.Cleanup(lc.Close)
	runErr := make(chan error, 1)
	go func() { runErr <- de.RunWithSourceSinks(lc, source, sinks) }()
	return func() {
		t.Helper()
		select {
		case err := <-runErr:
			require.NoError(t, err)
		case <-time.After(time.Minute):
			t.Fatal("engine did not stop")
		}
	}
}

const exampleDir = "../../examples"

func newExampleTrackedEngine(t testing.TB, workers int, outputs []config.OutputConfig) *DetectionEngine {
	t.Helper()
	rules, _, err := ruleset.LoadRules(filepath.Join(exampleDir, "rules"))
	require.NoError(t, err)

	rules[9001] = &ruleset.Rule{
		ID:     9001,
		Title:  "Failed login risk",
		Type:   ruleset.TypeEvent,
		Level:  ruleset.LevelInfo,
		Alert:  new(true),
		Scopes: []string{"auth"},
		Risk: []ruleset.RiskEntry{
			{EntityType: "user", RawField: "user.name", Score: 5, Field: []string{"user", "name"}},
			{EntityType: "ip", RawField: "source.ip", Score: 5, Field: []string{"source", "ip"}},
		},
		EventDtx: &ruleset.EventDtx{Match: `event.action == "login-failure"`},
	}

	cfg := config.NewTestConfig("", nil)
	cfg.Delivery = config.DeliveryAtLeastOnce
	cfg.Functions.Directory = filepath.Join(exampleDir, "functions")
	cfg.Scopes.Directory = filepath.Join(exampleDir, "scopes")
	cfg.Concurrency = config.ConcurrencyConfig{
		ParseWorkers: new(workers), MatchWorkers: new(workers),
		ExtMatchWorkers: new(workers), CompositeWorkers: new(workers),
	}
	cfg.Risk = &config.RiskConfig{Defaults: config.RiskDefaults{TTL: time.Hour, Decay: config.RiskDecayNone}}
	cfg.Outputs = outputs
	de, err := NewDetectionEngine(cfg, rules, "")
	require.NoError(t, err)
	return de
}

func TestAtLeastOnce_EveryHandleFinishes(t *testing.T) {
	t.Parallel()
	de := newExampleTrackedEngine(t, 4, []config.OutputConfig{
		{Type: config.OutputTest, Events: []config.EventType{config.EventTypeAlerts}},
		{Type: config.OutputTest, Events: []config.EventType{config.EventTypeAlerts, config.EventTypeRiskEvents}},
		{Type: config.OutputTest, Events: []config.EventType{config.EventTypeRiskEvents}},
	})

	events := loadExampleEvents(t, filepath.Join(exampleDir, "tests"))
	var (
		commitMu sync.Mutex
		commits  []int64
	)
	tracker := ack.NewTracker("events/0", func(next int64) {
		commitMu.Lock()
		defer commitMu.Unlock()
		commits = append(commits, next)
	})

	in := make(chan any)
	sinks := []*ackSink{newAckSink(), newAckSink(), newAckSink()}
	wait := startEngine(t, de, ext.NewChanSource(in), sinks[0], sinks[1], sinks[2])

	const rounds = 5
	for round := range rounds {
		for i, e := range events {
			offset := int64(round*len(events) + i)
			in <- ack.Message{Value: e, Handle: tracker.Track(offset)}
		}
	}

	select {
	case <-tracker.Idle():
	case <-time.After(10 * time.Second):
		t.Fatalf("messages never finished: %d in flight", tracker.InFlight())
	}
	close(in)
	wait()

	assert.Zero(t, tracker.Negative(), "a handle was released more often than it was forked")
	commitMu.Lock()
	defer commitMu.Unlock()
	require.NotEmpty(t, commits)
	assert.Equal(t, int64(rounds*len(events)), commits[len(commits)-1])
	assert.IsIncreasing(t, commits)

	assert.Positive(t, sinks[0].trackedCount(), "fixture should produce tracked alerts")
	assert.Positive(t, sinks[2].trackedCount(), "fixture should produce tracked risk events")
}

func TestAtLeastOnce_ReplayKeepsOutputIDs(t *testing.T) {
	t.Parallel()
	events := loadExampleEvents(t, filepath.Join(exampleDir, "tests"))
	run := func() []string {
		de := newExampleTrackedEngine(t, 1, []config.OutputConfig{{
			Type:   config.OutputTest,
			Events: []config.EventType{config.EventTypeAlerts, config.EventTypeRiskEvents},
		}})
		tracker := ack.NewTracker("events/0", func(int64) {})
		sink := newAckSink()
		in := make(chan any)
		wait := startEngine(t, de, ext.NewChanSource(in), sink)
		for i, e := range events {
			in <- ack.Message{Value: e, Handle: tracker.Track(int64(i))}
		}
		close(in)
		wait()

		sink.mu.Lock()
		defer sink.mu.Unlock()
		var ids []string
		seen := make(map[string]bool)
		for _, p := range sink.payloads {
			require.NotEmpty(t, p.Key, "every output has an ID: %s", p.Value)
			assert.Contains(t, p.Value, `"id":"`+p.Key+`"`, "the key is the ID in the message")
			assert.False(t, seen[p.Key], "IDs are unique within a run: %s", p.Value)
			seen[p.Key] = true

			if !strings.Contains(p.Value, `"window":`) && !strings.Contains(p.Value, `"type":"composite"`) {
				ids = append(ids, p.Key)
			}
		}
		slices.Sort(ids)
		return ids
	}
	first := run()
	require.NotEmpty(t, first)
	assert.Equal(t, first, run())
}
