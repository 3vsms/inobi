package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/3vsms/inobi/internal/ack"
	"github.com/3vsms/inobi/internal/config"
	"github.com/3vsms/inobi/internal/connector"
	"github.com/3vsms/inobi/internal/ruleset"
	"github.com/3vsms/inobi/internal/state"
	"github.com/3vsms/inobi/internal/streams"
	ext "github.com/3vsms/inobi/internal/streams/extension"
)

type pausableChan struct {
	streams.Source

	in      chan any
	tracker *ack.Tracker
	gate    sync.RWMutex
	next    int64

	mu     sync.Mutex
	marked []int64
}

func newPausableChan() *pausableChan {
	in := make(chan any)
	return &pausableChan{Source: ext.NewChanSource(in), in: in, tracker: ack.NewTracker("events/0", nil)}
}

func (p *pausableChan) send(offset int64, value string) {
	p.gate.RLock()
	defer p.gate.RUnlock()
	p.in <- ack.Message{Value: value, Handle: p.tracker.Track(offset)}
	p.next = offset + 1
}

func (p *pausableChan) Pause(ctx context.Context) (map[connector.TopicPartition]int64, error) {
	p.gate.Lock()
	select {
	case <-p.tracker.Idle():
		return map[connector.TopicPartition]int64{tp0: p.next}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (p *pausableChan) Resume() { p.gate.Unlock() }

func (*pausableChan) CaughtUp() bool { return true }

func (p *pausableChan) Mark(committed map[connector.TopicPartition]int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.marked = append(p.marked, committed[tp0])
}

const windowTestRule = `
title: Busy host
id: 7
description: Busy host.
status: experimental
level: high
type: aggregation
detection:
  match: event.kind == "x"
  group_by: [host]
  aggregation: len(events) >= 3
  projections:
    total: len(events)
    ns: "map(events, #.n)"
    first: events[0].n
    last: events[len(events)-1].n
  timespan: 10s
  slide: 5s
  event_time:
    field: ts
    layout: 2006-01-02T15:04:05.999999999Z07:00
    allowed_lateness: 2s
`

func windowTestEvents(n int) []string {
	rng := rand.New(rand.NewPCG(3, 3)) //nolint:gosec
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	events := make([]string, 0, n+1)
	for i := range n {
		ts := base.Add(time.Duration(i)*150*time.Millisecond - time.Duration(rng.IntN(2500))*time.Millisecond)
		events = append(events, fmt.Sprintf(`{"kind":"x","n":%d,"host":"h%d","ts":%q}`,
			i, rng.IntN(5), ts.Format(time.RFC3339Nano)))
	}

	return append(events, fmt.Sprintf(`{"kind":"x","n":-1,"host":"end","ts":%q}`,
		base.Add(time.Duration(n)*time.Second).Format(time.RFC3339Nano)))
}

type windowRun struct {
	from         int
	checkpointAt int
	crashAt      int
}

func runWindowEngine(t *testing.T, stateDir string, events []string, run windowRun) (map[string]string, *pausableChan) {
	t.Helper()
	rulesDir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(rulesDir, "r.yaml"), []byte(windowTestRule), 0o600))
	rules, _, err := ruleset.LoadRules(rulesDir)
	require.NoError(t, err)
	cfg := config.NewTestConfig("", nil)
	cfg.Delivery = config.DeliveryAtLeastOnce
	cfg.State.Directory = stateDir
	cfg.State.InMemory = false
	cfg.Outputs = []config.OutputConfig{{Type: config.OutputTest, Events: []config.EventType{config.EventTypeAlerts}}}
	de, err := NewDetectionEngine(cfg, rules, "")
	require.NoError(t, err)
	de.checkpointer = newCheckpointer(de.state, "g", time.Hour, 5*time.Second, de.Logger.Logger, de.metrics)

	src := newPausableChan()
	sink := newAckSink()
	wait := startEngine(t, de, src, sink)

	for i := run.from; i < run.crashAt; i++ {
		src.send(int64(i), events[i])
		if i+1 == run.checkpointAt {
			require.NoError(t, de.checkpointer.Checkpoint(t.Context()))
		}
	}
	<-src.tracker.Idle()
	close(src.in)
	wait()

	alerts := map[string]string{}
	for _, p := range sink.payloads {
		var a struct {
			ID     string         `json:"id"`
			Event  map[string]any `json:"event"`
			Window *alertWindow   `json:"window"`
		}
		require.NoError(t, json.Unmarshal([]byte(p.Value), &a))
		require.NotEmpty(t, a.ID)
		content, err := json.Marshal([]any{a.Event, a.Window})
		require.NoError(t, err)
		addAlert(t, alerts, a.ID, string(content))
	}
	return alerts, src
}

func addAlert(t *testing.T, got map[string]string, id, content string) {
	t.Helper()
	if prev, ok := got[id]; ok {
		require.Equal(t, prev, content, "alert %s differs when delivered again", id)
	}
	got[id] = content
}

func mergeAlerts(t *testing.T, got, alerts map[string]string) {
	t.Helper()
	for id, a := range alerts {
		addAlert(t, got, id, a)
	}
}

func TestAtLeastOnce_WindowsSurviveCrashes(t *testing.T) {
	t.Parallel()
	events := windowTestEvents(800)
	want, _ := runWindowEngine(t, t.TempDir(), events, windowRun{crashAt: len(events)})
	require.Greater(t, len(want), 20, "fixture should produce alerts")

	const replayedAfterCrash = 60
	dir := t.TempDir()
	got := map[string]string{}
	from := 0
	for _, checkpointAt := range []int{1, 230, 231, 500, 720} {
		alerts, src := runWindowEngine(t, dir, events, windowRun{
			from:         from,
			checkpointAt: checkpointAt,
			crashAt:      min(checkpointAt+replayedAfterCrash, len(events)),
		})
		require.Equal(t, []int64{int64(checkpointAt)}, src.marked)
		mergeAlerts(t, got, alerts)
		from = checkpointAt
	}
	alerts, _ := runWindowEngine(t, dir, events, windowRun{from: from, crashAt: len(events)})
	mergeAlerts(t, got, alerts)
	assert.Equal(t, want, got)
}

func TestCheckpointer_AwaitsWindowOutputs(t *testing.T) {
	t.Parallel()
	c, db, _ := newTestCheckpointer(t, t.TempDir(), time.Hour)
	defer db.Close() //nolint:errcheck
	aw := newAggWindow(&engineRule{id: 3, timespan: time.Second, slide: time.Second})
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	aw.window = connector.NewWindow(time.Second, time.Second, connector.WindowOpts[event]{
		GroupKey:    func(event) (string, bool) { return "g", true },
		EventTime:   func(e event) time.Time { return base.Add(time.Duration(e.seq) * time.Second) },
		IdleTimeout: time.Hour,
		Tracker:     aw.tracker,
		KeepOnClose: true,
		Snapshots:   true,
	})
	c.windows = []*aggWindow{aw}
	src := &fakePausable{offsets: map[connector.TopicPartition]int64{tp0: 2}}
	go c.run(src)
	defer c.halt()

	aw.window.In() <- event{seq: 0, data: map[string]any{}}
	aw.window.In() <- event{seq: 5, data: map[string]any{}}
	out := (<-aw.window.Out()).(connector.WindowOutput[event]) //nolint:forcetypeassert
	require.NotNil(t, out.Handle)

	before := db.Committed()
	require.ErrorIs(t, c.Checkpoint(t.Context()), context.DeadlineExceeded)
	assert.Equal(t, before, db.Committed())
	assert.Empty(t, src.marked)

	out.Handle.Done()
	require.NoError(t, c.Checkpoint(t.Context()))
	assert.Greater(t, db.Committed(), before)
	assert.Len(t, src.marked, 1)
	close(aw.window.In())
}

func TestCheckpointer_WritesPendingSnapshots(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	c, db, _ := newTestCheckpointer(t, dir, time.Hour)
	rule := &engineRule{id: 3, timespan: time.Hour, slide: time.Hour}
	newWin := func() *aggWindow {
		aw := newAggWindow(rule)
		aw.window = connector.NewWindow(time.Hour, time.Hour, connector.WindowOpts[event]{
			GroupKey: func(event) (string, bool) { return "g", true },
			Tracker:  aw.tracker, KeepOnClose: true, Snapshots: true,
		})
		return aw
	}
	ok := newWin()
	c.windows = []*aggWindow{ok}
	src := &fakePausable{offsets: map[connector.TopicPartition]int64{tp0: 1}}
	go c.run(src)
	defer c.halt()

	ok.window.In() <- event{data: map[string]any{"n": 1.0}}
	require.Eventually(t, func() bool {
		snap, err := ok.window.Snapshot(t.Context())
		require.NoError(t, err)
		if len(snap.Added) > 0 {
			c.pending = append(c.pending, windowSnap{aw: ok, snap: snap})
		}
		return len(c.pending) > 0
	}, time.Second, time.Millisecond)
	require.NoError(t, c.Checkpoint(t.Context()))
	close(ok.window.In())
	c.halt()
	require.NoError(t, db.Close())

	db2, err := state.Open(state.Options{Dir: dir, ManualCommit: true})
	require.NoError(t, err)
	defer db2.Close() //nolint:errcheck
	de := &DetectionEngine{state: db2}
	st, err := de.loadWindow(rule)
	require.NoError(t, err)
	require.NotNil(t, st)
	require.Len(t, st.Chunks, 1)
	assert.Equal(t, map[string]any{"n": 1.0}, st.Chunks[0].Groups[0].Elems[0].Elem.data)
}

const busyHostRule = `
title: Busy host
id: 7
description: Busy host.
status: experimental
level: high
type: aggregation
alert: false
detection:
  match: event.kind == "x"
  group_by: [host]
  aggregation: len(events) >= 3
  projections:
    host: events[0].host
    first: events[0].n
    last: events[len(events)-1].n
  timespan: 10s
  slide: 5s
  event_time:
    field: ts
    layout: 2006-01-02T15:04:05.999999999Z07:00
    allowed_lateness: 2s
`

const taggedHostRule = `
title: Tagged host
id: 9
description: Tagged host.
status: experimental
level: info
type: event
alert: false
detection:
  match: event.kind == "y"
`

const taggedBusyHostRule = `
title: Tagged host busy
id: 8
description: A tagged host was busy.
status: experimental
level: high
type: composite
detection:
  parts:
    - name: tag
      rule: 9
      group_by: [host]
    - name: busy
      rule: 7
      group_by: [host]
  timespan: 2m
  ordered: false
`

func taggedWindowEvents() []string {
	var events []string
	for i, e := range windowTestEvents(800) {
		if i%20 == 0 {
			for h := range 5 {
				events = append(events, fmt.Sprintf(`{"kind":"y","host":"h%d"}`, h))
			}
		}
		events = append(events, e)
	}
	return events
}

type compositeAlert struct {
	id   string
	busy string
	full string
}

func runCompositeOverWindow(t *testing.T, stateDir string, events []string, run windowRun) []compositeAlert {
	t.Helper()
	rulesDir := t.TempDir()
	for name, r := range map[string]string{"busy": busyHostRule, "tag": taggedHostRule, "comp": taggedBusyHostRule} {
		require.NoError(t, os.WriteFile(filepath.Join(rulesDir, name+".yaml"), []byte(r), 0o600))
	}
	rules, _, err := ruleset.LoadRules(rulesDir)
	require.NoError(t, err)
	cfg := config.NewTestConfig("", nil)
	cfg.Delivery = config.DeliveryAtLeastOnce
	cfg.State.Directory = stateDir
	cfg.State.InMemory = false
	cfg.Outputs = []config.OutputConfig{{Type: config.OutputTest, Events: []config.EventType{config.EventTypeAlerts}}}
	de, err := NewDetectionEngine(cfg, rules, "")
	require.NoError(t, err)
	de.checkpointer = newCheckpointer(de.state, "g", time.Hour, 5*time.Second, de.Logger.Logger, de.metrics)

	src := newPausableChan()
	sink := newAckSink()
	wait := startEngine(t, de, src, sink)
	for i := run.from; i < run.crashAt; i++ {
		src.send(int64(i), events[i])
		if i+1 == run.checkpointAt {
			require.NoError(t, de.checkpointer.Checkpoint(t.Context()))
		}
	}
	<-src.tracker.Idle()
	close(src.in)
	wait()

	alerts := make([]compositeAlert, 0, len(sink.payloads))
	for _, p := range sink.payloads {
		var a struct {
			ID    string           `json:"id"`
			Rule  struct{ ID int } `json:"rule"`
			Event map[string]any   `json:"event"`
		}
		require.NoError(t, json.Unmarshal([]byte(p.Value), &a))
		require.Equal(t, 8, a.Rule.ID)
		busy, err := json.Marshal(a.Event["busy"].(map[string]any)["data"]) //nolint:forcetypeassert
		require.NoError(t, err)
		full, err := json.Marshal(a.Event)
		require.NoError(t, err)
		alerts = append(alerts, compositeAlert{id: a.ID, busy: string(busy), full: string(full)})
	}
	return alerts
}

func TestCompositeOverWindow_DistinctAlertIDs(t *testing.T) {
	t.Parallel()
	events := taggedWindowEvents()
	alerts := runCompositeOverWindow(t, t.TempDir(), events, windowRun{crashAt: len(events)})
	require.NotEmpty(t, alerts)

	byID := map[string]string{}
	collisions := 0
	for _, a := range alerts {
		if prev, ok := byID[a.id]; ok && prev != a.full {
			collisions++
		}
		byID[a.id] = a.full
	}
	assert.Zero(t, collisions, "different alerts share an ID (%d alerts, %d distinct IDs)", len(alerts), len(byID))
}

func TestCompositeOverWindow_IDsStableAcrossRestart(t *testing.T) {
	t.Parallel()
	events := taggedWindowEvents()
	dir := t.TempDir()
	const cut = 400
	first := runCompositeOverWindow(t, dir, events, windowRun{checkpointAt: cut, crashAt: cut})
	second := runCompositeOverWindow(t, dir, events, windowRun{from: cut, crashAt: len(events)})

	busyByID := map[string]string{}
	for _, a := range first {
		busyByID[a.id] = a.busy
	}
	reused := 0
	for _, a := range second {
		if prev, ok := busyByID[a.id]; ok && prev != a.busy {
			reused++
			if reused == 1 {
				t.Logf("ID %s: first run %s, second run %s", a.id, prev, a.busy)
			}
		}
	}
	assert.Zero(t, reused, "IDs from the first run were reused for different windows after the restart")
}

func TestCheckpointer_KeepsWindowOutputStateAfterCrash(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	c, db, _ := newTestCheckpointer(t, dir, time.Hour)
	rule := &engineRule{id: 3, timespan: time.Second, slide: time.Second}
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	newOpts := func() connector.WindowOpts[event] {
		return connector.WindowOpts[event]{
			GroupKey:    func(event) (string, bool) { return "g", true },
			EventTime:   func(e event) time.Time { return base.Add(time.Duration(e.seq) * time.Second) },
			IdleTimeout: time.Hour,
		}
	}
	aw := newAggWindow(rule)
	opts := newOpts()
	opts.Tracker, opts.KeepOnClose, opts.Snapshots = aw.tracker, true, true
	aw.window = connector.NewWindow(time.Second, time.Second, opts)
	c.windows = []*aggWindow{aw}
	go c.run(&fakePausable{offsets: map[connector.TopicPartition]int64{tp0: 2}})

	aw.window.In() <- event{seq: 0, data: map[string]any{"n": 0.0}}
	aw.window.In() <- event{seq: 5, data: map[string]any{"n": 5.0}}
	out := (<-aw.window.Out()).(connector.WindowOutput[event]) //nolint:forcetypeassert
	require.Equal(t, base, out.Start.UTC())

	checkpointed := make(chan error, 1)
	go func() { checkpointed <- c.Checkpoint(t.Context()) }()

	time.Sleep(50 * time.Millisecond)
	require.NoError(t, db.Risk().UpdateContributions("host", "g", func(e *[]state.RiskContribution) time.Duration {
		*e = append(*e, state.RiskContribution{RuleID: 3, Score: 10})
		return time.Hour
	}))
	out.Handle.Done()
	require.NoError(t, <-checkpointed)

	close(aw.window.In())
	c.halt()
	require.NoError(t, db.Close())

	db2, err := state.Open(state.Options{Dir: dir, ManualCommit: true})
	require.NoError(t, err)
	defer db2.Close() //nolint:errcheck

	contribs, err := db2.Risk().Contributions("host", "g")
	require.NoError(t, err)

	st, err := (&DetectionEngine{state: db2}).loadWindow(rule)
	require.NoError(t, err)
	require.NotNil(t, st)
	opts = newOpts()
	opts.Restore = st
	restored := connector.NewWindow(time.Second, time.Second, opts)
	close(restored.In())
	reEmitted := false
	for o := range restored.Out() {
		if o.(connector.WindowOutput[event]).Start.UTC().Equal(base) { //nolint:forcetypeassert
			reEmitted = true
		}
	}
	assert.True(t, len(contribs) == 1 || reEmitted,
		"the output's state change is gone (%d contributions) and the window will not emit it again", len(contribs))
}
