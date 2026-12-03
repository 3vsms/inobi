package connector

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type testEvent struct {
	id    int
	ts    time.Time
	group string
}

var base = time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)

func testExtractor(e testEvent) time.Time { return e.ts }

func testGroupKey(e testEvent) (string, bool) { return e.group, e.group != "skip" }

func etOpts(lateness time.Duration) WindowOpts[testEvent] {
	return WindowOpts[testEvent]{
		GroupKey:        testGroupKey,
		EventTime:       testExtractor,
		AllowedLateness: lateness,
	}
}

func ev(id int, offsetSeconds int) testEvent {
	return testEvent{id: id, ts: base.Add(time.Duration(offsetSeconds) * time.Second)}
}

func collectWindows(t *testing.T, out <-chan any) []WindowOutput[testEvent] {
	t.Helper()
	var windows []WindowOutput[testEvent]
	for raw := range out {
		w, ok := raw.(WindowOutput[testEvent])
		require.True(t, ok, "unexpected output type: %T", raw)
		windows = append(windows, w)
	}
	return windows
}

func ids(events []testEvent) []int {
	out := make([]int, len(events))
	for i, e := range events {
		out[i] = e.id
	}
	return out
}

func requireIDs(t *testing.T, label string, w WindowOutput[testEvent], want []int) {
	t.Helper()
	assert.Equal(t, want, ids(w.Groups[""]), label)
}

func allIDs(windows []WindowOutput[testEvent]) map[int]bool {
	seen := map[int]bool{}
	for _, w := range windows {
		for _, g := range w.Groups {
			for _, e := range g {
				seen[e.id] = true
			}
		}
	}
	return seen
}

func TestWindow(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name         string
		windowSize   time.Duration
		slide        time.Duration
		lateness     time.Duration
		events       []testEvent
		exactWindows int
		minWindows   int
		wantIDs      [][]int
		wantStarts   []int // window start offsets in seconds
	}{
		{
			name:         "basic emission",
			windowSize:   10 * time.Second,
			slide:        5 * time.Second,
			events:       []testEvent{ev(1, 1), ev(2, 3), ev(3, 11)},
			exactWindows: 3,
			wantIDs:      [][]int{{1, 2}, {3}, {3}},
			wantStarts:   []int{0, 5, 10},
		},
		{
			name:         "start is inclusive, end exclusive",
			windowSize:   10 * time.Second,
			slide:        10 * time.Second,
			events:       []testEvent{ev(1, 0), ev(2, 9), ev(3, 10)},
			exactWindows: 2,
			wantIDs:      [][]int{{1, 2}, {3}},
			wantStarts:   []int{0, 10},
		},
		{
			name:         "slide not dividing the window",
			windowSize:   10 * time.Second,
			slide:        4 * time.Second,
			events:       []testEvent{ev(1, 1), ev(2, 5), ev(3, 9), ev(4, 11)},
			exactWindows: 3,
			wantIDs:      [][]int{{1, 2, 3}, {2, 3, 4}, {3, 4}},
			wantStarts:   []int{0, 4, 8},
		},
		{
			name:         "gap skips empty windows",
			windowSize:   time.Minute,
			slide:        time.Second,
			events:       []testEvent{ev(1, 0), ev(2, 365*24*3600)},
			exactWindows: 61,
		},
		{
			name:       "multiple windows closed",
			windowSize: 10 * time.Second,
			slide:      5 * time.Second,
			events:     []testEvent{ev(1, 1), ev(2, 3), ev(3, 7), ev(4, 21)},
			minWindows: 4,
			wantIDs:    [][]int{{1, 2, 3}, {3}},
		},
		{
			name:         "late event discarded",
			windowSize:   10 * time.Second,
			slide:        10 * time.Second,
			events:       []testEvent{ev(1, 1), ev(2, 11), ev(3, 5)},
			exactWindows: 2,
			wantIDs:      [][]int{{1}, {2}},
		},
		{
			name:       "allowed lateness",
			windowSize: 10 * time.Second,
			slide:      10 * time.Second,
			lateness:   3 * time.Second,
			events:     []testEvent{ev(1, 1), ev(2, 11), ev(3, 6), ev(4, 9), ev(5, 14)},
			minWindows: 1,
			wantIDs:    [][]int{{1, 4}},
		},
		{
			name:       "out of order",
			windowSize: 10 * time.Second,
			slide:      10 * time.Second,
			lateness:   5 * time.Second,
			events:     []testEvent{ev(1, 8), ev(2, 3), ev(3, 6), ev(4, 1), ev(5, 16)},
			minWindows: 1,
			wantIDs:    [][]int{{2, 3, 1}},
		},
		{
			name:       "flush on close",
			windowSize: 10 * time.Second,
			slide:      5 * time.Second,
			events:     []testEvent{ev(1, 1), ev(2, 3)},
			minWindows: 1,
			wantIDs:    [][]int{{1, 2}},
		},
		{
			name:       "overlapping windows",
			windowSize: 10 * time.Second,
			slide:      2 * time.Second,
			events:     []testEvent{ev(1, 5), ev(2, 13)},
			minWindows: 2,
			wantIDs:    [][]int{{1, 2}, {2}},
		},
		{
			name:         "empty window not emitted",
			windowSize:   5 * time.Second,
			slide:        5 * time.Second,
			events:       []testEvent{ev(1, 1), ev(2, 16)},
			exactWindows: 2,
			wantIDs:      [][]int{{1}, {2}},
		},
		{
			name:       "historical replay",
			windowSize: 10 * time.Minute,
			slide:      5 * time.Minute,
			events: []testEvent{
				ev(1, 0), ev(2, 300), ev(3, 600), ev(4, 900),
				ev(5, 1200), ev(6, 1500), ev(7, 1800), ev(8, 2100),
				ev(9, 2400), ev(10, 2700), ev(11, 3000), ev(12, 3300),
			},
			minWindows: 5,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			w := NewWindow(tt.windowSize, tt.slide, etOpts(tt.lateness))

			go func() {
				for _, e := range tt.events {
					w.In() <- e
				}
				close(w.in)
			}()

			windows := collectWindows(t, w.Out())

			if tt.exactWindows > 0 {
				require.Len(t, windows, tt.exactWindows)
			}
			if tt.minWindows > 0 {
				require.GreaterOrEqual(t, len(windows), tt.minWindows)
			}
			for i, wantIDs := range tt.wantIDs {
				requireIDs(t, fmt.Sprintf("window[%d]", i), windows[i], wantIDs)
			}
			for i, start := range tt.wantStarts {
				assert.Equal(t, base.Add(time.Duration(start)*time.Second), windows[i].Start, "window[%d] start", i)
				assert.Equal(t, windows[i].Start.Add(tt.windowSize), windows[i].End, "window[%d] end", i)
			}
		})
	}
}

func TestWindow_IdleTimeout(t *testing.T) {
	t.Parallel()
	opts := etOpts(0)
	opts.IdleTimeout = 100 * time.Millisecond
	w := NewWindow(10*time.Second, 10*time.Second, opts)

	sent := make(chan time.Time, 1)
	go func() {
		w.In() <- ev(1, 1)
		w.In() <- ev(2, 9)
		sent <- time.Now()
	}()

	select {
	case raw, ok := <-w.Out():
		require.True(t, ok, "output channel closed unexpectedly")
		window := raw.(WindowOutput[testEvent])
		requireIDs(t, "idle window", window, []int{1, 2})
		assert.GreaterOrEqual(t, time.Since(<-sent), 900*time.Millisecond,
			"window closed before enough idle time elapsed")
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for idle timeout emission")
	}

	close(w.in)
	for range w.Out() {
	}
}

func TestWindow_Groups(t *testing.T) {
	t.Parallel()
	opts := etOpts(0)
	opts.EventTime = func(e testEvent) time.Time {
		if e.id == 2 {
			return time.Time{}
		}
		return e.ts
	}
	w := NewWindow(10*time.Second, 10*time.Second, opts)
	go func() {
		for _, e := range []testEvent{
			{id: 1, ts: base.Add(time.Second), group: "a"},
			{id: 2, ts: base.Add(2 * time.Second), group: "a"}, // zero event time
			{id: 3, ts: base.Add(3 * time.Second), group: "b"},
			{id: 4, ts: base.Add(4 * time.Second), group: "skip"},
			{id: 5, ts: base.Add(5 * time.Second), group: "a"},
		} {
			w.In() <- e
		}
		close(w.In())
	}()
	windows := collectWindows(t, w.Out())
	require.Len(t, windows, 1)
	got := map[string][]int{}
	for k, g := range windows[0].Groups {
		got[k] = ids(g)
	}
	assert.Equal(t, map[string][]int{"a": {1, 5}, "b": {3}}, got)
}

func TestWindow_ProcessingTime(t *testing.T) {
	t.Parallel()
	const size, slide = 200 * time.Millisecond, 100 * time.Millisecond
	w := NewWindow(size, slide, WindowOpts[testEvent]{GroupKey: testGroupKey})
	start := time.Now()
	w.In() <- testEvent{id: 1}
	w.In() <- testEvent{id: 2}

	select {
	case raw := <-w.Out():
		win := raw.(WindowOutput[testEvent])
		requireIDs(t, "window", win, []int{1, 2})
		assert.Equal(t, size, win.End.Sub(win.Start))
		assert.Zero(t, win.Start.UnixNano()%int64(slide), "start aligned to the slide")
		assert.False(t, win.Start.After(start), "window holds the arrival time")
		assert.False(t, time.Now().Before(win.End), "emitted before the window end")
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for a processing-time window")
	}
	close(w.In())
	for range w.Out() {
	}
}

func TestWindow_Panics(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		size, slide time.Duration
		opts        WindowOpts[testEvent]
	}{
		{"missing group key", 10 * time.Second, 5 * time.Second, WindowOpts[testEvent]{}},
		{"slide larger than size", 5 * time.Second, 10 * time.Second, etOpts(0)},
		{"zero slide", 5 * time.Second, 0, etOpts(0)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Panics(t, func() { NewWindow(tt.size, tt.slide, tt.opts) })
		})
	}
}

func TestWindow_InputClosedImmediately(t *testing.T) {
	t.Parallel()
	w := NewWindow(10*time.Second, 5*time.Second, etOpts(0))

	close(w.in)

	windows := collectWindows(t, w.Out())
	assert.Empty(t, windows)
}

func TestWindow_OutOfOrderSortedAndStable(t *testing.T) {
	t.Parallel()
	opts := etOpts(5 * time.Second)
	opts.IdleTimeout = time.Hour
	w := NewWindow(10*time.Second, 10*time.Second, opts)
	go func() {
		for _, e := range []testEvent{ev(1, 3), ev(2, 6), ev(3, 1), ev(4, 3), ev(5, 6), ev(6, 2)} {
			w.In() <- e
		}
		close(w.In())
	}()
	windows := collectWindows(t, w.Out())
	require.Len(t, windows, 1)
	requireIDs(t, "window", windows[0], []int{3, 6, 1, 4, 2, 5})
}

func TestWindow_IdleDuringBacklog(t *testing.T) {
	t.Parallel()
	opts := etOpts(time.Second)
	opts.IdleTimeout = 20 * time.Millisecond
	w := NewWindow(10*time.Second, 10*time.Second, opts)
	go func() {
		w.In() <- ev(1, 1)
		w.In() <- ev(2, 2)
		time.Sleep(200 * time.Millisecond) // several idle ticks
		w.In() <- ev(3, 3)
		w.In() <- ev(4, 4)
		close(w.In())
	}()
	windows := collectWindows(t, w.Out())
	require.Len(t, windows, 1)
	requireIDs(t, "window", windows[0], []int{1, 2, 3, 4})
}

func TestWindow_IdleWatermarkMonotonic(t *testing.T) {
	t.Parallel()
	future := time.Now().Add(time.Hour).Truncate(time.Minute)
	at := func(id, sec int) testEvent {
		return testEvent{id: id, ts: future.Add(time.Duration(sec) * time.Second)}
	}
	opts := etOpts(time.Second)
	opts.IdleTimeout = 20 * time.Millisecond
	w := NewWindow(time.Minute, time.Minute, opts)
	go func() {
		w.In() <- at(1, 10)
		w.In() <- at(2, 20)
		time.Sleep(100 * time.Millisecond) // idle ticks
		w.In() <- at(3, 5)                 // 15s behind max, lateness 1s: late
		w.In() <- at(4, 30)
		close(w.In())
	}()
	windows := collectWindows(t, w.Out())
	require.Len(t, windows, 1)
	requireIDs(t, "window", windows[0], []int{1, 2, 4})
}

func TestWindow_IdleOutageBacklog(t *testing.T) {
	t.Parallel()
	const m = 20 * time.Millisecond
	at := func(id int) testEvent {
		return testEvent{id: id, ts: base.Add(time.Duration(id) * m)}
	}
	var late atomic.Int32
	opts := etOpts(0)
	opts.IdleTimeout = m
	opts.OnLate = func(testEvent) { late.Add(1) }
	w := NewWindow(10*m, m, opts)
	go func() {
		for id := 0; id <= 2; id++ {
			w.In() <- at(id)
		}
		time.Sleep(30 * m)
		for id := 3; id <= 29; id++ {
			w.In() <- at(id) // backlog from the outage
		}
		close(w.In())
	}()
	seen := allIDs(collectWindows(t, w.Out()))
	var lost []int
	for id := 0; id <= 29; id++ {
		if !seen[id] {
			lost = append(lost, id)
		}
	}
	for id := 0; id <= 2; id++ {
		assert.True(t, seen[id], "event %d before the outage was lost", id)
	}
	assert.Equal(t, []int{3, 4, 5, 6, 7, 8, 9, 10, 11}, lost)
	assert.Equal(t, len(lost), int(late.Load()), "every lost event is reported as late")
	for id := 12; id <= 29; id++ {
		assert.True(t, seen[id], "backlog event %d was dropped", id)
	}
}
