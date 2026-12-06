package connector

import (
	"cmp"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/3vsms/inobi/internal/ack"
)

type snapshotStore struct {
	meta   WindowMeta
	chunks map[WindowChunkRef]WindowChunk[testEvent]
}

func (s *snapshotStore) apply(snap WindowSnapshot[testEvent]) {
	if s.chunks == nil {
		s.chunks = map[WindowChunkRef]WindowChunk[testEvent]{}
	}
	s.meta = snap.Meta
	for _, c := range snap.Added {
		c.Groups = slices.Clone(c.Groups)
		for i := range c.Groups {
			c.Groups[i].Elems = slices.Clone(c.Groups[i].Elems)
		}
		s.chunks[WindowChunkRef{c.Pane, c.Chunk}] = c
	}
	for _, d := range snap.Dropped {
		for i := range d.Chunks {
			delete(s.chunks, WindowChunkRef{d.Pane, i})
		}
	}
}

func (s *snapshotStore) state() *WindowState[testEvent] {
	st := &WindowState[testEvent]{Meta: s.meta}
	for _, c := range s.chunks {
		st.Chunks = append(st.Chunks, c)
	}
	slices.SortFunc(st.Chunks, func(a, b WindowChunk[testEvent]) int {
		return cmp.Or(cmp.Compare(a.Pane, b.Pane), cmp.Compare(a.Chunk, b.Chunk))
	})
	return st
}

func outputs(ws []WindowOutput[testEvent]) []string {
	var out []string
	for _, w := range ws {
		keys := make([]string, 0, len(w.Groups))
		for k := range w.Groups {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			out = append(out, fmt.Sprintf("%s..%s %s %v", w.Start.Format(time.RFC3339), w.End.Format(time.RFC3339),
				k, ids(w.Groups[k])))
		}
	}
	return out
}

func snapshotEvents(n int, seed uint64) []testEvent {
	rng := rand.New(rand.NewPCG(seed, 1)) //nolint:gosec
	events := make([]testEvent, n)
	for i := range events {
		off := time.Duration(i)*200*time.Millisecond - time.Duration(rng.IntN(5000))*time.Millisecond
		events[i] = testEvent{id: i, ts: base.Add(off), group: []string{"a", "b", "c"}[rng.IntN(3)]}
	}
	return events
}

func snapshotOpts() WindowOpts[testEvent] {
	o := etOpts(3 * time.Second)
	o.IdleTimeout = time.Hour
	o.KeepOnClose = true
	o.Snapshots = true
	return o
}

const (
	snapshotWindowSize  = 10 * time.Second
	snapshotWindowSlide = 5 * time.Second
	lostInCrash         = 40
)

type crashingWindow struct {
	events     []testEvent
	chunkElems int
	store      snapshotStore
	restorable bool
	next       int
	delivered  []WindowOutput[testEvent]
}

func (c *crashingWindow) open(o WindowOpts[testEvent]) *Window[testEvent] {
	o.chunkElems = c.chunkElems
	if c.restorable {
		o.Restore = c.store.state()
	}
	return NewWindow(snapshotWindowSize, snapshotWindowSlide, o)
}

func (c *crashingWindow) snapshotThenCrash(t *testing.T, at int) {
	t.Helper()
	at = min(at, len(c.events))
	o := snapshotOpts()
	var admitted atomic.Int64
	o.Admit = func(e testEvent) testEvent { admitted.Add(1); return e }
	o.Tracker = ack.NewTracker("w", nil)
	w := c.open(o)
	outputs := make(chan []WindowOutput[testEvent], 1)
	go func() {
		var got []WindowOutput[testEvent]
		for raw := range w.Out() {
			got = append(got, raw.(WindowOutput[testEvent])) //nolint:forcetypeassert
		}
		outputs <- got
	}()

	for _, e := range c.events[c.next:at] {
		w.In() <- e
	}
	require.Eventually(t, func() bool { return admitted.Load() == int64(at-c.next) }, 5*time.Second, time.Millisecond)
	snap, err := w.Snapshot(t.Context())
	require.NoError(t, err)
	c.store.apply(snap)
	c.restorable = true
	for _, e := range c.events[at:min(at+lostInCrash, len(c.events))] {
		w.In() <- e
	}
	close(w.In())

	got := <-outputs
	require.GreaterOrEqual(t, int64(len(got)), snap.Emitted)
	for _, out := range got[:snap.Emitted] {
		assert.NotNil(t, out.Handle)
	}
	c.delivered = append(c.delivered, got[:snap.Emitted]...)
	c.next = at
}

func (c *crashingWindow) finish(t *testing.T) []WindowOutput[testEvent] {
	t.Helper()
	o := snapshotOpts()
	o.KeepOnClose = false
	w := c.open(o)
	go func() {
		for _, e := range c.events[c.next:] {
			w.In() <- e
		}
		close(w.In())
	}()
	return append(c.delivered, collectWindows(t, w.Out())...)
}

func TestWindowSnapshotRestore(t *testing.T) {
	t.Parallel()
	events := snapshotEvents(600, 7)
	uncrashed := NewWindow(snapshotWindowSize, snapshotWindowSlide, etOpts(3*time.Second))
	go func() {
		for _, e := range events {
			uncrashed.In() <- e
		}
		close(uncrashed.In())
	}()
	want := outputs(collectWindows(t, uncrashed.Out()))
	require.NotEmpty(t, want)

	for _, crashAt := range []int{0, 1, 77, 250, 599} {
		for _, chunkElems := range []int{0, 1, 4} {
			t.Run(fmt.Sprintf("crash=%d/chunk=%d", crashAt, chunkElems), func(t *testing.T) {
				t.Parallel()
				w := &crashingWindow{events: events, chunkElems: chunkElems}
				for _, at := range []int{crashAt / 2, crashAt, crashAt + 100} {
					w.snapshotThenCrash(t, at)
				}
				assert.Equal(t, want, outputs(w.finish(t)))
			})
		}
	}
}

func TestWindowSnapshotAfterClose(t *testing.T) {
	t.Parallel()
	w := NewWindow(10*time.Second, 5*time.Second, snapshotOpts())
	w.In() <- ev(1, 1)
	close(w.In())
	assert.Empty(t, collectWindows(t, w.Out()), "kept, not emitted")
	snap, err := w.Snapshot(t.Context())
	require.NoError(t, err)
	require.Len(t, snap.Added, 1)
	require.Len(t, snap.Added[0].Groups, 1)
	assert.Equal(t, 1, snap.Added[0].Groups[0].Elems[0].Elem.id)
	assert.Equal(t, "UTC", snap.Meta.Zone)
	snap, err = w.Snapshot(t.Context())
	require.NoError(t, err)
	assert.Empty(t, snap.Added, "nothing changed since")
}

func TestWindowIdlesOnlyWhileInputQuiet(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var quiet atomic.Bool
		o := etOpts(0)
		o.IdleTimeout = 5 * time.Millisecond
		o.InputQuiet = quiet.Load
		w := NewWindow(time.Second, time.Second, o)
		w.In() <- ev(1, 0)

		time.Sleep(time.Minute)
		synctest.Wait()
		select {
		case out := <-w.Out():
			t.Fatalf("emitted while the input was not quiet: %v", out)
		default:
		}

		quiet.Store(true)
		time.Sleep(o.IdleTimeout)
		synctest.Wait()
		select {
		case out := <-w.Out():
			requireIDs(t, "idle window", out.(WindowOutput[testEvent]), []int{1}) //nolint:forcetypeassert
		default:
			t.Fatal("not emitted once the input was quiet")
		}
		close(w.In())
	})
}

func TestRestoreZone(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC).UnixNano()
	localName, localOff := time.Unix(0, at).In(time.Local).Zone()
	wantLocal := time.Local
	if localName == "UTC" && localOff == 0 {
		wantLocal = time.UTC
	}
	tests := []struct {
		name string
		meta WindowMeta
		want *time.Location
	}{
		{"UTC", WindowMeta{Zone: "UTC"}, time.UTC},
		{"unknown", WindowMeta{}, time.Local},
		{"local", WindowMeta{MaxET: at, Zone: localName, ZoneOff: localOff}, wantLocal},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, restoreZone(tt.meta))
		})
	}
	fixed := restoreZone(WindowMeta{MaxET: at, Zone: "XYZ", ZoneOff: 5*3600 + 1})
	name, off := time.Unix(0, at).In(fixed).Zone()
	assert.Equal(t, "XYZ", name)
	assert.Equal(t, 5*3600+1, off)
}

func TestWindowReleasesDroppedPanes(t *testing.T) {
	t.Parallel()
	o := etOpts(0)
	o.Snapshots = true
	o.KeepOnClose = true
	w := NewWindow(10*time.Second, 10*time.Second, o)
	w.In() <- ev(1, 1)
	w.In() <- ev(2, 2)
	w.In() <- ev(3, 25)
	requireIDs(t, "first window", (<-w.Out()).(WindowOutput[testEvent]), []int{1, 2}) //nolint:forcetypeassert
	close(w.In())
	<-w.done
	held := 0
	for _, g := range w.changed {
		held += len(g.elems)
	}
	assert.Equal(t, 1, held, "only the open window's element")
}

func TestWindowRechecksBusyInputSooner(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var quiet atomic.Bool
		o := etOpts(0)
		o.IdleTimeout = time.Minute
		o.InputQuiet = quiet.Load
		w := NewWindow(time.Second, time.Second, o)
		emitted := func() bool {
			synctest.Wait()
			select {
			case <-w.Out():
				return true
			default:
				return false
			}
		}
		w.In() <- ev(1, 0)
		time.Sleep(o.IdleTimeout)
		require.False(t, emitted())

		quiet.Store(true)
		time.Sleep(busyRecheck)
		require.True(t, emitted(), "checked again after busyRecheck, not after another idle timeout")
		quiet.Store(false)
		w.In() <- ev(2, 5000)
		time.Sleep(o.IdleTimeout)
		require.False(t, emitted())
		quiet.Store(true)
		w.In() <- ev(3, 5000)
		time.Sleep(o.IdleTimeout - 2*busyRecheck)
		require.False(t, emitted(), "no idle advance before the idle timeout after an event")
		time.Sleep(2 * busyRecheck)
		require.True(t, emitted())
		close(w.In())
	})
}
