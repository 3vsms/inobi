package connector

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/3vsms/inobi/internal/ack"
	"github.com/3vsms/inobi/internal/streams"
)

// WindowOpts configures the Window operator.
type WindowOpts[T any] struct {
	// GroupKey returns the group of an element. Elements for which it returns
	// false are discarded.
	GroupKey func(T) (string, bool)

	// EventTime extracts the event time from an element. Elements for which
	// this returns zero time are discarded. If nil, the window uses processing
	// time: the arrival time is the event time and the watermark follows the
	// wall clock.
	EventTime func(T) time.Time

	// AllowedLateness is the tolerance for out-of-order events. The watermark
	// is max(event_time) - AllowedLateness, and events before it are
	// discarded. Event time only.
	AllowedLateness time.Duration

	// IdleTimeout is how long the input must be silent before the window
	// starts advancing the watermark on its own, and how often it re-checks
	// while the silence lasts. On each check the watermark assumes event time
	// kept pace with the wall clock since the last arrival:
	// max(event_time) + (now - last_arrival) - AllowedLateness, capped at the
	// end of the last window holding buffered events. The cap lets quiet
	// windows close on time without advancing through an input outage and
	// discarding the backlog that arrives afterwards. The watermark never
	// moves backwards. Defaults to the slide if zero. Event time only.
	IdleTimeout time.Duration

	// OnLate, if set, is called for each element discarded because its event
	// time is before the watermark.
	OnLate func(T)

	// Snapshots enables Snapshot: the window keeps track of its changes.
	Snapshots bool

	// Admit, if set, is called by the window on each element it receives,
	// before anything else, and returns the element to use. Once it was
	// called, a Snapshot includes the element.
	Admit func(T) T

	// Tracker, if set, tracks the outputs: each carries a handle, tracked
	// at the output's number, counting from 0. See WindowSnapshot.Emitted.
	Tracker *ack.Tracker

	// Restore, if set, is the state to start from: the snapshots taken so
	// far, merged.
	Restore *WindowState[T]

	// KeepOnClose keeps open windows when the input closes, rather than
	// emitting them: for a window whose state is restored on restart.
	KeepOnClose bool

	// InputQuiet, if set, reports whether the input has nothing more to
	// read. The watermark then advances by idleness only while it does:
	// not while the input is being restarted or rebalanced, or has a
	// backlog. Event time only.
	InputQuiet func() bool

	chunkElems int // test hook: elements per chunk, maxChunkElems if 0
}

type WindowOutput[T any] struct {
	Groups map[string][]T
	Start  time.Time
	End    time.Time
	Handle *ack.Handle
}

// Timed is an element with its event time, in Unix nanoseconds.
type Timed[T any] struct {
	Elem T
	Time int64
}

type pane[T any] struct {
	idx     int64
	groups  map[string]*group[T]
	chunks  int // chunks in snapshots
	dropped bool
}

// group is appended to in arrival order, and read sorted by event time.
// Without snapshots, it is sorted in place. Snapshots hold views of elems, so
// with them, a sorted copy is kept until the group grows.
type group[T any] struct {
	elems    []Timed[T]
	unsorted bool
	sorted   []Timed[T] // sorted copy of elems, if unsorted and snapshots are on
	pane     *pane[T]
	key      string
	saved    int  // elements in snapshots
	listed   bool // in the window's changed groups
}

func (g *group[T]) add(e Timed[T]) {
	if n := len(g.elems); n > 0 && e.Time < g.elems[n-1].Time {
		g.unsorted = true
	}
	g.elems = append(g.elems, e)
}

func (g *group[T]) inOrder(snapshots bool) []Timed[T] {
	if !g.unsorted {
		return g.elems
	}
	byTime := func(a, b Timed[T]) int { return cmp.Compare(a.Time, b.Time) }
	if !snapshots {
		slices.SortStableFunc(g.elems, byTime)
		g.unsorted = false
		return g.elems
	}
	if len(g.sorted) != len(g.elems) {
		g.sorted = append(g.sorted[:0], g.elems...)
		slices.SortStableFunc(g.sorted, byTime)
	}
	return g.sorted
}

const maxChunkElems = 10_000
const busyRecheck = time.Second

// WindowMeta is a window's position.
type WindowMeta struct {
	Started   bool
	NextStart int64
	Watermark int64
	MaxET     int64
	Zone      string
	ZoneOff   int
}

// WindowChunk is elements added to a pane between two snapshots, by group.
// Chunk counts the pane's chunks from 0.
type WindowChunk[T any] struct {
	Pane   int64
	Chunk  int
	Groups []WindowGroup[T]
}

// WindowGroup is elements of a group.
type WindowGroup[T any] struct {
	Group string
	Elems []Timed[T]
}

// WindowChunkRef names chunks 0..Chunks-1 of a pane.
type WindowChunkRef struct {
	Pane   int64
	Chunks int
}

// WindowSnapshot is how a window changed since the previous snapshot.
type WindowSnapshot[T any] struct {
	Meta    WindowMeta
	Added   []WindowChunk[T]
	Dropped []WindowChunkRef
	Emitted int64
}

// WindowState is a window's state to restore: its meta and its chunks, in
// order for each pane.
type WindowState[T any] struct {
	Meta   WindowMeta
	Chunks []WindowChunk[T]
}

func (st *WindowState[T]) Len() int {
	n := 0
	for _, c := range st.Chunks {
		for _, g := range c.Groups {
			n += len(g.Elems)
		}
	}
	return n
}

var errSnapshotsOff = errors.New("window snapshots are not enabled")

// Window is a sliding window operator with watermark-driven emission. Each
// element is stored once, in the pane holding its event time; a window is the
// run of panes it covers. Windows start at multiples of the slide, and a
// window emits once the watermark reaches its end. Empty windows are not
// emitted. The output element type is WindowOutput[T].
type Window[T any] struct {
	size, slide, paneLen int64

	started     bool
	nextStart   int64 // start of the next window to emit
	watermark   int64
	maxET       int64
	lastArrival time.Time
	inputBusy   bool
	loc         *time.Location
	panes       []*pane[T] // non-empty panes, sorted by idx

	changed []*group[T]      // groups with elements not yet in a snapshot
	dropped []WindowChunkRef // chunks to drop with the next snapshot
	emitted int64

	in        chan any
	out       chan any
	snapshots chan snapshotRequest[T]
	done      chan struct{}

	opts WindowOpts[T]
}

var _ streams.Flow = (*Window[any])(nil)

// NewWindow returns a new Window operator.
//
// Panics if slide > size or GroupKey is nil.
func NewWindow[T any](size, slide time.Duration, opts WindowOpts[T]) *Window[T] {
	if slide <= 0 || slide > size {
		panic("slide must be positive and no larger than the window size")
	}
	if opts.GroupKey == nil {
		panic("GroupKey is required")
	}
	if opts.EventTime == nil {
		opts.AllowedLateness = 0
	}
	if opts.IdleTimeout <= 0 {
		opts.IdleTimeout = slide
	}
	if opts.chunkElems <= 0 {
		opts.chunkElems = maxChunkElems
	}
	w := &Window[T]{
		size:    int64(size),
		slide:   int64(slide),
		paneLen: gcd(int64(size), int64(slide)),
		in:      make(chan any, streams.BufferSize),
		out:     make(chan any, streams.BufferSize),
		done:    make(chan struct{}),
		opts:    opts,
	}
	if opts.Snapshots {
		w.snapshots = make(chan snapshotRequest[T])
	}
	if opts.Restore != nil {
		w.restore(opts.Restore)
		w.opts.Restore = nil
	}
	go w.stream()
	return w
}

func (w *Window[T]) In() chan<- any { return w.in }

func (w *Window[T]) Out() <-chan any { return w.out }

func (w *Window[T]) Via(flow streams.Flow) streams.Flow {
	go w.transmit(flow)
	return flow
}

func (w *Window[T]) To(sink streams.Sink) {
	w.transmit(sink)
	sink.AwaitCompletion()
}

func (w *Window[T]) transmit(inlet streams.Inlet) {
	for element := range w.out {
		inlet.In() <- element
	}
	close(inlet.In())
}

func (w *Window[T]) processingTime() bool { return w.opts.EventTime == nil }

func (w *Window[T]) stream() {
	defer close(w.out)
	defer close(w.done)
	timer := time.NewTimer(0)
	timer.Stop()
	defer timer.Stop()
	w.emitClosedWindows()
	w.schedule(timer)

	for {
		select {
		case elem, ok := <-w.in:
			if !ok {
				if !w.opts.KeepOnClose {
					w.flush()
				}
				return
			}
			e := elem.(T) //nolint:forcetypeassert
			if w.opts.Admit != nil {
				e = w.opts.Admit(e)
			}
			w.add(e)
		case <-timer.C:
			w.tick()
		case req := <-w.snapshots:
			req.reply <- w.snapshot()
			if req.release != nil {
				<-req.release
			}
			continue
		}
		w.emitClosedWindows()
		w.schedule(timer)
	}
}

// Snapshot returns how the window changed since the previous snapshot: it
// includes every element admitted before the call. It requires
// WindowOpts.Snapshots. Snapshots must not be taken concurrently.
func (w *Window[T]) Snapshot(ctx context.Context) (WindowSnapshot[T], error) {
	snap, _, err := w.request(ctx, false)
	return snap, err
}

func (w *Window[T]) Hold(ctx context.Context) (snap WindowSnapshot[T], release func(), err error) {
	return w.request(ctx, true)
}

type snapshotRequest[T any] struct {
	reply   chan WindowSnapshot[T]
	release chan struct{}
}

func (w *Window[T]) request(ctx context.Context, hold bool) (WindowSnapshot[T], func(), error) {
	noop := func() {}
	if !w.opts.Snapshots {
		return WindowSnapshot[T]{}, noop, errSnapshotsOff
	}
	req := snapshotRequest[T]{reply: make(chan WindowSnapshot[T], 1)}
	release := noop
	if hold {
		req.release = make(chan struct{})
		release = sync.OnceFunc(func() { close(req.release) })
	}
	select {
	case w.snapshots <- req:
		return <-req.reply, release, nil
	case <-w.done:
		return w.snapshot(), noop, nil
	case <-ctx.Done():
		return WindowSnapshot[T]{}, noop, ctx.Err()
	}
}

func (w *Window[T]) snapshot() WindowSnapshot[T] {
	snap := WindowSnapshot[T]{Meta: w.meta(), Dropped: w.dropped, Emitted: w.emitted}
	w.dropped = nil
	byPane := make(map[*pane[T]][]WindowGroup[T])
	for _, g := range w.changed {
		g.listed = false
		if g.pane.dropped || len(g.elems) == g.saved {
			continue
		}
		n := len(g.elems)
		byPane[g.pane] = append(byPane[g.pane], WindowGroup[T]{Group: g.key, Elems: g.elems[g.saved:n:n]})
		g.saved = n
	}
	clear(w.changed)
	w.changed = w.changed[:0]
	panes := make([]*pane[T], 0, len(byPane))
	for p := range byPane {
		panes = append(panes, p)
	}
	slices.SortFunc(panes, func(a, b *pane[T]) int { return cmp.Compare(a.idx, b.idx) })
	for _, p := range panes {
		var chunk WindowChunk[T]
		size := 0
		flush := func() {
			chunk.Pane, chunk.Chunk = p.idx, p.chunks
			p.chunks++
			snap.Added = append(snap.Added, chunk)
			chunk, size = WindowChunk[T]{}, 0
		}
		for _, g := range byPane[p] {
			for len(g.Elems) > 0 {
				n := min(len(g.Elems), w.opts.chunkElems-size)
				chunk.Groups = append(chunk.Groups, WindowGroup[T]{Group: g.Group, Elems: g.Elems[:n:n]})
				g.Elems = g.Elems[n:]
				if size += n; size == w.opts.chunkElems {
					flush()
				}
			}
		}
		if size > 0 {
			flush()
		}
	}
	return snap
}

func (w *Window[T]) meta() WindowMeta {
	m := WindowMeta{Started: w.started, NextStart: w.nextStart, Watermark: w.watermark, MaxET: w.maxET}
	if w.loc != nil {
		m.Zone, m.ZoneOff = time.Unix(0, w.maxET).In(w.loc).Zone()
	}
	return m
}

func (w *Window[T]) restore(st *WindowState[T]) {
	m := st.Meta
	w.started, w.nextStart, w.watermark, w.maxET = m.Started, m.NextStart, m.Watermark, m.MaxET
	if w.started {
		w.loc = restoreZone(m)
	}
	w.lastArrival = time.Now()
	for _, c := range st.Chunks {
		p := w.pane(c.Pane)
		p.chunks = max(p.chunks, c.Chunk+1)
		for _, cg := range c.Groups {
			g := p.group(cg.Group)
			for _, e := range cg.Elems {
				g.add(e)
			}
			g.saved = len(g.elems)
		}
	}
}

func restoreZone(m WindowMeta) *time.Location {
	name, off := time.Unix(0, m.MaxET).In(time.Local).Zone()
	switch {
	case m.Zone == "UTC" && m.ZoneOff == 0:
		return time.UTC
	case m.Zone == "" && m.ZoneOff == 0, name == m.Zone && off == m.ZoneOff:
		return time.Local
	default:
		return time.FixedZone(m.Zone, m.ZoneOff)
	}
}

func (w *Window[T]) pane(idx int64) *pane[T] {
	i, found := slices.BinarySearchFunc(w.panes, idx, func(p *pane[T], idx int64) int {
		return cmp.Compare(p.idx, idx)
	})
	if !found {
		w.panes = slices.Insert(w.panes, i, &pane[T]{idx: idx, groups: make(map[string]*group[T])})
	}
	return w.panes[i]
}

func (p *pane[T]) group(key string) *group[T] {
	g := p.groups[key]
	if g == nil {
		g = &group[T]{pane: p, key: key}
		p.groups[key] = g
	}
	return g
}

func (w *Window[T]) add(e T) {
	var t int64
	if w.processingTime() {
		now := time.Now()
		w.loc = now.Location()
		t = max(now.UnixNano(), w.maxET)
	} else {
		et := w.opts.EventTime(e)
		if et.IsZero() {
			return
		}
		w.loc = et.Location()
		t = et.UnixNano()
	}

	if !w.started {
		w.started = true
		w.maxET = t
		w.watermark = t - int64(w.opts.AllowedLateness)
		w.nextStart = floorDiv(w.watermark, w.slide) * w.slide
	} else if t < w.watermark {
		if w.opts.OnLate != nil {
			w.opts.OnLate(e)
		}
		return
	}

	key, ok := w.opts.GroupKey(e)
	if !ok {
		return
	}
	w.insert(key, Timed[T]{e, t})
	w.lastArrival = time.Now()
	w.inputBusy = false
	if t > w.maxET {
		w.maxET = t
		w.advanceWatermark(t - int64(w.opts.AllowedLateness))
	}
}

// tick advances the watermark without input.
func (w *Window[T]) tick() {
	if w.processingTime() {
		w.advanceWatermark(time.Now().UnixNano())
		return
	}
	w.inputBusy = w.opts.InputQuiet != nil && !w.opts.InputQuiet()
	if w.inputBusy {
		return
	}
	idle := int64(time.Since(w.lastArrival))
	w.advanceWatermark(min(w.maxET+idle-int64(w.opts.AllowedLateness), w.lastWindowEnd()))
}

// schedule arms the timer: in processing time for the end of the next window,
// in event time for the idle timeout.
func (w *Window[T]) schedule(timer *time.Timer) {
	switch {
	case !w.started:
	case !w.processingTime() && w.inputBusy:
		timer.Reset(min(w.opts.IdleTimeout, busyRecheck))
	case !w.processingTime():
		timer.Reset(w.opts.IdleTimeout)
	case len(w.panes) > 0:
		timer.Reset(time.Duration(w.nextStart + w.size - time.Now().UnixNano()))
	default:
		timer.Stop()
	}
}

func (w *Window[T]) advanceWatermark(t int64) {
	w.watermark = max(w.watermark, t)
}

// lastWindowEnd is the end of the last window holding maxET.
func (w *Window[T]) lastWindowEnd() int64 {
	return floorDiv(w.maxET, w.slide)*w.slide + w.size
}

// firstWindowAfter returns the start of the first window ending after t.
func (w *Window[T]) firstWindowAfter(t int64) int64 {
	return floorDiv(t-w.size, w.slide)*w.slide + w.slide
}

func (w *Window[T]) insert(key string, e Timed[T]) {
	g := w.pane(floorDiv(e.Time, w.paneLen)).group(key)
	g.add(e)
	if w.opts.Snapshots && !g.listed {
		g.listed = true
		w.changed = append(w.changed, g)
	}
}

// emitClosedWindows emits every window whose end the watermark has reached
// and drops the panes no later window covers.
func (w *Window[T]) emitClosedWindows() {
	for len(w.panes) > 0 && w.watermark >= w.nextStart+w.size {
		end := w.nextStart + w.size
		if first := w.panes[0].idx * w.paneLen; first >= end {
			// Skip the empty windows up to the oldest pane, but not past
			// the windows still open for elements at the watermark.
			w.nextStart = max(w.nextStart+w.slide,
				min(w.firstWindowAfter(first), w.firstWindowAfter(w.watermark)))
		} else {
			w.emit(w.nextStart, end)
			w.nextStart += w.slide
		}
		drop := 0
		for drop < len(w.panes) && w.panes[drop].idx*w.paneLen < w.nextStart {
			p := w.panes[drop]
			p.dropped = true
			if w.opts.Snapshots {
				for _, g := range p.groups {
					g.elems, g.sorted = nil, nil
				}
			}
			if p.chunks > 0 {
				w.dropped = append(w.dropped, WindowChunkRef{Pane: p.idx, Chunks: p.chunks})
			}
			drop++
		}
		w.panes = slices.Delete(w.panes, 0, drop)
	}
}

func (w *Window[T]) emit(start, end int64) {
	n := 0
	for n < len(w.panes) && w.panes[n].idx*w.paneLen < end {
		n++
	}
	cover := w.panes[:n]

	sizes := make(map[string]int)
	for _, p := range cover {
		for k, g := range p.groups {
			sizes[k] += len(g.elems)
		}
	}
	groups := make(map[string][]T, len(sizes))
	for k, size := range sizes {
		elems := make([]T, 0, size)
		for _, p := range cover {
			if g := p.groups[k]; g != nil {
				for _, e := range g.inOrder(w.opts.Snapshots) {
					elems = append(elems, e.Elem)
				}
			}
		}
		groups[k] = elems
	}
	out := WindowOutput[T]{
		Groups: groups,
		Start:  time.Unix(0, start).In(w.loc),
		End:    time.Unix(0, end).In(w.loc),
	}
	if w.opts.Tracker != nil {
		out.Handle = w.opts.Tracker.Track(w.emitted)
	}
	w.emitted++
	w.out <- out
}

// flush emits all remaining windows on input close.
func (w *Window[T]) flush() {
	if len(w.panes) == 0 {
		return
	}
	w.advanceWatermark(w.lastWindowEnd())
	w.emitClosedWindows()
}

func floorDiv(a, b int64) int64 {
	q := a / b
	if a%b != 0 && a < 0 {
		q--
	}
	return q
}

func gcd(a, b int64) int64 {
	for b != 0 {
		a, b = b, a%b
	}
	return a
}
