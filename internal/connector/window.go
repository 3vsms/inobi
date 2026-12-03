package connector

import (
	"cmp"
	"slices"
	"time"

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
}

type WindowOutput[T any] struct {
	Groups map[string][]T
	Start  time.Time
	End    time.Time
}

type timed[T any] struct {
	elem T
	t    int64
}

type pane[T any] struct {
	idx    int64
	groups map[string]*group[T]
}

// group is appended to in arrival order and sorted by event time when a
// window reads it after an out-of-order arrival.
type group[T any] struct {
	elems    []timed[T]
	unsorted bool
}

func (g *group[T]) sorted() []timed[T] {
	if g.unsorted {
		slices.SortStableFunc(g.elems, func(a, b timed[T]) int { return cmp.Compare(a.t, b.t) })
		g.unsorted = false
	}
	return g.elems
}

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
	loc         *time.Location
	panes       []*pane[T] // non-empty panes, sorted by idx

	in  chan any
	out chan any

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
	w := &Window[T]{
		size:    int64(size),
		slide:   int64(slide),
		paneLen: gcd(int64(size), int64(slide)),
		in:      make(chan any, streams.BufferSize),
		out:     make(chan any, streams.BufferSize),
		opts:    opts,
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
	timer := time.NewTimer(0)
	timer.Stop()
	defer timer.Stop()

	for {
		select {
		case elem, ok := <-w.in:
			if !ok {
				w.flush()
				return
			}
			w.add(elem.(T)) //nolint:forcetypeassert
		case <-timer.C:
			w.tick()
		}
		w.emitClosedWindows()
		w.schedule(timer)
	}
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
	w.insert(key, timed[T]{e, t})
	w.lastArrival = time.Now()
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
	idle := int64(time.Since(w.lastArrival))
	w.advanceWatermark(min(w.maxET+idle-int64(w.opts.AllowedLateness), w.lastWindowEnd()))
}

// schedule arms the timer: in processing time for the end of the next window,
// in event time for the idle timeout.
func (w *Window[T]) schedule(timer *time.Timer) {
	switch {
	case !w.started:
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

func (w *Window[T]) insert(key string, e timed[T]) {
	idx := floorDiv(e.t, w.paneLen)
	i, found := slices.BinarySearchFunc(w.panes, idx, func(p *pane[T], idx int64) int {
		return cmp.Compare(p.idx, idx)
	})
	if !found {
		w.panes = slices.Insert(w.panes, i, &pane[T]{idx: idx, groups: make(map[string]*group[T])})
	}
	p := w.panes[i]
	g := p.groups[key]
	if g == nil {
		g = &group[T]{}
		p.groups[key] = g
	}
	if n := len(g.elems); n > 0 && e.t < g.elems[n-1].t {
		g.unsorted = true
	}
	g.elems = append(g.elems, e)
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
				for _, e := range g.sorted() {
					elems = append(elems, e.elem)
				}
			}
		}
		groups[k] = elems
	}
	w.out <- WindowOutput[T]{
		Groups: groups,
		Start:  time.Unix(0, start).In(w.loc),
		End:    time.Unix(0, end).In(w.loc),
	}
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
