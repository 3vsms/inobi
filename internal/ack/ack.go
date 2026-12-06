// Package ack tells a source when an input message has been fully handled, so
// that under at-least-once delivery an offset is committed only after every
// alert produced from that message was delivered.
//
// The source calls Tracker.Track for each message it reads and passes the
// returned Handle along with the message. A stage that turns one message into
// n outputs calls Fork(n). Each output ends with Done, either when a sink has
// delivered it or when it is dropped because nothing matched. A message is
// finished when all of its outputs are done.
//
// Messages can finish in any order, but offsets are committed in order. If
// offsets 0, 1 and 2 are tracked and 2 finishes first, nothing is committed
// until 0 and 1 have finished too, and then the commit covers all three.
//
// A nil *Handle does nothing, so at-most-once messages, which are not tracked,
// can go through the same code.
package ack

import (
	"strconv"
	"sync"
	"sync/atomic"
)

type Handle struct {
	count    atomic.Int32
	tracker  *Tracker
	seq      int64
	offset   int64
	position atomic.Pointer[string]
}

func (h *Handle) Position() string {
	if h == nil {
		return ""
	}
	if p := h.position.Load(); p != nil {
		return *p
	}
	p := h.tracker.source + "/" + strconv.FormatInt(h.offset, 10)
	h.position.Store(&p)
	return p
}

func (h *Handle) Fork(n int) {
	if h == nil || n == 1 {
		return
	}
	h.add(int32(n - 1)) //nolint:gosec
}

func (h *Handle) Done() {
	if h == nil {
		return
	}
	h.add(-1)
}

func (h *Handle) add(n int32) {
	switch c := h.count.Add(n); {
	case c == 0:
		h.tracker.complete(h.seq)
	case c < 0:
		h.tracker.negative.Add(1)
	}
}

type Message struct {
	Value  string
	Handle *Handle
}

type Payload struct {
	Value  string
	Key    string
	Handle *Handle
}

func (p Payload) String() string { return p.Value }

type Tracker struct {
	source  string
	mu      sync.Mutex
	commit  func(next int64)
	entries []entry
	headSeq int64
	nextSeq int64
	idle    chan struct{}

	negative atomic.Int64
}

type entry struct {
	offset int64
	done   bool
}

func NewTracker(source string, commit func(next int64)) *Tracker {
	t := &Tracker{source: source, commit: commit, idle: make(chan struct{})}
	close(t.idle)
	return t
}

func (t *Tracker) Track(offset int64) *Handle {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.entries) == 0 {
		t.idle = make(chan struct{})
	}
	h := &Handle{tracker: t, seq: t.nextSeq, offset: offset}
	h.count.Store(1)
	t.nextSeq++
	t.entries = append(t.entries, entry{offset: offset})
	return h
}

func (t *Tracker) Untrack(h *Handle) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if h == nil || h.tracker != t || h.seq != t.nextSeq-1 || h.seq < t.headSeq {
		return false
	}
	t.entries = t.entries[:len(t.entries)-1]
	t.nextSeq--
	if len(t.entries) == 0 {
		close(t.idle)
	}
	return true
}

func (t *Tracker) complete(seq int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	i := seq - t.headSeq
	if i < 0 || i >= int64(len(t.entries)) {
		return
	}
	t.entries[i].done = true
	n := 0
	for n < len(t.entries) && t.entries[n].done {
		n++
	}
	if n == 0 {
		return
	}
	next := t.entries[n-1].offset + 1
	t.entries = t.entries[n:]
	t.headSeq += int64(n)
	if t.commit != nil {
		t.commit(next)
	}
	if len(t.entries) == 0 {
		close(t.idle)
	}
}

func (t *Tracker) Idle() <-chan struct{} {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.idle
}

func (t *Tracker) InFlight() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.entries)
}

func (t *Tracker) Negative() int64 {
	return t.negative.Load()
}
