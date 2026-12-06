package ack

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
)

func idle(tr *Tracker) bool {
	select {
	case <-tr.Idle():
		return true
	default:
		return false
	}
}

type recorder struct {
	commits []int64
}

func (r *recorder) commit(next int64) { r.commits = append(r.commits, next) }

func TestTracker_CommitsFinishedPrefix(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		offsets []int64
		order   []int
		want    []int64
	}{
		{"in order", []int64{0, 1, 2}, []int{0, 1, 2}, []int64{1, 2, 3}},
		{"reverse waits for oldest", []int64{0, 1, 2}, []int{2, 1, 0}, []int64{3}},
		{"middle first", []int64{0, 1, 2}, []int{1, 0, 2}, []int64{2, 3}},
		{"offset gaps", []int64{10, 13, 20}, []int{1, 0, 2}, []int64{14, 21}},
		{"oldest unfinished blocks", []int64{0, 1, 2}, []int{1, 2}, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			r := &recorder{}
			tr := NewTracker("t/0", r.commit)
			handles := make([]*Handle, len(tt.offsets))
			for i, o := range tt.offsets {
				handles[i] = tr.Track(o)
			}
			for _, i := range tt.order {
				handles[i].Done()
			}
			assert.Equal(t, tt.want, r.commits)
			assert.Zero(t, tr.Negative())
		})
	}
}

func TestHandle_Counts(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		ops      []int
		commits  []int64
		negative int64
	}{
		{"matched nothing", []int{0}, []int64{8}, 0},
		{"one send unconfirmed", []int{2, 0, 2, -1}, nil, 0},
		{"all sends confirmed", []int{2, 0, 2, -1, -1}, []int64{8}, 0},
		{"released twice", []int{-1, -1}, []int64{8}, 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			r := &recorder{}
			tr := NewTracker("t/0", r.commit)
			h := tr.Track(7)
			for _, op := range tt.ops {
				if op < 0 {
					h.Done()
				} else {
					h.Fork(op)
				}
			}
			assert.Equal(t, tt.commits, r.commits)
			assert.Equal(t, tt.negative, tr.Negative())
		})
	}
}

func TestHandle_NilIsNoop(t *testing.T) {
	t.Parallel()
	var h *Handle
	h.Fork(3)
	h.Fork(0)
	h.Done()
}

func TestTracker_Untrack(t *testing.T) {
	t.Parallel()
	r := &recorder{}
	tr := NewTracker("t/0", r.commit)
	first := tr.Track(0)
	unsent := tr.Track(1)
	assert.False(t, tr.Untrack(first), "only the newest message can be untracked")
	assert.True(t, tr.Untrack(unsent))
	first.Done()
	assert.Equal(t, []int64{1}, r.commits, "commit must not cover the untracked offset")
	assert.True(t, idle(tr))
	assert.Equal(t, int64(1), tr.Track(1).seq, "sequence is reused")
}

func TestTracker_Idle(t *testing.T) {
	t.Parallel()
	tr := NewTracker("t/0", func(int64) {})
	assert.True(t, idle(tr), "new")
	h := tr.Track(0)
	assert.False(t, idle(tr), "a message in flight")
	h.Done()
	assert.True(t, idle(tr), "the last message finished")
}

func TestTracker_Concurrent(t *testing.T) {
	t.Parallel()
	var last int64
	tr := NewTracker("t/0", func(next int64) {
		assert.Greater(t, next, last, "commits must increase")
		last = next
	})
	const n = 10_000
	handles := make([]*Handle, n)
	for i := range handles {
		handles[i] = tr.Track(int64(i))
		handles[i].Fork(3)
	}
	var wg sync.WaitGroup
	for range 3 {
		wg.Go(func() {
			for i := n - 1; i >= 0; i-- {
				handles[i].Done()
			}
		})
	}
	wg.Wait()
	assert.Equal(t, int64(n), last)
	assert.Zero(t, tr.InFlight())
	assert.Zero(t, tr.Negative())
}

func TestHandle_Position(t *testing.T) {
	t.Parallel()
	tr := NewTracker("events/2", func(int64) {})
	assert.Equal(t, "events/2/41", tr.Track(41).Position())
	var h *Handle
	assert.Empty(t, h.Position())
}
