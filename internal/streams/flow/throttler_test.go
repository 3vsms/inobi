package flow_test

import (
	"testing"
	"time"

	ext "github.com/3vsms/inobi/internal/streams/extension"
	"github.com/3vsms/inobi/internal/streams/flow"
	"github.com/3vsms/inobi/internal/streams/internal/assert"
)

func TestThrottler_WithBackpressure(t *testing.T) {
	const elements = 2
	interval := 10 * time.Millisecond
	out := make(chan any)

	start := time.Now()
	throttler := flow.NewThrottler(elements, interval, 2, flow.Backpressure)
	assert.NotEqual(t, throttler.Out(), nil)

	go writeValues(throttler.In())
	go throttler.To(ext.NewChanSink(out))

	var got []any
	for e := range out {
		minArrival := time.Duration(len(got)/elements) * interval
		if elapsed := time.Since(start); elapsed < minArrival {
			t.Fatalf("element %d arrived after %v, want >= %v", len(got), elapsed, minArrival)
		}
		got = append(got, e)
	}
	assert.Equal(t, []any{"a", "b", "c", "d", "e", "f", "g"}, got)
}

func TestThrottler_WithDiscard(t *testing.T) {
	out := make(chan any)
	throttler := flow.NewThrottler(2, 10*time.Millisecond, 2, flow.Discard)

	const sentinel = "sentinel"
	for _, v := range []string{"a", "b", "c", "d", "e", "f", "g", sentinel} {
		throttler.In() <- v
	}
	close(throttler.In())
	go throttler.To(ext.NewChanSink(out))

	var got []any
	for e := range out {
		if e != sentinel {
			got = append(got, e)
		}
	}
	assert.Equal(t, []any{"a", "b"}, got)
}

func TestThrottler_NonPositiveElements(t *testing.T) {
	assert.Panics(t, func() {
		flow.NewThrottler(0, time.Second, 1, flow.Discard)
	})
	assert.Panics(t, func() {
		flow.NewThrottler(-1, time.Second, 1, flow.Discard)
	})
}

func TestThrottler_NonPositiveBufferSize(t *testing.T) {
	assert.Panics(t, func() {
		flow.NewThrottler(1, time.Second, 0, flow.Backpressure)
	})
	assert.Panics(t, func() {
		flow.NewThrottler(1, time.Second, -1, flow.Backpressure)
	})
}

func TestThrottler_UnsupportedThrottleMode(t *testing.T) {
	assert.Panics(t, func() {
		flow.NewThrottler(2, time.Second, 1, flow.ThrottleMode(3))
	})
}

func writeValues(in chan<- any) {
	for _, v := range []string{"a", "b", "c", "d", "e", "f", "g"} {
		in <- v
	}
	close(in)
}
