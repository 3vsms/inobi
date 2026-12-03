package connector

import (
	"fmt"
	"math/rand/v2"
	"testing"
	"time"
)

func runWindow(size, slide, lateness time.Duration, events []testEvent) {
	opts := etOpts(lateness)
	opts.IdleTimeout = time.Hour
	w := NewWindow(size, slide, opts)
	done := make(chan struct{})
	go func() {
		for range w.Out() {
		}
		close(done)
	}()
	for _, e := range events {
		w.In() <- e
	}
	close(w.In())
	<-done
}

func inOrderEvents(n int, step time.Duration) []testEvent {
	evs := make([]testEvent, n)
	for i := range evs {
		evs[i] = testEvent{id: i, ts: base.Add(time.Duration(i) * step)}
	}
	return evs
}

func jitteredEvents(n int, step, maxJitter time.Duration, seed uint64) []testEvent {
	r := rand.New(rand.NewPCG(seed, seed)) //nolint:gosec
	evs := inOrderEvents(n, step)
	for i := range evs {
		evs[i].ts = evs[i].ts.Add(-time.Duration(r.Int64N(int64(maxJitter) + 1)))
	}
	return evs
}

func BenchmarkWindow_Buffering(b *testing.B) {
	for _, n := range []int{5_000, 20_000, 80_000} {
		for _, kind := range []string{"in_order", "jitter_1s"} {
			var evs []testEvent
			if kind == "in_order" {
				evs = inOrderEvents(n, 10*time.Millisecond)
			} else {
				evs = jitteredEvents(n, 10*time.Millisecond, time.Second, 1)
			}
			b.Run(fmt.Sprintf("%s/n=%d", kind, n), func(b *testing.B) {
				for b.Loop() {
					runWindow(time.Hour, time.Minute, 5*time.Second, evs)
				}
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/event")
			})
		}
	}
}

func BenchmarkWindow_Steady(b *testing.B) {
	const n = 100_000
	for _, kind := range []string{"in_order", "jitter_1s"} {
		var evs []testEvent
		if kind == "in_order" {
			evs = inOrderEvents(n, 10*time.Millisecond)
		} else {
			evs = jitteredEvents(n, 10*time.Millisecond, time.Second, 2)
		}
		b.Run(kind, func(b *testing.B) {
			for b.Loop() {
				runWindow(time.Minute, 10*time.Second, 5*time.Second, evs)
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/event")
		})
	}
}
