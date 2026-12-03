package connector

import (
	"context"
	"testing"
	"time"

	"github.com/3vsms/inobi/internal/streams/extension"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewBufferFlow_Passthrough(t *testing.T) {
	t.Parallel()
	for _, mode := range []BufferMode{BufferDrop, BufferBlock} {
		t.Run(string(mode), func(t *testing.T) {
			t.Parallel()
			bf := NewBufferFlow(10, mode)

			want := []string{"a", "b", "c"}
			go func() {
				for _, s := range want {
					bf.In() <- s
				}
				close(bf.in)
			}()

			var got []string
			for elem := range bf.Out() {
				got = append(got, elem.(string))
			}

			assert.Equal(t, want, got)
		})
	}
}

func TestBufferFlow_DropOldest(t *testing.T) {
	t.Parallel()
	bf := NewBufferFlow(3, BufferDrop)

	// Send 5 messages with buffer size 3, oldest should be dropped.
	// The drain goroutine may hold one extra element in flight (blocked
	// on the unbuffered out channel), so effective capacity is size or size+1.
	for i := range 5 {
		bf.In() <- i
	}
	close(bf.in)

	var got []int
	for elem := range bf.Out() {
		got = append(got, elem.(int))
	}

	require.True(t, len(got) >= 3 && len(got) <= 4, "got %d messages, want 3-4; got: %v", len(got), got)
	tail := got[len(got)-3:]
	assert.Equal(t, []int{2, 3, 4}, tail)
}

func TestBufferFlow_DropMetric(t *testing.T) {
	t.Parallel()
	counter := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "test_dropped_total",
		Help: "test",
	})
	bf := NewBufferFlow(3, BufferDrop, WithDroppedCounter(counter))

	for i := range 5 {
		bf.In() <- i
	}
	close(bf.in)

	for range bf.Out() {
	}

	metric := &dto.Metric{}
	require.NoError(t, counter.Write(metric))
	got := int(metric.GetCounter().GetValue())
	assert.True(t, got >= 1 && got <= 2, "drop count = %d, want 1 or 2", got)
}

func TestBufferFlow_FlushOnClose(t *testing.T) {
	t.Parallel()
	bf := NewBufferFlow(100, BufferDrop)

	sent := 10
	for i := range sent {
		bf.In() <- i
	}
	close(bf.in)

	var got []int
	for elem := range bf.Out() {
		got = append(got, elem.(int))
	}

	assert.Len(t, got, sent)
}

func TestBufferFlow_FlushAbortedByContext(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	bf := NewBufferFlow(10, BufferBlock, WithContext(ctx))

	for i := range 5 {
		bf.In() <- i
	}
	close(bf.in)
	assert.Equal(t, 0, <-bf.Out())
	cancel()
	time.Sleep(50 * time.Millisecond)

	done := make(chan int)
	go func() {
		n := 0
		for range bf.Out() {
			n++
		}
		done <- n
	}()
	select {
	case n := <-done:
		assert.Zero(t, n)
	case <-time.After(3 * time.Second):
		t.Fatal("buffer flush was not aborted")
	}
}

func TestBufferFlow_ViaTo(t *testing.T) {
	t.Parallel()
	bf := NewBufferFlow(10, BufferDrop)
	outCh := make(chan any, 10)
	sink := extension.NewChanSink(outCh)

	go func() {
		bf.In() <- "hello"
		bf.In() <- "world"
		close(bf.in)
	}()

	go bf.To(sink)

	var got []string
	for elem := range outCh {
		got = append(got, elem.(string))
		if len(got) == 2 {
			break
		}
	}

	assert.Equal(t, []string{"hello", "world"}, got)
}

func TestBufferFlow_BlockNoDrops(t *testing.T) {
	t.Parallel()
	bf := NewBufferFlow(3, BufferBlock)

	done := make(chan struct{})
	go func() {
		for i := range 5 {
			bf.In() <- i
		}
		close(bf.in)
		close(done)
	}()

	var got []int
	for elem := range bf.Out() {
		got = append(got, elem.(int))
	}

	<-done

	assert.Equal(t, []int{0, 1, 2, 3, 4}, got)
}

func TestBufferFlow_BlockBlocks(t *testing.T) {
	t.Parallel()
	bf := NewBufferFlow(2, BufferBlock)

	for i := range 4 {
		bf.In() <- i
	}

	sent := make(chan struct{})
	go func() {
		bf.In() <- 99
		close(sent)
	}()

	select {
	case <-sent:
		t.Fatal("expected send to block when buffer is full")
	case <-time.After(100 * time.Millisecond):
	}

	<-bf.Out()

	select {
	case <-sent:
	case <-time.After(time.Second):
		t.Fatal("expected send to unblock after draining")
	}

	close(bf.in)
	for range bf.Out() {
	}
}

func TestBufferFlow_DropTinyBufferNoDeadlock(t *testing.T) {
	t.Parallel()
	bf := NewBufferFlow(1, BufferDrop)
	go func() {
		for i := range 100_000 {
			bf.In() <- i
		}
		close(bf.in)
	}()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range bf.Out() {
		}
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("drop mode deadlocked")
	}
}
