package connector

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/3vsms/inobi/internal/ack"

	"github.com/IBM/sarama"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeSession struct {
	sarama.ConsumerGroupSession

	ctx    context.Context
	claims map[string][]int32
	mu     sync.Mutex
	marked []int64
	seeks  []string
}

func (s *fakeSession) Claims() map[string][]int32 { return s.claims }

func (s *fakeSession) ResetOffset(topic string, p int32, offset int64, _ string) {
	s.seeks = append(s.seeks, fmt.Sprintf("reset %s/%d %d", topic, p, offset))
}

func (s *fakeSession) MarkOffset(topic string, p int32, offset int64, _ string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seeks = append(s.seeks, fmt.Sprintf("mark %s/%d %d", topic, p, offset))
}

func (s *fakeSession) Context() context.Context { return s.ctx }

func (s *fakeSession) MarkMessage(msg *sarama.ConsumerMessage, _ string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.marked = append(s.marked, msg.Offset)
}

type fakeClaim struct {
	sarama.ConsumerGroupClaim

	messages  chan *sarama.ConsumerMessage
	initial   int64
	partition int32
	hwm       atomic.Int64
}

func (c *fakeClaim) InitialOffset() int64       { return c.initial }
func (c *fakeClaim) HighWaterMarkOffset() int64 { return c.hwm.Load() }

func (s *fakeSession) marks() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.seeks)
}

func (c *fakeClaim) Messages() <-chan *sarama.ConsumerMessage { return c.messages }
func (*fakeClaim) Topic() string                              { return "t" }
func (c *fakeClaim) Partition() int32                         { return c.partition }

func TestKafkaGroupHandler_ConsumeClaim(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name       string
		messages   int
		read       int
		closeClaim bool
		wantMarked []int64
	}{
		{"rebalance interrupts blocked send", 3, 1, false, []int64{0}},
		{"nothing read", 1, 0, false, nil},
		{"claim closed", 2, 2, true, []int64{0, 1}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithCancel(t.Context())
			session := &fakeSession{ctx: ctx}
			claim := &fakeClaim{messages: make(chan *sarama.ConsumerMessage, tt.messages)}
			for i := range tt.messages {
				claim.messages <- &sarama.ConsumerMessage{Offset: int64(i), Value: []byte(strconv.Itoa(i))}
			}
			out := make(chan any)
			h := &kafkaGroupHandler{out: out}
			done := make(chan error)
			go func() { done <- h.ConsumeClaim(session, claim) }()

			for i := range tt.read {
				assert.Equal(t, strconv.Itoa(i), <-out)
			}
			if tt.closeClaim {
				close(claim.messages)
			} else {
				time.Sleep(20 * time.Millisecond)
				cancel()
			}
			select {
			case err := <-done:
				require.NoError(t, err)
			case <-time.After(time.Second):
				t.Fatal("ConsumeClaim did not return")
			}
			cancel()
			assert.Equal(t, tt.wantMarked, session.marked)
		})
	}
}

type producerMode int

const (
	producerAcks producerMode = iota
	producerStuck
	producerNeverCloses
	producerFails
	producerShutsDown
)

type fakeProducer struct {
	sarama.AsyncProducer

	input     chan *sarama.ProducerMessage
	successes chan *sarama.ProducerMessage
	errors    chan *sarama.ProducerError
	mode      producerMode

	mu   sync.Mutex
	sent []*sarama.ProducerMessage
}

func newFakeProducer(mode producerMode) *fakeProducer {
	p := &fakeProducer{
		input:     make(chan *sarama.ProducerMessage),
		successes: make(chan *sarama.ProducerMessage),
		errors:    make(chan *sarama.ProducerError),
		mode:      mode,
	}
	switch mode {
	case producerAcks:
		go func() {
			for msg := range p.input {
				p.mu.Lock()
				p.sent = append(p.sent, msg)
				p.mu.Unlock()
				p.successes <- msg
			}
			close(p.successes)
			close(p.errors)
		}()
	case producerFails, producerShutsDown:
		err := sarama.ErrOutOfBrokers
		if mode == producerShutsDown {
			err = sarama.ErrShuttingDown
		}
		go func() {
			for msg := range p.input {
				p.errors <- &sarama.ProducerError{Msg: msg, Err: err}
			}
			close(p.successes)
			close(p.errors)
		}()
	case producerNeverCloses:
		go func() {
			for range p.input {
			}
		}()
	}
	return p
}

func (p *fakeProducer) Input() chan<- *sarama.ProducerMessage     { return p.input }
func (p *fakeProducer) Successes() <-chan *sarama.ProducerMessage { return p.successes }
func (p *fakeProducer) Errors() <-chan *sarama.ProducerError      { return p.errors }

func (p *fakeProducer) AsyncClose() {
	if p.mode != producerStuck {
		close(p.input)
	}
}

func TestKafkaSink(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name          string
		mode          producerMode
		cancel        bool
		wantDelivered float64
	}{
		{"delivers and flushes", producerAcks, false, 3},
		{"stuck broker aborted by context", producerStuck, true, 0},
		{"close waits until context", producerNeverCloses, true, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			delivered := prometheus.NewCounter(prometheus.CounterOpts{Name: "delivered_total"}) //nolint:promlinter
			sink := NewKafkaSink(newFakeProducer(tt.mode), "alerts",
				WithContext(ctx), WithDeliveredCounter(delivered))

			go func() {
				for _, msg := range []string{"a", "b", "c"} {
					sink.In() <- msg
				}
				close(sink.In())
			}()
			if tt.cancel {
				time.Sleep(20 * time.Millisecond)
				cancel()
			}
			done := make(chan struct{})
			go func() {
				sink.AwaitCompletion()
				close(done)
			}()
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("sink did not complete")
			}
			assert.InDelta(t, tt.wantDelivered, counterValue(t, delivered), 0)
		})
	}
}

type fakeOffsets map[int64]int64

func (f fakeOffsets) GetOffset(_ string, _ int32, at int64) (int64, error) {
	return f[at], nil
}

func TestKafkaGroupHandler_Setup(t *testing.T) {
	t.Parallel()
	offsets := fakeOffsets{sarama.OffsetOldest: 5, sarama.OffsetNewest: 90}
	tests := []struct {
		name  string
		start StartPosition
		want  [][]string
	}{
		{"resume keeps committed offsets", StartResume, [][]string{nil, nil}},
		{"beginning seeks once", StartBeginning, [][]string{{"reset t/0 5", "mark t/0 5"}, nil}},
		{"end seeks once", StartEnd, [][]string{{"reset t/0 90", "mark t/0 90"}, nil}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			h := &kafkaGroupHandler{start: tt.start, offsets: offsets}
			for i, want := range tt.want {
				session := &fakeSession{claims: map[string][]int32{"t": {0}}}
				require.NoError(t, h.Setup(session))
				assert.Equal(t, want, session.seeks, "session %d", i)
			}
		})
	}
}

type fakeCheckpoints struct {
	h       *kafkaGroupHandler
	timeout time.Duration
	mu      sync.Mutex
	saved   map[TopicPartition]int64
	taken   int
}

func (f *fakeCheckpoints) Offset(tp TopicPartition) (int64, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	next, ok := f.saved[tp]
	return next, ok, nil
}

func (f *fakeCheckpoints) Checkpoint(ctx context.Context) error {
	if f.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, f.timeout)
		defer cancel()
	}
	offsets, err := f.h.pause(ctx)
	f.h.gate.Unlock()
	if err != nil {
		return err
	}
	f.mu.Lock()
	if f.saved == nil {
		f.saved = make(map[TopicPartition]int64)
	}
	maps.Copy(f.saved, offsets)
	f.taken++
	f.mu.Unlock()
	f.h.mark(offsets)
	return nil
}

func newTrackedHandler(out chan any, drain time.Duration) (*kafkaGroupHandler, *fakeCheckpoints) {
	h := &kafkaGroupHandler{out: out, logger: slog.Default(), atLeastOnce: true, drainTimeout: drain}
	cp := &fakeCheckpoints{h: h}
	h.checkpoints = cp
	return h, cp
}

type trackedClaim struct {
	h       *kafkaGroupHandler
	cp      *fakeCheckpoints
	session *fakeSession
	claim   *fakeClaim
	out     chan any
	cancel  context.CancelFunc
	done    chan error
}

func newTrackedClaim(t *testing.T, drain time.Duration, outBuf int, offsets ...int64) *trackedClaim {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	r := &trackedClaim{
		session: &fakeSession{ctx: ctx},
		claim:   &fakeClaim{messages: make(chan *sarama.ConsumerMessage, len(offsets)+1)},
		out:     make(chan any, outBuf),
		cancel:  cancel,
		done:    make(chan error, 1),
	}
	if len(offsets) > 0 {
		r.claim.initial = offsets[0]
	}
	for _, o := range offsets {
		r.send(o)
	}
	r.h, r.cp = newTrackedHandler(r.out, drain)
	return r
}

func (r *trackedClaim) start() *trackedClaim {
	go func() { r.done <- r.h.ConsumeClaim(r.session, r.claim) }()
	return r
}

func (r *trackedClaim) send(offset int64) {
	r.claim.messages <- &sarama.ConsumerMessage{Offset: offset, Value: []byte(strconv.FormatInt(offset, 10))}
}

func (r *trackedClaim) next(t *testing.T) ack.Message {
	t.Helper()
	m, ok := (<-r.out).(ack.Message)
	require.True(t, ok, "an at-least-once source emits ack.Message")
	return m
}

func (r *trackedClaim) release(t *testing.T) {
	t.Helper()
	r.cancel()
	select {
	case err := <-r.done:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("ConsumeClaim did not return")
	}
}

func (r *trackedClaim) quiet(t *testing.T, msg string) {
	t.Helper()
	select {
	case m := <-r.out:
		t.Fatalf("%s: %v", msg, m)
	case <-time.After(30 * time.Millisecond):
	}
}

func TestKafkaGroupHandler_ConsumeClaimAtLeastOnce(t *testing.T) {
	t.Parallel()
	r := newTrackedClaim(t, time.Second, 0, 10, 11, 12).start()
	msgs := []ack.Message{r.next(t), r.next(t), r.next(t)}
	assert.Equal(t, "10", msgs[0].Value)
	assert.Equal(t, "t/0/10", msgs[0].Handle.Position())
	for _, m := range msgs {
		m.Handle.Done()
	}
	assert.Empty(t, r.session.marked, "MarkMessage must not be used")
	assert.Empty(t, r.session.marks(), "offsets are marked by checkpoints only")

	require.NoError(t, r.cp.Checkpoint(t.Context()))
	assert.Equal(t, []string{"mark t/0 13"}, r.session.marks())

	r.release(t)
	assert.Equal(t, 2, r.cp.taken)
	assert.Empty(t, r.h.claims, "the released partition is forgotten")
}

func TestKafkaGroupHandler_PauseDrains(t *testing.T) {
	t.Parallel()
	r := newTrackedClaim(t, time.Second, 2, 0).start()
	first := r.next(t)

	paused := make(chan map[TopicPartition]int64)
	go func() {
		offsets, err := r.h.pause(t.Context())
		assert.NoError(t, err)
		paused <- offsets
	}()
	select {
	case <-paused:
		t.Fatal("paused with a message in flight")
	case <-time.After(30 * time.Millisecond):
	}
	first.Handle.Done()
	offsets := <-paused
	assert.Equal(t, map[TopicPartition]int64{{"t", 0}: 1}, offsets)

	r.send(1)
	r.quiet(t, "handed out while paused")
	r.h.gate.Unlock()
	r.h.mark(offsets)
	assert.Equal(t, "1", r.next(t).Value)
	assert.Equal(t, []string{"mark t/0 1"}, r.session.marks())
}

func TestKafkaGroupHandler_PauseTimeout(t *testing.T) {
	t.Parallel()
	r := newTrackedClaim(t, time.Second, 2, 0)
	r.cp.timeout = 20 * time.Millisecond
	r.start()
	r.next(t)
	require.ErrorIs(t, r.cp.Checkpoint(t.Context()), context.DeadlineExceeded)
	assert.Empty(t, r.session.marks())
	r.send(1)
	select {
	case <-r.out:
	case <-time.After(time.Second):
		t.Fatal("intake did not resume")
	}
}

func TestKafkaGroupHandler_PauseTimeoutWhileHandOutBlocked(t *testing.T) {
	t.Parallel()
	r := newTrackedClaim(t, time.Second, 0, 0).start()
	time.Sleep(30 * time.Millisecond)

	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	errc := make(chan error, 1)
	go func() {
		_, err := r.h.pause(ctx)
		errc <- err
	}()

	select {
	case err := <-errc:
		r.h.gate.Unlock()
		require.ErrorIs(t, err, context.DeadlineExceeded)
	case <-time.After(time.Second):
		<-r.out
		<-errc
		r.h.gate.Unlock()
		t.Fatal("pause with a 50ms timeout was still waiting after 1s")
	}
}

func TestKafkaGroupHandler_DrainTimeout(t *testing.T) {
	t.Parallel()
	r := newTrackedClaim(t, 20*time.Millisecond, 1, 0).start()
	m := r.next(t)
	r.release(t)
	m.Handle.Done()
	assert.Empty(t, r.session.marks(), "a released partition must not be marked")
	assert.Zero(t, r.cp.taken, "no checkpoint is taken for it")
}

func TestKafkaGroupHandler_CheckpointsWaitForAbandonedMessages(t *testing.T) {
	t.Parallel()
	r := newTrackedClaim(t, 20*time.Millisecond, 1, 0).start()
	m := r.next(t)
	r.release(t)

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	_, err := r.h.pause(ctx)
	r.h.gate.Unlock()
	require.ErrorIs(t, err, context.DeadlineExceeded,
		"state holds the abandoned message's changes: no checkpoint until it is delivered")

	m.Handle.Done()
	offsets, err := r.h.pause(t.Context())
	r.h.gate.Unlock()
	require.NoError(t, err)
	assert.Empty(t, offsets, "a released partition's offset is not saved")
	assert.Empty(t, r.h.abandoned)
}

func TestKafkaGroupHandler_SetupRestoresCheckpoint(t *testing.T) {
	t.Parallel()
	h, cp := newTrackedHandler(nil, time.Second)
	h.start = StartResume
	cp.saved = map[TopicPartition]int64{{"t", 0}: 42}
	session := &fakeSession{claims: map[string][]int32{"t": {0, 1}}}
	require.NoError(t, h.Setup(session))
	assert.Equal(t, []string{"mark t/0 42"}, session.marks(), "no checkpoint has t/1")

	h.start = StartBeginning
	session = &fakeSession{claims: map[string][]int32{"t": {0, 1}}}
	h.offsets = fakeOffsets{sarama.OffsetOldest: 5}
	require.NoError(t, h.Setup(session))
	assert.Equal(t, []string{"mark t/0 42", "reset t/1 5", "mark t/1 5"}, session.marks(),
		"a checkpoint takes precedence over the start position")
}

func TestKafkaGroupHandler_ReportsDoubleRelease(t *testing.T) {
	t.Parallel()
	r := newTrackedClaim(t, time.Second, 1, 0)
	var logs bytes.Buffer
	r.h.logger = slog.New(slog.NewTextHandler(&logs, nil))
	r.start()
	m := r.next(t)
	m.Handle.Done()
	m.Handle.Done()
	r.release(t)
	assert.Contains(t, logs.String(), "released messages too often")
}

func TestKafkaSink_ReleasesHandles(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name       string
		mode       producerMode
		wantCommit []int64
	}{
		{"released on success", producerAcks, []int64{1, 2}},
		{"released when the producer gives up", producerFails, []int64{1, 2}},
		{"kept when shutting down", producerShutsDown, []int64{1}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var commits []int64
			tracker := ack.NewTracker("t/0", func(next int64) { commits = append(commits, next) })
			first, second := tracker.Track(0), tracker.Track(1)
			first.Fork(0)
			sink := NewKafkaSink(newFakeProducer(tt.mode), "alerts", WithContext(t.Context()))
			sink.In() <- ack.Payload{Value: "alert", Handle: second}
			close(sink.In())
			sink.AwaitCompletion()
			assert.Equal(t, tt.wantCommit, commits)
		})
	}
}

func TestKafkaSink_MessageKey(t *testing.T) {
	t.Parallel()
	producer := newFakeProducer(producerAcks)
	sink := NewKafkaSink(producer, "alerts", WithContext(t.Context()))
	sink.In() <- ack.Payload{Value: "keyed", Key: "abc"}
	sink.In() <- ack.Payload{Value: "unkeyed"}
	sink.In() <- "plain"
	close(sink.In())
	sink.AwaitCompletion()

	producer.mu.Lock()
	defer producer.mu.Unlock()
	require.Len(t, producer.sent, 3)
	key, err := producer.sent[0].Key.Encode()
	require.NoError(t, err)
	assert.Equal(t, "abc", string(key))
	assert.Nil(t, producer.sent[1].Key, "an empty key is not sent")
	assert.Nil(t, producer.sent[2].Key)
}

func TestKafkaGroupHandler_CaughtUp(t *testing.T) {
	t.Parallel()
	type partition struct {
		next, hwm int64
		buffered  int
		inFlight  bool
	}
	var (
		data    = func(TopicPartition, int64, int64) (bool, error) { return false, nil }
		markers = func(TopicPartition, int64, int64) (bool, error) { return true, nil }
		failing = func(TopicPartition, int64, int64) (bool, error) { return false, errors.New("broker down") }
	)
	tests := []struct {
		name   string
		claims []partition
		broker func(TopicPartition, int64, int64) (bool, error)
		want   bool
	}{
		{"nothing claimed, as while rebalancing", nil, markers, false},
		{"not fetched yet", []partition{{10, 0, 0, false}}, markers, false},
		{"a backlog", []partition{{10, 12, 2, false}}, markers, false},
		{"read to the end", []partition{{12, 12, 0, false}}, data, true},
		{"an empty partition", []partition{{0, 0, 0, false}}, data, true},
		{"claimed before its first fetch, or between fetches", []partition{{10, 12, 0, false}}, data, false},
		{"only transaction markers left", []partition{{10, 12, 0, false}}, markers, true},
		{"broker cannot tell", []partition{{10, 12, 0, false}}, failing, false},
		{"one of two behind", []partition{{12, 12, 0, false}, {3, 5, 2, false}}, markers, false},
		{"read to the end, still being processed", []partition{{next: 12, hwm: 12, inFlight: true}}, data, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			h, _ := newTrackedHandler(make(chan any, 1), time.Second)
			h.markersOnly = tt.broker
			for i, p := range tt.claims {
				claim := &fakeClaim{partition: int32(i), messages: make(chan *sarama.ConsumerMessage, p.buffered)} //nolint:gosec // a few partitions
				for range p.buffered {
					claim.messages <- &sarama.ConsumerMessage{}
				}
				claim.hwm.Store(p.hwm)
				c := h.register(&fakeSession{ctx: t.Context()}, claim)
				c.next.Store(p.next)
				if p.inFlight {
					c.tracker.Track(p.next - 1)
				}
			}
			assert.Equal(t, tt.want, h.caughtUp())
		})
	}
}

type failingOffsets struct{}

func (failingOffsets) GetOffset(string, int32, int64) (int64, error) {
	return 0, errors.New("broker down")
}

func TestKafkaGroupHandler_UncommittedPartition(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		offsets  offsetLookup
		hwm      int64
		want     bool
		wantNext int64
	}{
		{"empty", fakeOffsets{sarama.OffsetOldest: 0}, 0, true, 0},
		{"emptied by retention", fakeOffsets{sarama.OffsetOldest: 500}, 500, true, 500},
		{"lookup failed", failingOffsets{}, 0, false, -1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			h, _ := newTrackedHandler(make(chan any, 1), time.Second)
			h.offsets = tt.offsets
			h.markersOnly = func(TopicPartition, int64, int64) (bool, error) { return false, nil }
			claim := &fakeClaim{initial: sarama.OffsetOldest, messages: make(chan *sarama.ConsumerMessage)}
			claim.hwm.Store(tt.hwm)
			h.register(&fakeSession{ctx: t.Context()}, claim)
			assert.Equal(t, tt.want, h.caughtUp())

			offsets, err := h.pause(t.Context())
			h.gate.Unlock()
			require.NoError(t, err)
			next, ok := offsets[TopicPartition{"t", 0}]
			if tt.wantNext < 0 {
				assert.False(t, ok, "no offset to checkpoint")
				return
			}
			assert.Equal(t, tt.wantNext, next, "checkpointed offset")
		})
	}
}

func TestKafkaGroupHandler_CaughtUpAsksBrokerOncePerPosition(t *testing.T) {
	t.Parallel()
	h, _ := newTrackedHandler(make(chan any, 1), time.Second)
	var asked [][2]int64
	h.markersOnly = func(_ TopicPartition, from, to int64) (bool, error) {
		asked = append(asked, [2]int64{from, to})
		return true, nil
	}
	claim := &fakeClaim{messages: make(chan *sarama.ConsumerMessage)}
	claim.hwm.Store(12)
	c := h.register(&fakeSession{ctx: t.Context()}, claim)
	c.next.Store(10)
	assert.True(t, h.caughtUp())
	assert.True(t, h.caughtUp())
	claim.hwm.Store(14)
	c.next.Store(13)
	assert.True(t, h.caughtUp())
	assert.Equal(t, [][2]int64{{10, 12}, {13, 14}}, asked)
}
