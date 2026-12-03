package connector

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"testing"
	"time"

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

	messages chan *sarama.ConsumerMessage
}

func (c *fakeClaim) Messages() <-chan *sarama.ConsumerMessage { return c.messages }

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
)

type fakeProducer struct {
	sarama.AsyncProducer

	input     chan *sarama.ProducerMessage
	successes chan *sarama.ProducerMessage
	errors    chan *sarama.ProducerError
	mode      producerMode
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
				p.successes <- msg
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
