package connector

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func newExclusiveHandler(t *testing.T, partitions []int32, logs *lockedBuffer) (*kafkaGroupHandler, chan any) {
	t.Helper()
	out := make(chan any, 10)
	return &kafkaGroupHandler{
		out:     out,
		logger:  slog.New(slog.NewTextHandler(logs, nil)),
		start:   StartBeginning,
		offsets: fakeOffsets{sarama.OffsetOldest: 5, sarama.OffsetNewest: 90},
		exclusive: &exclusiveGroup{
			group:  "g",
			topics: []string{"t"},
			partitions: func(topic string) ([]int32, error) {
				assert.Equal(t, "t", topic)
				return partitions, nil
			},
			remind: time.Hour,
		},
	}, out
}

func consumeOne(t *testing.T, h *kafkaGroupHandler, session *fakeSession, out chan any) bool {
	t.Helper()
	claim := &fakeClaim{messages: make(chan *sarama.ConsumerMessage, 1)}
	claim.messages <- &sarama.ConsumerMessage{Topic: "t", Value: []byte("event"), Offset: 7}
	close(claim.messages)
	require.NoError(t, h.ConsumeClaim(session, claim))
	select {
	case v := <-out:
		assert.Equal(t, "event", v)
		return true
	default:
		assert.Len(t, claim.messages, 1, "a waiting session must leave its messages unread")
		return false
	}
}

func TestExclusiveGroup_AllPartitions(t *testing.T) {
	t.Parallel()
	var logs lockedBuffer
	h, out := newExclusiveHandler(t, []int32{0, 1}, &logs)
	session := &fakeSession{ctx: t.Context(), claims: map[string][]int32{"t": {1, 0}}}

	require.NoError(t, h.Setup(session))
	assert.Equal(t, []string{"reset t/0 5", "mark t/0 5", "reset t/1 5", "mark t/1 5"}, sortedSeeks(session))
	assert.True(t, consumeOne(t, h, session, out))
	assert.Empty(t, logs.String())
}

func TestExclusiveGroup_WaitsForMissingPartitions(t *testing.T) {
	t.Parallel()
	var logs lockedBuffer
	h, out := newExclusiveHandler(t, []int32{0, 1, 2}, &logs)

	ctx, cancel := context.WithCancel(t.Context())
	partial := &fakeSession{ctx: ctx, claims: map[string][]int32{"t": {0}}}
	done := make(chan error, 1)
	go func() { done <- h.Setup(partial) }()
	select {
	case err := <-done:
		t.Fatalf("Setup returned before the session ended: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	assert.Contains(t, logs.String(), "waiting for partitions")
	assert.Contains(t, logs.String(), "missing=\"[t/1 t/2]\"")
	cancel()
	require.NoError(t, <-done)
	assert.Empty(t, partial.marks(), "a waiting session must not seek")
	assert.False(t, consumeOne(t, h, partial, out))

	full := &fakeSession{ctx: t.Context(), claims: map[string][]int32{"t": {0, 1, 2}}}
	require.NoError(t, h.Setup(full))
	assert.Len(t, full.marks(), 6, "the start position applies once all partitions are assigned")
	assert.True(t, consumeOne(t, h, full, out))
	assert.Contains(t, logs.String(), "all partitions assigned, consuming")
}

func TestExclusiveGroup_RemindsWhileWaiting(t *testing.T) {
	t.Parallel()
	var logs lockedBuffer
	h, _ := newExclusiveHandler(t, []int32{0, 1}, &logs)
	h.exclusive.remind = 10 * time.Millisecond
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- h.Setup(&fakeSession{ctx: ctx, claims: map[string][]int32{}}) }()
	require.Eventually(t, func() bool {
		return strings.Count(logs.String(), "waiting for partitions") >= 3
	}, time.Second, 5*time.Millisecond)
	cancel()
	require.NoError(t, <-done)
}

func TestExclusiveGroup_PartitionLookupFails(t *testing.T) {
	t.Parallel()
	var logs lockedBuffer
	h, _ := newExclusiveHandler(t, nil, &logs)
	h.exclusive.partitions = func(string) ([]int32, error) { return nil, errors.New("no metadata") }
	err := h.Setup(&fakeSession{ctx: t.Context(), claims: map[string][]int32{"t": {0}}})
	require.ErrorContains(t, err, "listing partitions of t: no metadata")
}

func TestSharedGroup_ConsumesSomePartitions(t *testing.T) {
	t.Parallel()
	var logs lockedBuffer
	h, out := newExclusiveHandler(t, []int32{0, 1}, &logs)
	h.exclusive = nil
	session := &fakeSession{ctx: t.Context(), claims: map[string][]int32{"t": {0}}}
	require.NoError(t, h.Setup(session))
	assert.True(t, consumeOne(t, h, session, out))
}

func sortedSeeks(s *fakeSession) []string {
	seeks := s.marks()
	slices.SortStableFunc(seeks, func(a, b string) int {
		return strings.Compare(strings.Fields(a)[1], strings.Fields(b)[1])
	})
	return seeks
}
