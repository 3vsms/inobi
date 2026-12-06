package engine

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/3vsms/inobi/internal/connector"
	"github.com/3vsms/inobi/internal/state"
)

type fakePausable struct {
	mu       sync.Mutex
	offsets  map[connector.TopicPartition]int64
	pauseErr error
	pauses   int
	resumes  int
	marked   []map[connector.TopicPartition]int64
	onPause  func()
}

func (f *fakePausable) Pause(context.Context) (map[connector.TopicPartition]int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pauses++
	if f.onPause != nil {
		f.onPause()
	}
	return f.offsets, f.pauseErr
}

func (f *fakePausable) Resume() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.resumes++
}

func (*fakePausable) CaughtUp() bool { return true }

func (f *fakePausable) Mark(committed map[connector.TopicPartition]int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.marked = append(f.marked, committed)
}

func newTestCheckpointer(t *testing.T, dir string, interval time.Duration) (*checkpointer, *state.DB, *metrics) {
	t.Helper()
	db, err := state.Open(state.Options{Dir: dir, ManualCommit: true})
	require.NoError(t, err)
	m := newMetrics(prometheus.NewRegistry())
	return newCheckpointer(db, "g", interval, time.Second, slog.Default(), m), db, m
}

func metricValue(t *testing.T, c prometheus.Metric) *dto.Metric {
	t.Helper()
	var m dto.Metric
	require.NoError(t, c.Write(&m))
	return &m
}

var tp0 = connector.TopicPartition{Topic: "events", Partition: 0}

func TestCheckpointer_CommitsStateWithOffsets(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	c, db, m := newTestCheckpointer(t, dir, time.Hour)
	src := &fakePausable{offsets: map[connector.TopicPartition]int64{tp0: 7}}
	go c.run(src)

	require.NoError(t, db.KV(1).Set("k", "committed", 0))
	require.NoError(t, c.Checkpoint(t.Context()))
	assert.Equal(t, []map[connector.TopicPartition]int64{{tp0: 7}}, src.marked, "offsets are marked once committed")
	assert.Equal(t, 1, src.resumes)
	assert.Equal(t, uint64(1), metricValue(t, m.checkpointPause).GetHistogram().GetSampleCount())

	require.NoError(t, db.KV(1).Set("k", "uncommitted", 0))
	c.halt()
	require.NoError(t, db.Close())

	c, db, _ = newTestCheckpointer(t, dir, time.Hour)
	defer db.Close() //nolint:errcheck
	next, ok, err := c.Offset(tp0)
	require.NoError(t, err)
	assert.True(t, ok)
	assert.Equal(t, int64(7), next)
	v, err := db.KV(1).Get("k")
	require.NoError(t, err)
	assert.Equal(t, "committed", v, "state matches the offsets")
	_, ok, err = c.Offset(connector.TopicPartition{Topic: "events", Partition: 1})
	require.NoError(t, err)
	assert.False(t, ok)
}

func TestCheckpointer_FailedPauseCommitsNothing(t *testing.T) {
	t.Parallel()
	c, db, m := newTestCheckpointer(t, t.TempDir(), time.Hour)
	defer db.Close() //nolint:errcheck
	src := &fakePausable{offsets: map[connector.TopicPartition]int64{tp0: 7}, pauseErr: context.DeadlineExceeded}
	go c.run(src)
	defer c.halt()
	before := db.Committed()
	require.ErrorIs(t, c.Checkpoint(t.Context()), context.DeadlineExceeded)
	assert.Equal(t, 1, src.resumes)
	assert.Empty(t, src.marked)
	assert.Equal(t, before, db.Committed())
	_, ok, err := c.Offset(tp0)
	require.NoError(t, err)
	assert.False(t, ok)
	assert.InDelta(t, 1, metricValue(t, m.checkpointsFailed).GetCounter().GetValue(), 0)
}

func TestCheckpointer_CoalescesRequests(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		c, db, _ := newTestCheckpointer(t, t.TempDir(), time.Hour)
		defer db.Close() //nolint:errcheck
		release := make(chan struct{})
		src := &fakePausable{offsets: map[connector.TopicPartition]int64{tp0: 1}}
		src.onPause = func() {
			if src.pauses == 1 {
				<-release
			}
		}
		go c.run(src)
		defer c.halt()

		errs := make(chan error, 4)
		request := func() { errs <- c.Checkpoint(t.Context()) }
		go request()
		synctest.Wait()
		for range 3 {
			go request()
		}
		synctest.Wait()
		close(release)
		for range 4 {
			require.NoError(t, <-errs)
		}
		c.halt()
		assert.Equal(t, 2, src.pauses, "one checkpoint for the first request, one for the other three")
	})
}

func TestCheckpointer_StoppedRefusesRequests(t *testing.T) {
	t.Parallel()
	c, db, _ := newTestCheckpointer(t, t.TempDir(), time.Hour)
	defer db.Close() //nolint:errcheck
	go c.run(&fakePausable{})
	c.halt()
	assert.ErrorIs(t, c.Checkpoint(t.Context()), errCheckpointerStopped)
}

func TestCheckpointer_TakesCheckpointsEveryInterval(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const interval = time.Minute
		c, db, _ := newTestCheckpointer(t, t.TempDir(), interval)
		defer db.Close() //nolint:errcheck
		src := &fakePausable{offsets: map[connector.TopicPartition]int64{tp0: 3}}
		go c.run(src)
		time.Sleep(3*interval + time.Second)
		synctest.Wait()
		c.halt()
		assert.Equal(t, 3, src.pauses)
	})
}
