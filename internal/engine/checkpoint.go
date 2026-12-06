package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/3vsms/inobi/internal/connector"
	"github.com/3vsms/inobi/internal/state"
)

// Under at-least-once delivery, state and input offsets are checkpointed
// together.

type pausableSource interface {
	Pause(ctx context.Context) (map[connector.TopicPartition]int64, error)
	Resume()
	Mark(committed map[connector.TopicPartition]int64)
	CaughtUp() bool
}

var errCheckpointerStopped = errors.New("checkpointer stopped")

type checkpointer struct {
	db       *state.DB
	group    string
	interval time.Duration
	drain    time.Duration
	logger   *slog.Logger

	requests chan chan error
	stop     chan struct{}
	done     chan struct{}
	failing  bool

	windows []*aggWindow
	pending []windowSnap

	pause   prometheus.Observer
	failed  prometheus.Counter
	stopped sync.Once
}

func newCheckpointer(db *state.DB, group string, interval, drain time.Duration,
	logger *slog.Logger, m *metrics) *checkpointer {
	return &checkpointer{
		db: db, group: group, interval: interval, drain: drain, logger: logger,
		requests: make(chan chan error),
		stop:     make(chan struct{}),
		done:     make(chan struct{}),
		pause:    m.checkpointPause,
		failed:   m.checkpointsFailed,
	}
}

func (c *checkpointer) offsetID(tp connector.TopicPartition) string {
	return "kafka:" + c.group + "/" + tp.String()
}

func (c *checkpointer) Offset(tp connector.TopicPartition) (int64, bool, error) {
	var next int64
	found, err := c.db.Sources().Load(c.offsetID(tp), &next)
	return next, found, err
}

func (c *checkpointer) Checkpoint(ctx context.Context) error {
	reply := make(chan error, 1)
	select {
	case c.requests <- reply:
	case <-c.done:
		return errCheckpointerStopped
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case err := <-reply:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *checkpointer) run(source pausableSource) {
	defer close(c.done)
	ticker := time.NewTicker(c.interval)
	defer ticker.Stop()
	for {
		var waiting []chan error
		select {
		case <-ticker.C:
		case r := <-c.requests:
			waiting = append(waiting, r)
		case <-c.stop:
			return
		}
	more:
		for {
			select {
			case r := <-c.requests:
				waiting = append(waiting, r)
			default:
				break more
			}
		}
		err := c.take(source)
		for _, r := range waiting {
			r <- err
		}
	}
}

func (c *checkpointer) halt() {
	c.stopped.Do(func() { close(c.stop) })
	<-c.done
}

func (c *checkpointer) take(source pausableSource) error {
	ctx, cancel := context.WithTimeout(context.Background(), c.drain)
	defer cancel()
	err := c.checkpoint(ctx, source)
	if err != nil {
		c.failed.Inc()
		if !c.failing {
			c.logger.Warn("checkpoint failed, retrying every interval", "error", err)
		}
		c.failing = true
		return err
	}
	if c.failing {
		c.logger.Info("checkpoints resumed")
		c.failing = false
	}
	return nil
}

func (c *checkpointer) checkpoint(ctx context.Context, source pausableSource) error {
	start := time.Now()
	resume := func() {
		source.Resume()
		c.pause.Observe(time.Since(start).Seconds())
	}
	offsets, err := source.Pause(ctx)
	if err == nil {
		err = c.saveOffsets(offsets)
	}
	var (
		snaps          []windowSnap
		releaseWindows = func() {}
	)
	if err == nil {
		snaps, releaseWindows, err = holdWindows(ctx, c.windows)
	}
	if err == nil {
		err = awaitOutputs(ctx, snaps)
	}
	if err != nil {
		c.pending = append(c.pending, snaps...)
		releaseWindows()
		resume()
		return err
	}
	ts, write := c.db.Cut(windowChanges(c.pending, snaps))
	releaseWindows()
	resume()

	if err := write(); err != nil {
		c.pending = append(c.pending, snaps...)
		return fmt.Errorf("writing state: %w", err)
	}
	c.pending = nil
	if err := c.db.Commit(ts); err != nil {
		return fmt.Errorf("committing state: %w", err)
	}
	source.Mark(offsets)
	return nil
}

func (c *checkpointer) saveOffsets(offsets map[connector.TopicPartition]int64) error {
	for tp, next := range offsets {
		if err := c.db.Sources().Save(c.offsetID(tp), next); err != nil {
			return fmt.Errorf("saving offset of %s: %w", tp, err)
		}
	}
	return nil
}
