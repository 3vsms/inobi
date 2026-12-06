// Package connector defines types that implement streams.Source and streams.Sink interfaces.
package connector

import (
	"context"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// Duplicated from github.com/reugn/go-streams/extension

// rotationConfig holds log rotation settings.
type rotationConfig struct {
	maxSizeMB int
	maxFiles  int
	compress  bool
}

// options represents configuration options for standard connectors.
type options struct {
	logger             *slog.Logger
	ctx                context.Context
	ctxCancel          context.CancelFunc
	retryFunc          func(context.Context, func() error) error
	rotation           *rotationConfig
	droppedCounter     prometheus.Counter
	onDrop             func()
	connFailureCounter prometheus.Counter
	deliveredCounter   prometheus.Counter
	rejectedCounter    prometheus.Counter

	startupRetryAttempts int
	startupRetryDelay    time.Duration

	atLeastOnce  bool
	drainTimeout time.Duration
	checkpoints  Checkpoints

	exclusive bool
}

// makeDefaultOptions returns an options with default values.
func makeDefaultOptions() options {
	return options{
		logger:               slog.Default(),
		ctx:                  context.Background(),
		ctxCancel:            func() {},
		retryFunc:            func(_ context.Context, f func() error) error { return f() },
		startupRetryAttempts: startupRetryAttempts,
		startupRetryDelay:    startupRetryDelay,
	}
}

// Opt is a functional option type used to configure an options.
type Opt func(*options)

// WithLogger configures the options with a custom logger.
// If not specified, the default slog.Default() will be used.
func WithLogger(logger *slog.Logger) Opt {
	return func(o *options) {
		o.logger = logger
	}
}

// WithContext configures the options with a context.
// Can be customized in source connectors to gracefully stop streaming data when
// cancelled. For sink connectors, this allows for configuring retry behavior.
//
// Sink connectors can use WithContextCancel to trigger cancellation of the source
// context upon encountering fatal errors.
func WithContext(ctx context.Context) Opt {
	return func(o *options) {
		o.ctx = ctx
	}
}

// WithContextCancel configures the options with a context cancellation function.
// This function should be called when a fatal error occurs in the connector, allowing
// for proper cleanup.
//
// Primarily intended for sink connectors to signal to source connectors that they
// should stop producing data.
// Source connectors should generally ignore this option.
func WithContextCancel(ctxCancel context.CancelFunc) Opt {
	return func(o *options) {
		o.ctxCancel = ctxCancel
	}
}

// WithRetryFunc configures the options with a custom retry function.
// This function will be used to retry operations that fail.
// If not specified, the default implementation will execute the function once
// without retries.
//
// The retry function receives the context and the function to be retried.
// It should handle the retry logic, respecting the context's cancellation signal.
func WithRetryFunc(retryFunc func(context.Context, func() error) error) Opt {
	return func(o *options) {
		o.retryFunc = retryFunc
	}
}

// WithRotation configures size-based file rotation.
// maxSizeMB is the maximum size in megabytes before rotation (0 disables rotation).
// maxFiles is the number of old rotated files to keep.
// compress enables gzip compression of rotated files.
func WithRotation(maxSizeMB, maxFiles int, compress bool) Opt {
	return func(o *options) {
		if maxSizeMB > 0 {
			o.rotation = &rotationConfig{
				maxSizeMB: maxSizeMB,
				maxFiles:  maxFiles,
				compress:  compress,
			}
		}
	}
}

// WithDroppedCounter configures a pre-registered Prometheus counter for
// tracking dropped messages.
func WithDroppedCounter(c prometheus.Counter) Opt {
	return func(o *options) {
		o.droppedCounter = c
	}
}

// WithOnDrop configures a callback for each input line a source drops.
func WithOnDrop(fn func()) Opt {
	return func(o *options) {
		o.onDrop = fn
	}
}

// WithConnectionFailureCounter configures a pre-registered Prometheus counter
// for tracking connection failures.
func WithConnectionFailureCounter(c prometheus.Counter) Opt {
	return func(o *options) {
		o.connFailureCounter = c
	}
}

// WithDeliveredCounter configures a pre-registered Prometheus counter
// for tracking successfully delivered messages.
func WithDeliveredCounter(c prometheus.Counter) Opt {
	return func(o *options) {
		o.deliveredCounter = c
	}
}

// WithRejectedCounter configures a pre-registered Prometheus counter
// for tracking messages rejected by the sink (poison messages).
func WithRejectedCounter(c prometheus.Counter) Opt {
	return func(o *options) {
		o.rejectedCounter = c
	}
}

// WithStartupRetry configures startup connectivity check parameters.
func WithStartupRetry(attempts int, delay time.Duration) Opt {
	return func(o *options) {
		o.startupRetryAttempts = attempts
		o.startupRetryDelay = delay
	}
}

// WithExclusiveGroup makes a Kafka source consume only while its consumer group
// session has every partition of its topics. A session with fewer partitions
// means another member holds the rest, such as one left by a crashed instance
// until its session times out; the source then waits for the next rebalance.
func WithExclusiveGroup() Opt {
	return func(o *options) {
		o.exclusive = true
	}
}

// WithAtLeastOnce makes a Kafka source emit tracked messages (ack.Message),
// and commit offsets only as checkpoints commit them: see KafkaSource.Pause.
// When a partition is released, the source waits up to drainTimeout for its
// in-flight messages, then for a checkpoint that includes them.
func WithAtLeastOnce(drainTimeout time.Duration, checkpoints Checkpoints) Opt {
	return func(o *options) {
		o.atLeastOnce = true
		o.drainTimeout = drainTimeout
		o.checkpoints = checkpoints
	}
}
