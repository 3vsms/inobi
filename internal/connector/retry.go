package connector

import (
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

const (
	retryInitialBackoff = 100 * time.Millisecond
	retryBackoffStep    = time.Second
	retryMaxBackoff     = 10 * time.Second
	retryMaxJitter      = 200 * time.Millisecond
)

type retryCfg struct {
	ctx            func() <-chan struct{}
	logger         *slog.Logger
	failureCounter prometheus.Counter
	sinkType       string
	target         string
	bufferMode     string
}

type retryResult int

const (
	retrySuccess retryResult = iota
	retryTerminal
	retryCancelled
)

// retryUntilSuccess calls fn repeatedly with linear backoff until it succeeds,
// returns a terminal error, or the context is cancelled.
// If isTerminal is non-nil and returns true for an error, the loop exits with retryTerminal
// and the error is returned via the error pointer.
func retryUntilSuccess(cfg retryCfg, fn func() error, isTerminal func(error) bool) (retryResult, error) {
	err := fn()
	if err == nil {
		return retrySuccess, nil
	}
	if isTerminal != nil && isTerminal(err) {
		return retryTerminal, err
	}

	cfg.logger.Warn("delivery failed, retrying",
		slog.String("sink_type", cfg.sinkType),
		slog.String("target", cfg.target),
		slog.String("buffer_mode", cfg.bufferMode),
		slog.Any("error", err))
	if cfg.failureCounter != nil {
		cfg.failureCounter.Inc()
	}

	backoff := retryInitialBackoff
	for {
		select {
		case <-cfg.ctx():
			return retryCancelled, nil
		default:
		}

		jitter := time.Duration(rand.Int64N(int64(retryMaxJitter))) //nolint:gosec
		sleep := backoff + jitter

		select {
		case <-cfg.ctx():
			return retryCancelled, nil
		case <-time.After(sleep):
		}

		backoff = min(backoff+retryBackoffStep, retryMaxBackoff)

		err := fn()
		if err == nil {
			cfg.logger.Info("delivery recovered",
				slog.String("sink_type", cfg.sinkType),
				slog.String("target", cfg.target))
			return retrySuccess, nil
		}
		if isTerminal != nil && isTerminal(err) {
			return retryTerminal, err
		}
		if cfg.failureCounter != nil {
			cfg.failureCounter.Inc()
		}
	}
}

const (
	startupRetryAttempts = 10
	startupRetryDelay    = 3 * time.Second
)

// checkStartupConnectivity attempts a TCP dial to verify connectivity at startup.
func checkStartupConnectivity(ctx func() <-chan struct{}, attempts int, delay time.Duration, dial func() error) error {
	for attempt := range attempts {
		if err := dial(); err == nil {
			return nil
		}
		if attempt < attempts-1 {
			select {
			case <-ctx():
				return nil
			case <-time.After(delay):
			}
		}
	}
	return dial()
}
