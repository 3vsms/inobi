package connector

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const httpDefaultTimeout = 10 * time.Second

type HTTPSinkConfig struct {
	URI                 string
	Method              string
	Headers             map[string]string
	Timeout             time.Duration
	TLS                 *ClientTLSConfig
	AllowStartupFailure bool
	BufferMode          string
}

type HTTPSink struct {
	client  *http.Client
	uri     string
	method  string
	headers map[string]string

	bufferMode string
	in         chan any
	done       chan struct{}
	opts       options
}

func NewHTTPSink(cfg HTTPSinkConfig, opts ...Opt) (*HTTPSink, error) {
	if cfg.Method == "" {
		cfg.Method = http.MethodPost
	}
	if cfg.Timeout == 0 {
		cfg.Timeout = httpDefaultTimeout
	}

	transport := http.DefaultTransport.(*http.Transport).Clone() //nolint:forcetypeassert
	if cfg.TLS != nil && cfg.TLS.Enabled {
		tc, err := NewClientTLS(cfg.TLS)
		if err != nil {
			return nil, fmt.Errorf("http sink TLS: %w", err)
		}
		transport.TLSClientConfig = tc
	}

	sink := &HTTPSink{
		client: &http.Client{
			Timeout:   cfg.Timeout,
			Transport: transport,
		},
		uri:        cfg.URI,
		method:     cfg.Method,
		headers:    cfg.Headers,
		bufferMode: cfg.BufferMode,
		in:         make(chan any),
		done:       make(chan struct{}),
		opts:       makeDefaultOptions(),
	}
	for _, opt := range opts {
		opt(&sink.opts)
	}

	if err := sink.checkStartup(); err != nil {
		if !cfg.AllowStartupFailure {
			return nil, fmt.Errorf("http sink: failed to connect on startup: %w", err)
		}
		sink.opts.logger.Warn("http sink: failed to connect on startup, continuing",
			slog.String("uri", cfg.URI),
			slog.Any("error", err))
	}

	go sink.process()
	return sink, nil
}

func (hs *HTTPSink) checkStartup() error {
	parsed, err := url.Parse(hs.uri)
	if err != nil {
		return fmt.Errorf("invalid URI: %w", err)
	}
	host := parsed.Host
	if !strings.Contains(host, ":") {
		if parsed.Scheme == "https" {
			host += ":443"
		} else {
			host += ":80"
		}
	}
	return checkStartupConnectivity(hs.opts.ctx.Done, hs.opts.startupRetryAttempts, hs.opts.startupRetryDelay, func() error {
		conn, dialErr := net.DialTimeout("tcp", host, socketDialTimeout)
		if dialErr != nil {
			return dialErr
		}
		conn.Close()
		return nil
	})
}

func (hs *HTTPSink) retryCfg() retryCfg {
	return retryCfg{
		ctx:            hs.opts.ctx.Done,
		logger:         hs.opts.logger,
		failureCounter: hs.opts.connFailureCounter,
		sinkType:       "http",
		target:         hs.uri,
		bufferMode:     hs.bufferMode,
	}
}

func (hs *HTTPSink) process() {
	defer close(hs.done)

	for element := range hs.in {
		body := toString(element)
		if body == "" {
			continue
		}

		result, err := retryUntilSuccess(hs.retryCfg(), func() error {
			return hs.send(body)
		}, isPoisonMessage)

		switch result {
		case retrySuccess:
			if hs.opts.deliveredCounter != nil {
				hs.opts.deliveredCounter.Inc()
			}
		case retryTerminal:
			hs.opts.logger.Error("message rejected by sink",
				slog.String("sink_type", "http"),
				slog.String("target", hs.uri),
				slog.Any("error", err),
				slog.Int("payload_size", len(body)))
			hs.opts.logger.Debug("rejected message payload",
				slog.String("sink_type", "http"),
				slog.String("target", hs.uri),
				slog.String("payload", body))
			if hs.opts.rejectedCounter != nil {
				hs.opts.rejectedCounter.Inc()
			}
		case retryCancelled:
			drainChan(hs.in)
			return
		}
	}
}

func (hs *HTTPSink) send(body string) error {
	reqCtx, cancel := context.WithTimeout(hs.opts.ctx, hs.client.Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(
		reqCtx, hs.method, hs.uri, strings.NewReader(body))
	if err != nil {
		return fmt.Errorf("creating request: %w", err)
	}
	for k, v := range hs.headers {
		req.Header.Set(k, v)
	}
	if req.Header.Get("Content-Type") == "" {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := hs.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()        //nolint:errcheck
	io.Copy(io.Discard, resp.Body) //nolint:errcheck

	if resp.StatusCode >= 400 {
		return &httpStatusError{statusCode: resp.StatusCode, status: resp.Status}
	}
	return nil
}

type httpStatusError struct {
	statusCode int
	status     string
}

func (e *httpStatusError) Error() string {
	return "HTTP " + e.status
}

func isPoisonMessage(err error) bool {
	var he *httpStatusError
	if !errors.As(err, &he) {
		return false
	}
	return he.statusCode == http.StatusBadRequest ||
		he.statusCode == http.StatusRequestEntityTooLarge ||
		he.statusCode == http.StatusUnprocessableEntity
}

func (hs *HTTPSink) In() chan<- any {
	return hs.in
}

func (hs *HTTPSink) AwaitCompletion() {
	<-hs.done
}
