package connector

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"time"
)

const socketDialTimeout = 5 * time.Second

type SocketSinkConfig struct {
	Mode    string
	Address string
	Path    string

	AllowStartupFailure bool
	BufferMode          string

	TLS *ClientTLSConfig
}

type ClientTLSConfig struct {
	Enabled    bool
	SkipVerify bool
	CertFile   string
	KeyFile    string
	CAFile     string
}

type SocketSink struct {
	mode       string
	address    string
	bufferMode string
	tlsCfg     *tls.Config

	in   chan any
	done chan struct{}
	opts options
}

func NewSocketSink(cfg SocketSinkConfig, opts ...Opt) (*SocketSink, error) {
	sink := &SocketSink{
		mode:       cfg.Mode,
		address:    networkAddress(cfg),
		bufferMode: cfg.BufferMode,
		in:         make(chan any),
		done:       make(chan struct{}),
		opts:       makeDefaultOptions(),
	}
	for _, opt := range opts {
		opt(&sink.opts)
	}

	if cfg.TLS != nil && cfg.TLS.Enabled {
		tc, err := NewClientTLS(cfg.TLS)
		if err != nil {
			return nil, fmt.Errorf("socket sink TLS: %w", err)
		}
		sink.tlsCfg = tc
	}

	conn, err := sink.dialWithStartupRetry()
	if err != nil {
		if !cfg.AllowStartupFailure {
			return nil, fmt.Errorf("socket sink: failed to connect on startup: %w", err)
		}
		sink.opts.logger.Warn("socket sink: failed to connect on startup, continuing",
			slog.Any("error", err))
	}

	go sink.process(conn)
	return sink, nil
}

func (ss *SocketSink) dialWithStartupRetry() (net.Conn, error) {
	var lastErr error
	for attempt := range ss.opts.startupRetryAttempts {
		conn, err := ss.dial()
		if err == nil {
			return conn, nil
		}
		lastErr = err
		if attempt < ss.opts.startupRetryAttempts-1 {
			select {
			case <-ss.opts.ctx.Done():
				return nil, lastErr
			case <-time.After(ss.opts.startupRetryDelay):
			}
		}
	}
	conn, err := ss.dial()
	if err != nil {
		return nil, err
	}
	return conn, nil
}

func networkAddress(cfg SocketSinkConfig) string {
	if cfg.Mode == "unix" {
		return cfg.Path
	}
	return cfg.Address
}

func (ss *SocketSink) dial() (net.Conn, error) {
	dialer := &net.Dialer{Timeout: socketDialTimeout}
	if ss.tlsCfg != nil {
		return tls.DialWithDialer(dialer, ss.mode, ss.address, ss.tlsCfg)
	}
	return dialer.Dial(ss.mode, ss.address)
}

func (ss *SocketSink) retryCfg() retryCfg {
	return retryCfg{
		ctx:            ss.opts.ctx.Done,
		logger:         ss.opts.logger,
		failureCounter: ss.opts.connFailureCounter,
		sinkType:       "socket",
		target:         ss.address,
		bufferMode:     ss.bufferMode,
	}
}

func (ss *SocketSink) reconnect() net.Conn {
	var conn net.Conn
	result, _ := retryUntilSuccess(ss.retryCfg(), func() error {
		c, err := ss.dial()
		if err != nil {
			return err
		}
		conn = c
		return nil
	}, nil)
	if result != retrySuccess {
		return nil
	}
	return conn
}

func (ss *SocketSink) process(conn net.Conn) {
	defer close(ss.done)

	if conn == nil {
		conn = ss.reconnect()
		if conn == nil {
			drainChan(ss.in)
			return
		}
	}

	for element := range ss.in {
		msg := toString(element)
		if msg == "" {
			continue
		}

		for {
			if err := ss.write(conn, msg); err == nil {
				if ss.opts.deliveredCounter != nil {
					ss.opts.deliveredCounter.Inc()
				}
				break
			}
			conn.Close()
			conn = ss.reconnect()
			if conn == nil {
				drainChan(ss.in)
				return
			}
		}
	}
	conn.Close()
}

func (ss *SocketSink) write(conn net.Conn, msg string) error {
	stop := context.AfterFunc(ss.opts.ctx, func() {
		conn.SetWriteDeadline(time.Now())
	})
	defer stop()
	_, err := conn.Write([]byte(msg + "\n"))
	return err
}

func toString(element any) string {
	switch v := element.(type) {
	case string:
		return v
	case []byte:
		return string(v)
	case fmt.Stringer:
		return v.String()
	default:
		return ""
	}
}

func (ss *SocketSink) In() chan<- any {
	return ss.in
}

func (ss *SocketSink) AwaitCompletion() {
	<-ss.done
}

func NewClientTLS(cfg *ClientTLSConfig) (*tls.Config, error) {
	tlsCfg := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: cfg.SkipVerify, //nolint:gosec
	}

	if cfg.CertFile != "" && cfg.KeyFile != "" {
		cert, err := tls.LoadX509KeyPair(cfg.CertFile, cfg.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("failed to load client certificate: %w", err)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	}

	if cfg.CAFile != "" {
		caPEM, err := os.ReadFile(cfg.CAFile)
		if err != nil {
			return nil, fmt.Errorf("failed to read CA file: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caPEM) {
			return nil, errors.New("failed to parse CA certificate")
		}
		tlsCfg.RootCAs = pool
	}

	return tlsCfg, nil
}
