package connector

import (
	"bufio"
	"crypto/tls"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"

	"github.com/3vsms/inobi/internal/streams"
	"github.com/3vsms/inobi/internal/streams/flow"
)

const DefaultMaxLineLength = 64 * 1024 // 64 KB

type SocketSourceConfig struct {
	Mode           string
	Address        string
	Path           string
	MaxConnections int
	MaxLineLength  int
	TLS            *tls.Config
}

type SocketSource struct {
	listener net.Listener
	out      chan any
	connWg   sync.WaitGroup
	connCnt  atomic.Int64
	maxConns int
	maxLine  int

	opts options
}

func NewSocketSource(cfg SocketSourceConfig, opts ...Opt) (*SocketSource, error) {
	if cfg.MaxLineLength <= 0 {
		cfg.MaxLineLength = DefaultMaxLineLength
	}

	ss := &SocketSource{
		out:      make(chan any),
		maxConns: cfg.MaxConnections,
		maxLine:  cfg.MaxLineLength,
		opts:     makeDefaultOptions(),
	}
	for _, opt := range opts {
		opt(&ss.opts)
	}

	listener, err := ss.createListener(cfg)
	if err != nil {
		close(ss.out)
		return nil, fmt.Errorf("socket source: %w", err)
	}
	ss.listener = listener

	go ss.acceptLoop()
	go ss.watchContext()
	return ss, nil
}

func (ss *SocketSource) watchContext() {
	<-ss.opts.ctx.Done()
	ss.listener.Close()
}

func (ss *SocketSource) createListener(cfg SocketSourceConfig) (net.Listener, error) {
	switch cfg.Mode {
	case "tcp":
		ln, err := net.Listen("tcp", cfg.Address)
		if err != nil {
			return nil, fmt.Errorf("failed to listen on %s: %w", cfg.Address, err)
		}
		if cfg.TLS != nil {
			ln = tls.NewListener(ln, cfg.TLS)
		}
		return ln, nil
	case "unix":
		ln, err := net.Listen("unix", cfg.Path)
		if err != nil {
			return nil, fmt.Errorf("failed to listen on %s: %w", cfg.Path, err)
		}
		return ln, nil
	default:
		return nil, fmt.Errorf("unsupported socket mode: %q", cfg.Mode)
	}
}

func (ss *SocketSource) acceptLoop() {
	defer func() {
		ss.connWg.Wait()
		close(ss.out)
	}()

	for {
		conn, err := ss.listener.Accept()
		if err != nil {
			select {
			case <-ss.opts.ctx.Done():
				return
			default:
			}
			ss.opts.logger.Error("socket source: accept error", "error", err)
			return
		}

		if ss.maxConns > 0 && int(ss.connCnt.Load()) >= ss.maxConns {
			ss.opts.logger.Warn("socket source: connection limit reached, rejecting",
				slog.String("remote", conn.RemoteAddr().String()))
			conn.Close()
			continue
		}

		ss.connCnt.Add(1)
		ss.connWg.Add(1)
		go ss.handleConn(conn)
	}
}

func (ss *SocketSource) handleConn(conn net.Conn) {
	defer func() {
		conn.Close()
		ss.connCnt.Add(-1)
		ss.connWg.Done()
	}()

	remote := conn.RemoteAddr().String()
	ss.opts.logger.Debug("socket source: connection accepted", slog.String("remote", remote))

	scanner := bufio.NewScanner(conn)
	scanner.Buffer(make([]byte, 0, 64*1024), ss.maxLine)

	for scanner.Scan() {
		select {
		case <-ss.opts.ctx.Done():
			return
		default:
		}
		text := scanner.Text()
		if len(text) == 0 {
			continue
		}
		ss.out <- text
	}

	if err := scanner.Err(); err != nil {
		select {
		case <-ss.opts.ctx.Done():
		default:
			ss.opts.logger.Error("socket source: read error",
				slog.String("remote", remote),
				slog.Any("error", err))
		}
	}
	ss.opts.logger.Debug("socket source: connection closed", slog.String("remote", remote))
}

func (ss *SocketSource) Addr() net.Addr {
	return ss.listener.Addr()
}

func (ss *SocketSource) Via(operator streams.Flow) streams.Flow {
	flow.DoStream(ss, operator)
	return operator
}

func (ss *SocketSource) Out() <-chan any {
	return ss.out
}
