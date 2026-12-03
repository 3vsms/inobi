package connector

import (
	"bufio"
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSocketSink_TCP(t *testing.T) {
	t.Parallel()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { ln.Close() })

	sink, err := NewSocketSink(
		SocketSinkConfig{Mode: "tcp", Address: ln.Addr().String()},
		WithContext(t.Context()),
	)
	require.NoError(t, err)

	conn, err := ln.Accept()
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })

	want := []string{
		`{"user":"alice","action":"login"}`,
		`{"user":"bob","action":"logout"}`,
	}
	for _, msg := range want {
		sink.In() <- msg
	}

	scanner := bufio.NewScanner(conn)
	for i, expected := range want {
		require.True(t, scanner.Scan(), "message %d: scanner stopped early: %v", i, scanner.Err())
		assert.Equal(t, expected, scanner.Text(), "message %d", i)
	}

	close(sink.in)
	sink.AwaitCompletion()
}

func TestSocketSink_TCP_BytesAndStringer(t *testing.T) {
	t.Parallel()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { ln.Close() })

	sink, err := NewSocketSink(
		SocketSinkConfig{Mode: "tcp", Address: ln.Addr().String()},
		WithContext(t.Context()),
	)
	require.NoError(t, err)

	conn, err := ln.Accept()
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })

	sink.In() <- []byte(`{"bytes":true}`)
	sink.In() <- testStringer{s: `{"stringer":true}`}

	scanner := bufio.NewScanner(conn)

	require.True(t, scanner.Scan(), "expected bytes message")
	assert.Equal(t, `{"bytes":true}`, scanner.Text())

	require.True(t, scanner.Scan(), "expected stringer message")
	assert.Equal(t, `{"stringer":true}`, scanner.Text())

	close(sink.in)
	sink.AwaitCompletion()
}

type testStringer struct{ s string }

func (ts testStringer) String() string { return ts.s }

func TestSocketSink_Unix(t *testing.T) {
	t.Parallel()

	if runtime.GOOS == "windows" {
		t.Skip("unix sockets not reliably supported on Windows")
	}

	sockPath := filepath.Join(t.TempDir(), "test.sock")
	ln, err := net.Listen("unix", sockPath)
	require.NoError(t, err)
	t.Cleanup(func() { ln.Close() })

	sink, err := NewSocketSink(
		SocketSinkConfig{Mode: "unix", Path: sockPath},
		WithContext(t.Context()),
	)
	require.NoError(t, err)

	conn, err := ln.Accept()
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })

	want := `{"source":"unix"}`
	sink.In() <- want

	scanner := bufio.NewScanner(conn)
	require.True(t, scanner.Scan(), "scanner stopped early")
	assert.Equal(t, want, scanner.Text())

	close(sink.in)
	sink.AwaitCompletion()
}

func TestSocketSink_FailsOnStartup(t *testing.T) {
	t.Parallel()

	_, err := NewSocketSink(
		SocketSinkConfig{Mode: "tcp", Address: "127.0.0.1:1"},
		WithContext(t.Context()),
		WithStartupRetry(1, 0),
	)
	require.Error(t, err, "expected error when remote is unreachable")
}

func TestSocketSink_AllowStartupFailure(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())

	sink, err := NewSocketSink(
		SocketSinkConfig{
			Mode:                "tcp",
			Address:             "127.0.0.1:1",
			AllowStartupFailure: true,
		},
		WithContext(ctx),
		WithStartupRetry(1, 0),
	)
	require.NoError(t, err, "expected no error with AllowStartupFailure")

	cancel()
	close(sink.in)

	done := make(chan struct{})
	go func() {
		sink.AwaitCompletion()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		require.Fail(t, "timed out waiting for completion")
	}
}

func TestSocketSink_Reconnect(t *testing.T) {
	t.Parallel()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := ln.Addr().String()
	ln.Close()

	sink, err := NewSocketSink(
		SocketSinkConfig{
			Mode:                "tcp",
			Address:             addr,
			AllowStartupFailure: true,
		},
		WithContext(t.Context()),
		WithStartupRetry(1, 0),
	)
	require.NoError(t, err)

	ln2, err := net.Listen("tcp", addr)
	require.NoError(t, err, "failed to re-listen")
	t.Cleanup(func() { ln2.Close() })

	conn, err := ln2.Accept()
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })

	sink.In() <- `{"after":"reconnect"}`

	scanner := bufio.NewScanner(conn)
	conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	require.True(t, scanner.Scan(), "failed to read message after reconnect: %v", scanner.Err())
	assert.JSONEq(t, `{"after":"reconnect"}`, scanner.Text())

	close(sink.in)
	sink.AwaitCompletion()
}

func TestSocketSink_TLS(t *testing.T) {
	t.Parallel()

	serverCert, serverKey := generateSelfSignedCert(t)
	cert, err := tls.X509KeyPair(serverCert, serverKey)
	require.NoError(t, err)

	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS12,
	})
	require.NoError(t, err)
	t.Cleanup(func() { ln.Close() })

	type acceptResult struct {
		conn net.Conn
		err  error
	}
	acceptCh := make(chan acceptResult, 1)
	go func() {
		c, e := ln.Accept()
		if e == nil {
			tc, ok := c.(*tls.Conn)
			if !ok {
				e = fmt.Errorf("expected *tls.Conn, got %T", c)
			} else {
				e = tc.Handshake()
			}
		}
		acceptCh <- acceptResult{c, e}
	}()

	sink, err := NewSocketSink(
		SocketSinkConfig{
			Mode:    "tcp",
			Address: ln.Addr().String(),
			TLS: &ClientTLSConfig{
				Enabled:    true,
				SkipVerify: true,
			},
		},
		WithContext(t.Context()),
	)
	require.NoError(t, err)

	result := <-acceptCh
	require.NoError(t, result.err)
	conn := result.conn
	t.Cleanup(func() { conn.Close() })

	want := `{"secure":"data"}`
	sink.In() <- want

	scanner := bufio.NewScanner(conn)
	require.True(t, scanner.Scan(), "scanner stopped early")
	assert.Equal(t, want, scanner.Text())

	close(sink.in)
	sink.AwaitCompletion()
}

func TestSocketSink_ContextCancel(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { ln.Close() })

	sink, err := NewSocketSink(
		SocketSinkConfig{Mode: "tcp", Address: ln.Addr().String()},
		WithContext(ctx),
	)
	require.NoError(t, err)

	conn, err := ln.Accept()
	require.NoError(t, err)
	conn.Close()

	cancel()
	close(sink.in)

	done := make(chan struct{})
	go func() {
		sink.AwaitCompletion()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		require.Fail(t, "timed out waiting for sink completion after context cancel")
	}
}

func TestSocketSink_ConcurrentWrites(t *testing.T) {
	t.Parallel()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { ln.Close() })

	sink, err := NewSocketSink(
		SocketSinkConfig{Mode: "tcp", Address: ln.Addr().String()},
		WithContext(t.Context()),
	)
	require.NoError(t, err)

	conn, err := ln.Accept()
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })

	const numWriters = 10
	const msgsPerWriter = 5

	var wg sync.WaitGroup
	for i := range numWriters {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := range msgsPerWriter {
				sink.In() <- fmt.Sprintf(`{"writer":%d,"msg":%d}`, id, j)
			}
		}(i)
	}

	go func() {
		wg.Wait()
		close(sink.in)
	}()

	scanner := bufio.NewScanner(conn)
	conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	received := 0
	for scanner.Scan() {
		received++
		conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("scanner error: %v", err)
	}

	expected := numWriters * msgsPerWriter
	assert.Equal(t, expected, received)

	sink.AwaitCompletion()
}
