package connector

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSocketSource_TCP(t *testing.T) {
	t.Parallel()

	src, err := NewSocketSource(
		SocketSourceConfig{Mode: "tcp", Address: "127.0.0.1:0"},
		WithContext(t.Context()),
	)
	require.NoError(t, err)

	conn, err := net.Dial("tcp", src.Addr().String())
	require.NoError(t, err)

	want := []string{
		`{"user":"alice","action":"login"}`,
		`{"user":"bob","action":"logout"}`,
	}
	for _, line := range want {
		writeLine(t, conn, line)
	}
	conn.Close()

	for i, expected := range want {
		select {
		case got := <-src.Out():
			assert.Equal(t, expected, got)
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for message %d", i)
		}
	}
}

func TestSocketSource_TCP_MultipleConnections(t *testing.T) {
	t.Parallel()

	src, err := NewSocketSource(
		SocketSourceConfig{Mode: "tcp", Address: "127.0.0.1:0"},
		WithContext(t.Context()),
	)
	require.NoError(t, err)

	const numConns = 5
	for i := range numConns {
		conn, err := net.Dial("tcp", src.Addr().String())
		require.NoError(t, err)
		writeLine(t, conn, fmt.Sprintf(`{"conn":%d}`, i))
		conn.Close()
	}

	received := 0
	timeout := time.After(3 * time.Second)
	for received < numConns {
		select {
		case msg := <-src.Out():
			s, ok := msg.(string)
			require.True(t, ok, "expected string, got %T", msg)
			assert.True(t, strings.HasPrefix(s, `{"conn":`))
			received++
		case <-timeout:
			t.Fatalf("timed out: received %d/%d messages", received, numConns)
		}
	}
}

func TestSocketSource_TCP_ConnectionLimit(t *testing.T) {
	t.Parallel()

	src, err := NewSocketSource(
		SocketSourceConfig{
			Mode:           "tcp",
			Address:        "127.0.0.1:0",
			MaxConnections: 1,
		},
		WithContext(t.Context()),
	)
	require.NoError(t, err)

	conn1, err := net.Dial("tcp", src.Addr().String())
	require.NoError(t, err)
	t.Cleanup(func() { conn1.Close() })

	writeLine(t, conn1, `{"msg":"first"}`)
	select {
	case <-src.Out():
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for first message")
	}

	conn2, err := net.Dial("tcp", src.Addr().String())
	require.NoError(t, err)
	t.Cleanup(func() { conn2.Close() })

	// Give the server time to reject
	time.Sleep(100 * time.Millisecond)

	conn2.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
	buf := make([]byte, 1)
	_, readErr := conn2.Read(buf)
	assert.Error(t, readErr)
}

func TestSocketSource_TCP_EmptyLinesSkipped(t *testing.T) {
	t.Parallel()

	src, err := NewSocketSource(
		SocketSourceConfig{Mode: "tcp", Address: "127.0.0.1:0"},
		WithContext(t.Context()),
	)
	require.NoError(t, err)

	conn, err := net.Dial("tcp", src.Addr().String())
	require.NoError(t, err)

	writeLine(t, conn, "")
	writeLine(t, conn, `{"data":1}`)
	writeLine(t, conn, "")
	writeLine(t, conn, "")
	writeLine(t, conn, `{"data":2}`)
	conn.Close()

	for i := 1; i <= 2; i++ {
		select {
		case got := <-src.Out():
			expected := fmt.Sprintf(`{"data":%d}`, i)
			assert.Equal(t, expected, got)
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for message %d", i)
		}
	}
}

func TestSocketSource_TCP_ContextCancel(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())

	src, err := NewSocketSource(
		SocketSourceConfig{Mode: "tcp", Address: "127.0.0.1:0"},
		WithContext(ctx),
	)
	require.NoError(t, err)

	cancel()

	select {
	case _, ok := <-src.Out():
		assert.False(t, ok, "expected channel to close after context cancel")
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for channel close")
	}
}

func TestSocketSource_TLS(t *testing.T) {
	t.Parallel()

	serverCert, serverKey := generateSelfSignedCert(t)

	cert, err := tls.X509KeyPair(serverCert, serverKey)
	require.NoError(t, err)
	tlsCfg := &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS12,
	}

	src, err := NewSocketSource(
		SocketSourceConfig{
			Mode:    "tcp",
			Address: "127.0.0.1:0",
			TLS:     tlsCfg,
		},
		WithContext(t.Context()),
	)
	require.NoError(t, err)

	clientCfg := &tls.Config{InsecureSkipVerify: true} //nolint:gosec
	conn, err := tls.Dial("tcp", src.Addr().String(), clientCfg)
	require.NoError(t, err)

	want := `{"secure":"data"}`
	writeLine(t, conn, want)
	conn.Close()

	select {
	case got := <-src.Out():
		assert.Equal(t, want, got)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for TLS message")
	}
}

func TestSocketSource_TLS_MutualTLS(t *testing.T) {
	t.Parallel()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	caTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "Test CA"},
		NotBefore:             time.Now(),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	caCertDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	require.NoError(t, err)
	caCert, err := x509.ParseCertificate(caCertDER)
	require.NoError(t, err)
	caCertPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caCertDER})

	serverCertPEM, serverKeyPEM := generateCertSignedByCA(t, caCert, caKey, "127.0.0.1")
	serverTLSCert, err := tls.X509KeyPair(serverCertPEM, serverKeyPEM)
	require.NoError(t, err)

	clientCertPEM, clientKeyPEM := generateCertSignedByCA(t, caCert, caKey, "client")
	clientTLSCert, err := tls.X509KeyPair(clientCertPEM, clientKeyPEM)
	require.NoError(t, err)

	caPool := x509.NewCertPool()
	caPool.AppendCertsFromPEM(caCertPEM)

	serverTLSCfg := &tls.Config{
		Certificates: []tls.Certificate{serverTLSCert},
		ClientCAs:    caPool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		MinVersion:   tls.VersionTLS12,
	}

	src, err := NewSocketSource(
		SocketSourceConfig{
			Mode:    "tcp",
			Address: "127.0.0.1:0",
			TLS:     serverTLSCfg,
		},
		WithContext(t.Context()),
	)
	require.NoError(t, err)

	clientCfg := &tls.Config{
		Certificates:       []tls.Certificate{clientTLSCert},
		RootCAs:            caPool,
		InsecureSkipVerify: true, //nolint:gosec
	}
	conn, err := tls.Dial("tcp", src.Addr().String(), clientCfg)
	require.NoError(t, err)
	want := `{"mtls":"verified"}`
	writeLine(t, conn, want)
	conn.Close()

	select {
	case got := <-src.Out():
		assert.Equal(t, want, got)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for mTLS message")
	}

	// Client without cert should fail
	badClientCfg := &tls.Config{
		InsecureSkipVerify: true, //nolint:gosec
	}
	badConn, dialErr := tls.Dial("tcp", src.Addr().String(), badClientCfg)
	if dialErr != nil {
		return // failed at dial
	}
	t.Cleanup(func() { badConn.Close() })
	badConn.SetDeadline(time.Now().Add(time.Second))
	if _, err = fmt.Fprintln(badConn, `{"should":"fail"}`); err != nil {
		return // failed at write
	}
	buf := make([]byte, 1)
	_, readErr := badConn.Read(buf)
	assert.Error(t, readErr)
}

func TestSocketSource_Unix(t *testing.T) {
	t.Parallel()

	if runtime.GOOS == "windows" {
		t.Skip("unix sockets not reliably supported on Windows")
	}

	sockPath := filepath.Join(t.TempDir(), "test.sock")

	src, err := NewSocketSource(
		SocketSourceConfig{Mode: "unix", Path: sockPath},
		WithContext(t.Context()),
	)
	require.NoError(t, err)

	conn, err := net.Dial("unix", sockPath)
	require.NoError(t, err)

	want := `{"source":"unix"}`
	writeLine(t, conn, want)
	conn.Close()

	select {
	case got := <-src.Out():
		assert.Equal(t, want, got)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for unix socket message")
	}
}

func TestSocketSource_InvalidMode(t *testing.T) {
	t.Parallel()

	_, err := NewSocketSource(SocketSourceConfig{Mode: "udp", Address: "127.0.0.1:0"})
	require.Error(t, err)
}

func writeLine(t *testing.T, w net.Conn, s string) {
	t.Helper()
	if _, err := fmt.Fprintln(w, s); err != nil {
		t.Fatal(err)
	}
}

func generateSelfSignedCert(t *testing.T) (certPEM, keyPEM []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    time.Now(),
		NotAfter:     time.Now().Add(time.Hour),
		IPAddresses:  []net.IP{net.IPv4(127, 0, 0, 1)},
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	certDER, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certDER})
	keyPEM = pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	return
}

func generateCertSignedByCA(t *testing.T, ca *x509.Certificate, caKey *ecdsa.PrivateKey, cn string) (certPEM, keyPEM []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: cn},
		NotBefore:    time.Now(),
		NotAfter:     time.Now().Add(time.Hour),
		IPAddresses:  []net.IP{net.IPv4(127, 0, 0, 1)},
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	certDER, err := x509.CreateCertificate(rand.Reader, template, ca, &key.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certDER})
	keyPEM = pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	return
}
