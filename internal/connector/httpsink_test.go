package connector

import (
	"encoding/pem"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newTLSTestServer(t *testing.T) (*httptest.Server, string, chan string) {
	t.Helper()
	received := make(chan string, 1)
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		received <- string(body)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)

	caFile := filepath.Join(t.TempDir(), "ca.crt")
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	require.NoError(t, os.WriteFile(caFile, caPEM, 0o600))
	return srv, caFile, received
}

func TestHTTPSink_TLSWithCAFile(t *testing.T) {
	t.Parallel()
	srv, caFile, received := newTLSTestServer(t)

	sink, err := NewHTTPSink(
		HTTPSinkConfig{
			URI: srv.URL,
			TLS: &ClientTLSConfig{Enabled: true, CAFile: caFile},
		},
		WithContext(t.Context()),
	)
	require.NoError(t, err)

	want := `{"via":"https"}`
	sink.In() <- want
	assert.JSONEq(t, want, <-received)

	close(sink.in)
	sink.AwaitCompletion()
}

func TestHTTPSink_TLSUntrustedServer(t *testing.T) {
	t.Parallel()
	srv, _, _ := newTLSTestServer(t)

	sink, err := NewHTTPSink(HTTPSinkConfig{URI: srv.URL}, WithContext(t.Context()))
	require.NoError(t, err)
	t.Cleanup(func() {
		close(sink.in)
		sink.AwaitCompletion()
	})

	assert.ErrorContains(t, sink.send(`{}`), "certificate")
}

func TestHTTPSink_TLSInvalidCAFile(t *testing.T) {
	t.Parallel()

	_, err := NewHTTPSink(
		HTTPSinkConfig{
			URI: "https://127.0.0.1:1",
			TLS: &ClientTLSConfig{Enabled: true, CAFile: filepath.Join(t.TempDir(), "missing.crt")},
		},
		WithContext(t.Context()),
	)
	assert.ErrorContains(t, err, "http sink TLS")
}
