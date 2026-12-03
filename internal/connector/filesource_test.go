package connector

import (
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func counterValue(t *testing.T, c prometheus.Counter) float64 {
	t.Helper()
	m := &dto.Metric{}
	require.NoError(t, c.Write(m))
	return m.GetCounter().GetValue()
}

func appendFile(t *testing.T, path, s string) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0) //nolint:gosec
	require.NoError(t, err)
	_, err = f.WriteString(s)
	require.NoError(t, err)
	require.NoError(t, f.Close())
}

func expectLine(t *testing.T, src *TailingFileSource, want string) {
	t.Helper()
	select {
	case got, ok := <-src.Out():
		require.True(t, ok, "source closed while waiting for %.40q", want)
		assert.Equal(t, want, got)
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for %.40q", want)
	}
}

func expectNoLine(t *testing.T, src *TailingFileSource) {
	t.Helper()
	select {
	case got, ok := <-src.Out():
		if !ok {
			t.Fatal("source closed unexpectedly")
		}
		t.Fatalf("unexpected line %.40q", got)
	case <-time.After(300 * time.Millisecond):
	}
}

type fileOp int

const (
	opAppend fileOp = iota
	opTruncate
	opRotate
)

type fileStep struct {
	op    fileOp
	write string
	want  []string
}

func TestTailingFileSource(t *testing.T) {
	t.Parallel()

	exact := strings.Repeat("z", 100)
	long := `{"v":"` + strings.Repeat("y", 3*64*1024) + `"}`

	tests := []struct {
		name        string
		initial     string
		start       StartPosition
		maxLine     int
		steps       []fileStep
		wantDropped int
	}{
		{
			name:    "oversized line skipped",
			initial: strings.Repeat("x", 70*1024) + "\n" + `{"n":1}` + "\n",
			steps: []fileStep{
				{want: []string{`{"n":1}`}},
				{write: `{"n":2}` + "\n", want: []string{`{"n":2}`}},
			},
			wantDropped: 1,
		},
		{
			name:    "oversized line spanning writes",
			maxLine: 100,
			steps: []fileStep{
				{write: strings.Repeat("a", 150)},
				{write: strings.Repeat("b", 150)},
				{write: "ccc\n" + `{"n":1}` + "\n", want: []string{`{"n":1}`}},
			},
			wantDropped: 1,
		},
		{
			name:    "oversized tail without newline",
			maxLine: 100,
			steps: []fileStep{
				{write: strings.Repeat("a", 150)},
				{write: "bb"},
				{write: "c\n" + `{"n":1}` + "\n", want: []string{`{"n":1}`}},
			},
			wantDropped: 1,
		},
		{
			name:    "long line within limit",
			initial: long + "\n",
			maxLine: 4 * 64 * 1024,
			steps:   []fileStep{{want: []string{long}}},
		},
		{
			name:        "line at exact limit",
			initial:     exact + "\r\n" + exact + "z\n",
			maxLine:     100,
			steps:       []fileStep{{want: []string{exact}}},
			wantDropped: 1,
		},
		{
			name:    "exact limit CRLF split before newline",
			maxLine: 100,
			steps: []fileStep{
				{write: exact + "\r"},
				{write: "\n", want: []string{exact}},
			},
		},
		{
			name: "partial line waits for terminator",
			steps: []fileStep{
				{write: `{"user":"al`},
				{write: `ice"}` + "\n", want: []string{`{"user":"alice"}`}},
			},
		},
		{
			name:    "partial line at startup",
			initial: `{"n":1}` + "\n" + `{"n":`,
			steps: []fileStep{
				{want: []string{`{"n":1}`}},
				{write: "2}\n", want: []string{`{"n":2}`}},
			},
		},
		{
			name:    "empty lines and CRLF",
			initial: "\n\r\n" + `{"n":1}` + "\r\n\n" + `{"n":2}` + "\n",
			steps:   []fileStep{{want: []string{`{"n":1}`, `{"n":2}`}}},
		},
		{
			name:    "start at end",
			initial: `{"old":1}` + "\n",
			start:   StartEnd,
			steps: []fileStep{
				{},
				{write: `{"new":1}` + "\n", want: []string{`{"new":1}`}},
			},
		},
		{
			name:    "truncation",
			initial: `{"n":1}` + "\n" + `{"n":2}` + "\n",
			steps: []fileStep{
				{want: []string{`{"n":1}`, `{"n":2}`}},
				{op: opTruncate, write: `{"t":1}` + "\n", want: []string{`{"t":1}`}},
			},
		},
		{
			name:    "rotation",
			initial: `{"n":1}` + "\n",
			steps: []fileStep{
				{want: []string{`{"n":1}`}},
				{op: opRotate, write: `{"n":2}` + "\n", want: []string{`{"n":2}`}},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			path := filepath.Join(t.TempDir(), "events.log")
			require.NoError(t, os.WriteFile(path, []byte(tt.initial), 0o600))
			dropped := prometheus.NewCounter(prometheus.CounterOpts{Name: "dropped_total"}) //nolint:promlinter
			src, err := NewTailingFileSource(
				FileSourceConfig{Path: path, Start: tt.start, MaxLineLength: tt.maxLine},
				WithContext(t.Context()),
				WithOnDrop(dropped.Inc),
			)
			require.NoError(t, err)

			for _, step := range tt.steps {
				switch step.op {
				case opAppend:
					if step.write != "" {
						appendFile(t, path, step.write)
					}
				case opTruncate:
					require.NoError(t, os.WriteFile(path, []byte(step.write), 0o600))
				case opRotate:
					require.NoError(t, os.Rename(path, path+".1"))
					require.NoError(t, os.WriteFile(path, []byte(step.write), 0o600))
				}
				for _, want := range step.want {
					expectLine(t, src, want)
				}
				expectNoLine(t, src)
			}
			assert.InDelta(t, tt.wantDropped, counterValue(t, dropped), 0)
		})
	}
}

func TestTailingFileSource_RandomlySplitWrites(t *testing.T) {
	t.Parallel()

	const maxLine = 200
	rng := rand.New(rand.NewPCG(1, 2)) //nolint:gosec

	var stream strings.Builder
	var want []string
	oversized := 0
	for i := range 3000 {
		body := fmt.Sprintf(`{"i":%d,"p":"%s"}`, i, strings.Repeat("x", rng.IntN(260)))
		if rng.IntN(20) == 0 {
			body = ""
		}
		switch {
		case len(body) > maxLine:
			oversized++
		case body != "":
			want = append(want, body)
		}
		stream.WriteString(body)
		if rng.IntN(4) == 0 {
			stream.WriteString("\r")
		}
		stream.WriteString("\n")
	}

	path := filepath.Join(t.TempDir(), "events.log")
	require.NoError(t, os.WriteFile(path, nil, 0o600))
	w, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0) //nolint:gosec
	require.NoError(t, err)
	t.Cleanup(func() { w.Close() })                                                 //nolint:errcheck
	dropped := prometheus.NewCounter(prometheus.CounterOpts{Name: "dropped_total"}) //nolint:promlinter
	src, err := NewTailingFileSource(
		FileSourceConfig{Path: path, Start: StartBeginning, MaxLineLength: maxLine},
		WithContext(t.Context()),
		WithOnDrop(dropped.Inc),
	)
	require.NoError(t, err)

	go func() {
		data := stream.String()
		for len(data) > 0 {
			n := min(1+rng.IntN(600), len(data))
			if _, err := w.WriteString(data[:n]); err != nil {
				return
			}
			data = data[n:]
			if rng.IntN(10) == 0 {
				time.Sleep(time.Millisecond)
			}
		}
	}()

	for i, expected := range want {
		select {
		case got, ok := <-src.Out():
			require.True(t, ok, "source closed at line %d", i)
			require.Equal(t, expected, got, "line %d", i)
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out at line %d of %d", i, len(want))
		}
	}
	expectNoLine(t, src)

	appendFile(t, path, "\n\r\n\n"+`{"last":1}`+"\n")
	expectLine(t, src, `{"last":1}`)
	assert.InDelta(t, oversized, counterValue(t, dropped), 0)
	assert.Positive(t, oversized)
}
