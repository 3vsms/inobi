package connector

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type memPositions struct {
	mu sync.Mutex
	m  map[string][]byte
}

func (p *memPositions) Load(id string, v any) (bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	data, ok := p.m[id]
	if !ok {
		return false, nil
	}
	return true, json.Unmarshal(data, v)
}

func (p *memPositions) Save(id string, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.m[id] = data
	return nil
}

func stopSource(t *testing.T, cancel context.CancelFunc, src *TailingFileSource) {
	t.Helper()
	cancel()
	// Give the source time to see the cancellation before reading, so a
	// pending send is abandoned rather than received.
	time.Sleep(50 * time.Millisecond)
	timeout := time.After(3 * time.Second)
	for {
		select {
		case _, ok := <-src.Out():
			if !ok {
				return
			}
		case <-timeout:
			t.Fatal("source did not stop")
		}
	}
}

func TestTailingFileSource_StartPosition(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		start     StartPosition
		initial   string
		firstWant []string
		op        fileOp
		write     string
		want      []string
	}{
		{
			name:      "resume: appended while stopped",
			start:     StartResume,
			initial:   "a\n",
			firstWant: []string{"a"},
			write:     "b\n",
			want:      []string{"b"},
		},
		{
			name:      "resume: nothing new",
			start:     StartResume,
			initial:   "a\n",
			firstWant: []string{"a"},
		},
		{
			name:      "resume: partial line at stop",
			start:     StartResume,
			initial:   "a\nb",
			firstWant: []string{"a"},
			write:     "c\n",
			want:      []string{"bc"},
		},
		{
			name:      "resume: stopped while sending",
			start:     StartResume,
			initial:   "a\nb\nc\n",
			firstWant: []string{"a"},
			want:      []string{"b", "c"},
		},
		{
			name:      "resume: rotated",
			start:     StartResume,
			initial:   "a\n",
			firstWant: []string{"a"},
			op:        opRotate,
			write:     "x\ny\n",
			want:      []string{"x", "y"},
		},
		{
			name:      "resume: truncated",
			start:     StartResume,
			initial:   "a\nb\n",
			firstWant: []string{"a", "b"},
			op:        opTruncate,
			write:     "t\n",
			want:      []string{"t"},
		},
		{
			name:      "beginning: rereads every run",
			start:     StartBeginning,
			initial:   "a\n",
			firstWant: []string{"a"},
			write:     "b\n",
			want:      []string{"a", "b"},
		},
		{
			name:    "end: skips existing every run",
			start:   StartEnd,
			initial: "a\n",
			write:   "b\n",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			path := filepath.Join(t.TempDir(), "events.log")
			require.NoError(t, os.WriteFile(path, []byte(tt.initial), 0o600))
			positions := &memPositions{m: map[string][]byte{}}
			cfg := FileSourceConfig{Path: path, Start: tt.start, Positions: positions}

			ctx, cancel := context.WithCancel(t.Context())
			src, err := NewTailingFileSource(cfg, WithContext(ctx))
			require.NoError(t, err)
			for _, want := range tt.firstWant {
				expectLine(t, src, want)
			}
			time.Sleep(50 * time.Millisecond)
			stopSource(t, cancel, src)

			switch tt.op {
			case opAppend:
				if tt.write != "" {
					appendFile(t, path, tt.write)
				}
			case opTruncate:
				require.NoError(t, os.WriteFile(path, []byte(tt.write), 0o600))
			case opRotate:
				require.NoError(t, os.Rename(path, path+".1"))
				require.NoError(t, os.WriteFile(path, []byte(tt.write), 0o600))
			}

			src, err = NewTailingFileSource(cfg, WithContext(t.Context()))
			require.NoError(t, err)
			for _, want := range tt.want {
				expectLine(t, src, want)
			}
			expectNoLine(t, src)
		})
	}
}
