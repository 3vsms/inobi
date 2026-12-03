package engine

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/3vsms/inobi/internal/config"
)

func TestLifecycle(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		timeout     time.Duration
		stopIngest  bool
		wait        time.Duration
		wantAborted bool
	}{
		{"running", 10 * time.Millisecond, false, 100 * time.Millisecond, false},
		{"draining within timeout", time.Minute, true, 100 * time.Millisecond, false},
		{"timeout aborts delivery", 10 * time.Millisecond, true, 100 * time.Millisecond, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			logger, err := newLogger(config.LoggingConfig{Type: config.LoggingStdout, Level: config.LoggingDisabled})
			require.NoError(t, err)
			de := &DetectionEngine{config: config.Config{ShutdownTimeout: tt.timeout}, Logger: logger}
			lc := de.NewLifecycle(t.Context())
			defer lc.Close()
			if tt.stopIngest {
				lc.StopIngest()
			}
			time.Sleep(tt.wait)
			assert.Equal(t, tt.stopIngest, lc.Ingest.Err() != nil)
			assert.Equal(t, tt.wantAborted, lc.Delivery.Err() != nil)
		})
	}
}
