package config

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPrepareOutputsDefaultEvents(t *testing.T) {
	t.Parallel()
	outputs := []OutputConfig{
		{Type: OutputStdout},
	}
	require.NoError(t, prepareOutputs(outputs))
	assert.Equal(t, []EventType{EventTypeAlerts}, outputs[0].Events)
}

func TestPrepareOutputsPreservesExplicitEvents(t *testing.T) {
	t.Parallel()
	outputs := []OutputConfig{
		{Type: OutputStdout, Events: []EventType{EventTypeAlerts, EventTypeRiskEvents}},
	}
	require.NoError(t, prepareOutputs(outputs))
	assert.Equal(t, []EventType{EventTypeAlerts, EventTypeRiskEvents}, outputs[0].Events)
}

func TestPrepareOutputsRejectsUnknownEventType(t *testing.T) {
	t.Parallel()
	outputs := []OutputConfig{
		{Type: OutputStdout, Events: []EventType{"bogus"}},
	}
	err := prepareOutputs(outputs)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unknown event type")
}

func TestOutputConfigAccepts(t *testing.T) {
	t.Parallel()
	o := OutputConfig{Events: []EventType{EventTypeAlerts}}
	assert.True(t, o.Accepts(EventTypeAlerts))
	assert.False(t, o.Accepts(EventTypeRiskEvents))

	o2 := OutputConfig{Events: []EventType{EventTypeAlerts, EventTypeRiskEvents}}
	assert.True(t, o2.Accepts(EventTypeAlerts))
	assert.True(t, o2.Accepts(EventTypeRiskEvents))
}

func TestPrepareOutputsBufferSizeValidation(t *testing.T) {
	t.Parallel()
	t.Run("nil buffer_size is valid", func(t *testing.T) {
		t.Parallel()
		outputs := []OutputConfig{
			{Type: OutputSocket, Socket: &SocketOutputConfig{Mode: "tcp", Address: "localhost:514"}},
		}
		require.NoError(t, prepareOutputs(outputs))
	})

	t.Run("positive buffer_size on network sink is valid", func(t *testing.T) {
		t.Parallel()
		size := 500
		outputs := []OutputConfig{
			{Type: OutputSocket, BufferSize: &size, Socket: &SocketOutputConfig{Mode: "tcp", Address: "localhost:514"}},
		}
		require.NoError(t, prepareOutputs(outputs))
	})

	t.Run("zero buffer_size is rejected", func(t *testing.T) {
		t.Parallel()
		size := 0
		outputs := []OutputConfig{
			{Type: OutputSocket, BufferSize: &size, Socket: &SocketOutputConfig{Mode: "tcp", Address: "localhost:514"}},
		}
		err := prepareOutputs(outputs)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "buffer_size must be positive")
	})

	t.Run("negative buffer_size is rejected", func(t *testing.T) {
		t.Parallel()
		size := -1
		outputs := []OutputConfig{
			{Type: OutputSocket, BufferSize: &size, Socket: &SocketOutputConfig{Mode: "tcp", Address: "localhost:514"}},
		}
		err := prepareOutputs(outputs)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "buffer_size must be positive")
	})

	t.Run("buffer_size on stdout is rejected", func(t *testing.T) {
		t.Parallel()
		size := 100
		outputs := []OutputConfig{
			{Type: OutputStdout, BufferSize: &size},
		}
		err := prepareOutputs(outputs)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "only valid for network outputs")
	})

	t.Run("buffer_size on file is rejected", func(t *testing.T) {
		t.Parallel()
		size := 100
		outputs := []OutputConfig{
			{Type: OutputFile, BufferSize: &size, File: &FileOutputConfig{Path: "/tmp/test.log"}},
		}
		err := prepareOutputs(outputs)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "only valid for network outputs")
	})
}

func TestPrepareOutputsAllowStartupFailureValidation(t *testing.T) {
	t.Parallel()
	t.Run("allow_startup_failure on network sink is valid", func(t *testing.T) {
		t.Parallel()
		outputs := []OutputConfig{
			{Type: OutputSocket, AllowStartupFailure: true, Socket: &SocketOutputConfig{Mode: "tcp", Address: "localhost:514"}},
		}
		require.NoError(t, prepareOutputs(outputs))
	})

	t.Run("allow_startup_failure on stdout is rejected", func(t *testing.T) {
		t.Parallel()
		outputs := []OutputConfig{
			{Type: OutputStdout, AllowStartupFailure: true},
		}
		err := prepareOutputs(outputs)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "allow_startup_failure is only valid for network outputs")
	})

	t.Run("allow_startup_failure on file is rejected", func(t *testing.T) {
		t.Parallel()
		outputs := []OutputConfig{
			{Type: OutputFile, AllowStartupFailure: true, File: &FileOutputConfig{Path: "/tmp/test.log"}},
		}
		err := prepareOutputs(outputs)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "allow_startup_failure is only valid for network outputs")
	})
}

func TestPrepareOutputsBufferModeValidation(t *testing.T) {
	t.Parallel()
	t.Run("block is valid", func(t *testing.T) {
		t.Parallel()
		outputs := []OutputConfig{
			{Type: OutputSocket, BufferMode: BufferBlock, Socket: &SocketOutputConfig{Mode: "tcp", Address: "localhost:514"}},
		}
		require.NoError(t, prepareOutputs(outputs))
	})

	t.Run("drop is valid", func(t *testing.T) {
		t.Parallel()
		outputs := []OutputConfig{
			{Type: OutputSocket, BufferMode: BufferDrop, Socket: &SocketOutputConfig{Mode: "tcp", Address: "localhost:514"}},
		}
		require.NoError(t, prepareOutputs(outputs))
	})

	t.Run("empty is valid (uses default)", func(t *testing.T) {
		t.Parallel()
		outputs := []OutputConfig{
			{Type: OutputSocket, Socket: &SocketOutputConfig{Mode: "tcp", Address: "localhost:514"}},
		}
		require.NoError(t, prepareOutputs(outputs))
	})

	t.Run("invalid mode is rejected", func(t *testing.T) {
		t.Parallel()
		outputs := []OutputConfig{
			{Type: OutputSocket, BufferMode: "bogus", Socket: &SocketOutputConfig{Mode: "tcp", Address: "localhost:514"}},
		}
		err := prepareOutputs(outputs)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "buffer_mode must be")
	})

	t.Run("buffer_mode on stdout is rejected", func(t *testing.T) {
		t.Parallel()
		outputs := []OutputConfig{
			{Type: OutputStdout, BufferMode: BufferBlock},
		}
		err := prepareOutputs(outputs)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "buffer_mode is only valid for network outputs")
	})
}

func TestOutputConfigEffectiveBufferMode(t *testing.T) {
	t.Parallel()
	t.Run("empty returns block (default)", func(t *testing.T) {
		t.Parallel()
		o := OutputConfig{}
		assert.Equal(t, BufferBlock, o.EffectiveBufferMode())
	})

	t.Run("explicit drop", func(t *testing.T) {
		t.Parallel()
		o := OutputConfig{BufferMode: BufferDrop}
		assert.Equal(t, BufferDrop, o.EffectiveBufferMode())
	})

	t.Run("explicit block", func(t *testing.T) {
		t.Parallel()
		o := OutputConfig{BufferMode: BufferBlock}
		assert.Equal(t, BufferBlock, o.EffectiveBufferMode())
	})
}

func TestOutputConfigEffectiveBufferSize(t *testing.T) {
	t.Parallel()
	t.Run("nil returns default", func(t *testing.T) {
		t.Parallel()
		o := OutputConfig{}
		assert.Equal(t, 1000, o.EffectiveBufferSize())
	})

	t.Run("explicit value returned", func(t *testing.T) {
		t.Parallel()
		size := 500
		o := OutputConfig{BufferSize: &size}
		assert.Equal(t, 500, o.EffectiveBufferSize())
	})
}
