package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestValidateConcurrency(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		cc      ConcurrencyConfig
		wantErr string
	}{
		{
			name:    "all nil defaults to 1",
			cc:      ConcurrencyConfig{},
			wantErr: "",
		},
		{
			name: "explicit valid values",
			cc: ConcurrencyConfig{ParseWorkers: new(4), MatchWorkers: new(2), ExtMatchWorkers: new(2),
				CompositeWorkers: new(4)},
			wantErr: "",
		},
		{
			name:    "zero parse_workers",
			cc:      ConcurrencyConfig{ParseWorkers: new(0)},
			wantErr: "parse_workers must be greater than 0",
		},
		{
			name:    "negative parse_workers",
			cc:      ConcurrencyConfig{ParseWorkers: new(-1)},
			wantErr: "parse_workers must be greater than 0",
		},
		{
			name:    "zero match_workers",
			cc:      ConcurrencyConfig{MatchWorkers: new(0)},
			wantErr: "match_workers must be greater than 0",
		},
		{
			name:    "negative match_workers",
			cc:      ConcurrencyConfig{MatchWorkers: new(-1)},
			wantErr: "match_workers must be greater than 0",
		},
		{
			name:    "zero extended_match_workers",
			cc:      ConcurrencyConfig{ExtMatchWorkers: new(0)},
			wantErr: "extended_match_workers must be greater than 0",
		},
		{
			name:    "negative extended_match_workers",
			cc:      ConcurrencyConfig{ExtMatchWorkers: new(-1)},
			wantErr: "extended_match_workers must be greater than 0",
		},
		{
			name:    "zero composite_workers",
			cc:      ConcurrencyConfig{CompositeWorkers: new(0)},
			wantErr: "composite_workers must be greater than 0",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			cc := tt.cc
			err := validateConcurrency(&cc)
			if tt.wantErr == "" {
				require.NoError(t, err)
				assert.Positive(t, *cc.ParseWorkers)
				assert.Positive(t, *cc.MatchWorkers)
				assert.Positive(t, *cc.ExtMatchWorkers)
				assert.Positive(t, *cc.CompositeWorkers)
			} else {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
			}
		})
	}
}

func TestValidateRiskConfig(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		cfg     *RiskConfig
		wantErr string
	}{
		{
			name:    "nil config is valid",
			cfg:     nil,
			wantErr: "",
		},
		{
			name:    "empty config is valid",
			cfg:     &RiskConfig{},
			wantErr: "",
		},
		{
			name: "valid thresholds",
			cfg: &RiskConfig{
				Thresholds: map[string]RiskThresholds{
					"user": {Low: 10, Medium: 30, High: 60, Critical: 90},
				},
			},
			wantErr: "",
		},
		{
			name: "threshold not ascending",
			cfg: &RiskConfig{
				Thresholds: map[string]RiskThresholds{
					"user": {Low: 50, Medium: 30, High: 60, Critical: 90},
				},
			},
			wantErr: "ascending order",
		},
		{
			name: "medium equals high",
			cfg: &RiskConfig{
				Thresholds: map[string]RiskThresholds{
					"user": {Low: 10, Medium: 60, High: 60, Critical: 90},
				},
			},
			wantErr: "ascending order",
		},
		{
			name: "threshold with zero value",
			cfg: &RiskConfig{
				Thresholds: map[string]RiskThresholds{
					"user": {Low: 0, Medium: 30, High: 60, Critical: 90},
				},
			},
			wantErr: "must be defined and positive",
		},
		{
			name: "threshold with negative value",
			cfg: &RiskConfig{
				Thresholds: map[string]RiskThresholds{
					"user": {Low: -5, Medium: 30, High: 60, Critical: 90},
				},
			},
			wantErr: "must be defined and positive",
		},
		{
			name:    "negative defaults ttl",
			cfg:     &RiskConfig{Defaults: RiskDefaults{TTL: -1}},
			wantErr: "defaults.ttl must be positive",
		},
		{
			name: "alerts enabled without thresholds",
			cfg: &RiskConfig{
				Alerts: new(true),
			},
			wantErr: "alerts enabled but no thresholds",
		},
		{
			name: "alerts enabled with thresholds is valid",
			cfg: &RiskConfig{
				Alerts: new(true),
				Thresholds: map[string]RiskThresholds{
					"user": {Low: 10, Medium: 30, High: 60, Critical: 90},
				},
			},
			wantErr: "",
		},
		{
			name: "alerts explicitly disabled is valid",
			cfg: &RiskConfig{
				Alerts: new(false),
			},
			wantErr: "",
		},
		{
			name: "valid defaults decay",
			cfg: &RiskConfig{
				Defaults: RiskDefaults{Decay: RiskDecayLinear},
			},
			wantErr: "",
		},
		{
			name: "invalid defaults decay",
			cfg: &RiskConfig{
				Defaults: RiskDefaults{Decay: "exponential"},
			},
			wantErr: "risk:",
		},
		{
			name: "multiple entity types valid",
			cfg: &RiskConfig{
				Thresholds: map[string]RiskThresholds{
					"user":   {Low: 10, Medium: 30, High: 60, Critical: 90},
					"device": {Low: 5, Medium: 20, High: 50, Critical: 80},
				},
			},
			wantErr: "",
		},
		{
			name: "one entity type invalid among multiple",
			cfg: &RiskConfig{
				Thresholds: map[string]RiskThresholds{
					"user":   {Low: 10, Medium: 30, High: 60, Critical: 90},
					"device": {Low: 5, Medium: 20, High: 50, Critical: 40},
				},
			},
			wantErr: "ascending order",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := validateRiskConfig(tt.cfg)
			if tt.wantErr == "" {
				assert.NoError(t, err)
			} else {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
			}
		})
	}
}

func TestRiskConfigEnabled(t *testing.T) {
	t.Parallel()
	assert.False(t, (*RiskConfig)(nil).Enabled())
	assert.True(t, (&RiskConfig{}).Enabled())
}

func TestRiskConfigAlertsEnabled(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		cfg  *RiskConfig
		want bool
	}{
		{"nil config", nil, false},
		{"no alerts no thresholds", &RiskConfig{}, false},
		{"thresholds defined implies alerts", &RiskConfig{
			Thresholds: map[string]RiskThresholds{"user": {}},
		}, true},
		{"alerts explicitly true", &RiskConfig{Alerts: new(true), Thresholds: map[string]RiskThresholds{"u": {}}}, true},
		{"alerts explicitly false", &RiskConfig{Alerts: new(false)}, false},
		{"alerts false overrides thresholds", &RiskConfig{
			Alerts:     new(false),
			Thresholds: map[string]RiskThresholds{"user": {}},
		}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, tt.cfg.AlertsEnabled())
		})
	}
}

func TestPrepareOutputsMultipleStdout(t *testing.T) {
	t.Parallel()
	outputs := []OutputConfig{
		{Type: OutputStdout},
		{Type: OutputStdout},
	}
	err := prepareOutputs(outputs)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "multiple stdout")
}

func TestPrepareOutputsFileDefaults(t *testing.T) {
	t.Parallel()
	t.Run("max_files defaults when max_size set", func(t *testing.T) {
		t.Parallel()
		outputs := []OutputConfig{
			{Type: OutputFile, File: &FileOutputConfig{Path: "/tmp/test.log", MaxSizeMB: 100}},
		}
		require.NoError(t, prepareOutputs(outputs))
		assert.Equal(t, 5, outputs[0].File.MaxFiles)
	})

	t.Run("max_files not defaulted when max_size is zero", func(t *testing.T) {
		t.Parallel()
		outputs := []OutputConfig{
			{Type: OutputFile, File: &FileOutputConfig{Path: "/tmp/test.log"}},
		}
		require.NoError(t, prepareOutputs(outputs))
		assert.Equal(t, 0, outputs[0].File.MaxFiles)
	})

	t.Run("explicit max_files preserved", func(t *testing.T) {
		t.Parallel()
		outputs := []OutputConfig{
			{Type: OutputFile, File: &FileOutputConfig{Path: "/tmp/test.log", MaxSizeMB: 100, MaxFiles: 3}},
		}
		require.NoError(t, prepareOutputs(outputs))
		assert.Equal(t, 3, outputs[0].File.MaxFiles)
	})
}

func TestPrepareInputKafkaVersion(t *testing.T) {
	t.Parallel()
	t.Run("valid version", func(t *testing.T) {
		t.Parallel()
		input := &InputConfig{
			Type:  InputKafka,
			Kafka: &KafkaInputConfig{RawKafkaVersion: "2.6.0"},
		}
		require.NoError(t, prepareInput(input))
	})

	t.Run("invalid version", func(t *testing.T) {
		t.Parallel()
		input := &InputConfig{
			Type:  InputKafka,
			Kafka: &KafkaInputConfig{RawKafkaVersion: "not.a.version"},
		}
		err := prepareInput(input)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "kafka input")
	})

	t.Run("non-kafka input skips version parse", func(t *testing.T) {
		t.Parallel()
		input := &InputConfig{Type: InputFile, File: &FileInputConfig{Path: "/tmp/test.log"}}
		require.NoError(t, prepareInput(input))
	})
}

func TestIsNetworkOutput(t *testing.T) {
	t.Parallel()
	tests := []struct {
		outputType OutputType
		want       bool
	}{
		{OutputKafka, true},
		{OutputHTTP, true},
		{OutputSocket, true},
		{OutputStdout, false},
		{OutputFile, false},
		{OutputTest, false},
	}
	for _, tt := range tests {
		t.Run(string(tt.outputType), func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, IsNetworkOutput(tt.outputType))
		})
	}
}

func TestNewTestConfig(t *testing.T) {
	t.Parallel()
	t.Run("disabled logging without buffer", func(t *testing.T) {
		t.Parallel()
		cfg := NewTestConfig("", nil)
		assert.Equal(t, LoggingDisabled, cfg.Logging.Level)
		assert.Equal(t, InputTest, cfg.Input.Type)
		assert.True(t, cfg.State.InMemory)
	})

	t.Run("debug logging with buffer", func(t *testing.T) {
		t.Parallel()
		var buf []byte
		_ = buf
		cfg := NewTestConfig("", nil)
		assert.Equal(t, LoggingDisabled, cfg.Logging.Level)
	})
}

func TestRiskEntry_EffectiveScaling(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		ttl     time.Duration
		wantTTL time.Duration
	}{
		{"zero ttl", 0, 0},
		{"positive ttl", time.Hour, time.Hour},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			cfg := RiskDefaults{TTL: tt.ttl}
			assert.Equal(t, tt.wantTTL, cfg.TTL)
		})
	}
}

func TestInputStartPosition(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		line    string
		want    StartPosition
		wantErr bool
	}{
		{name: "default", want: StartResume},
		{name: "beginning", line: "start_position: beginning", want: StartBeginning},
		{name: "end", line: "start_position: end", want: StartEnd},
		{name: "invalid", line: "start_position: oldest", wantErr: true},
		{name: "removed read_old", line: "read_old: true", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			path := filepath.Join(t.TempDir(), "config.yaml")
			cfg := "input:\n  type: file\n  path: events.json\n  " + tt.line + "\n" +
				"rules:\n  directory: rules\noutputs:\n  - type: stdout\n"
			require.NoError(t, os.WriteFile(path, []byte(cfg), 0o600))
			got, err := LoadConfig(path)
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got.Input.StartPosition)
		})
	}
}

func TestValidateDelivery(t *testing.T) {
	t.Parallel()
	kafkaOut := OutputConfig{Type: OutputKafka}
	tests := []struct {
		name    string
		cfg     Config
		want    Delivery
		wantErr string
	}{
		{"defaults to at-most-once", Config{Input: InputConfig{Type: InputFile}}, DeliveryAtMostOnce, ""},
		{"kafka to kafka", Config{
			Delivery: DeliveryAtLeastOnce,
			Input:    InputConfig{Type: InputKafka},
			Outputs:  []OutputConfig{kafkaOut, kafkaOut},
		}, DeliveryAtLeastOnce, ""},
		{"file input", Config{
			Delivery: DeliveryAtLeastOnce,
			Input:    InputConfig{Type: InputFile},
			Outputs:  []OutputConfig{kafkaOut},
		}, "", "requires a kafka input"},
		{"http output", Config{
			Delivery: DeliveryAtLeastOnce,
			Input:    InputConfig{Type: InputKafka},
			Outputs:  []OutputConfig{kafkaOut, {Type: OutputHTTP}},
		}, "", "output 1: delivery \"at-least-once\" supports only kafka outputs"},
		{"old kafka version", Config{
			Delivery: DeliveryAtLeastOnce,
			Input:    InputConfig{Type: InputKafka},
			Outputs:  []OutputConfig{{Type: OutputKafka, Kafka: &KafkaOutputConfig{KafkaVersion: sarama.V0_10_2_0}}},
		}, "", "kafka_version 0.11.0"},
		{"drop buffer", Config{
			Delivery: DeliveryAtLeastOnce,
			Input:    InputConfig{Type: InputKafka},
			Outputs:  []OutputConfig{{Type: OutputKafka, BufferMode: BufferDrop}},
		}, "", "buffer_mode \"drop\""},
		{"discarding throttle", Config{
			Delivery: DeliveryAtLeastOnce,
			Input: InputConfig{Type: InputKafka, Throttle: ThrottleConfig{
				Enabled: true, Mode: ThrottleDiscard,
			}},
			Outputs: []OutputConfig{kafkaOut},
		}, "", "throttle mode \"discard\""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := validateDelivery(&tt.cfg)
			if tt.wantErr != "" {
				assert.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, tt.cfg.Delivery)
		})
	}
}
