package config

import (
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/IBM/sarama"
	"github.com/goccy/go-yaml"
)

type OutputType string

const (
	OutputStdout OutputType = "stdout"
	OutputKafka  OutputType = "kafka"
	OutputFile   OutputType = "file"
	OutputHTTP   OutputType = "http"
	OutputSocket OutputType = "socket"
	OutputTest   OutputType = "test"
)

type EventType string

const (
	EventTypeAlerts     EventType = "alerts"
	EventTypeRiskEvents EventType = "risk_events"
)

type BufferMode string

const (
	BufferBlock BufferMode = "block"
	BufferDrop  BufferMode = "drop"
)

var validEventTypes = map[EventType]struct{}{
	EventTypeAlerts:     {},
	EventTypeRiskEvents: {},
}

type OutputConfig struct {
	Type                OutputType          `json:"type"`
	Indent              bool                `json:"indent,omitempty"`
	Events              []EventType         `json:"events,omitempty"`
	BufferSize          *int                `json:"buffer_size,omitempty"`
	BufferMode          BufferMode          `json:"buffer_mode,omitempty"`
	AllowStartupFailure bool                `json:"allow_startup_failure,omitempty"`
	Kafka               *KafkaOutputConfig  `json:"kafka,omitempty"`
	File                *FileOutputConfig   `json:"file,omitempty"`
	HTTP                *HTTPOutputConfig   `json:"http,omitempty"`
	Socket              *SocketOutputConfig `json:"socket,omitempty"`
}

type KafkaOutputConfig struct {
	Brokers         []string            `yaml:"brokers" json:"brokers" validate:"required"`
	Topic           string              `yaml:"topic" json:"topic" validate:"required"`
	TLS             *ClientTLSConfig    `yaml:"tls" json:"tls,omitempty"`
	Auth            *KafkaAuthConfig    `yaml:"auth" json:"auth,omitempty"`
	RawKafkaVersion string              `yaml:"kafka_version" json:"kafka_version" validate:"required"`
	KafkaVersion    sarama.KafkaVersion `yaml:"-" json:"-"`
}

type FileOutputConfig struct {
	Path      string `yaml:"path" json:"path" validate:"required"`
	MaxSizeMB int    `yaml:"max_size" json:"max_size,omitempty"`
	MaxFiles  int    `yaml:"max_files" json:"max_files,omitempty"`
	Compress  bool   `yaml:"compress" json:"compress,omitempty"`
}

type HTTPOutputConfig struct {
	URI     string            `yaml:"uri" json:"uri" validate:"required"`
	Method  string            `yaml:"method" json:"method,omitempty"`
	Headers map[string]string `yaml:"headers" json:"-"`
	Timeout time.Duration     `yaml:"timeout" json:"timeout,omitempty"`
	TLS     *ClientTLSConfig  `yaml:"tls" json:"tls,omitempty"`
}

type SocketOutputConfig struct {
	Mode    string           `yaml:"mode" json:"mode" validate:"required,oneof=tcp unix"`
	Address string           `yaml:"address" json:"address,omitempty" validate:"required_if=Mode tcp"`
	Path    string           `yaml:"path" json:"path,omitempty" validate:"required_if=Mode unix"`
	TLS     *ClientTLSConfig `yaml:"tls" json:"tls,omitempty"`
}

type ClientTLSConfig struct {
	Enabled    bool   `yaml:"enabled" json:"enabled,omitempty"`
	SkipVerify bool   `yaml:"skip_verify" json:"skip_verify,omitempty"`
	CertFile   string `yaml:"cert_file" json:"cert_file,omitempty"`
	KeyFile    string `yaml:"key_file" json:"key_file,omitempty"`
	CAFile     string `yaml:"ca_file" json:"ca_file,omitempty"`
}

type OutputBase struct {
	Type                OutputType  `yaml:"type"`
	Indent              bool        `yaml:"indent"`
	Events              []EventType `yaml:"events"`
	BufferSize          *int        `yaml:"buffer_size,omitempty"`
	BufferMode          BufferMode  `yaml:"buffer_mode,omitempty"`
	AllowStartupFailure bool        `yaml:"allow_startup_failure,omitempty"`
}

func (o *OutputConfig) UnmarshalYAML(data []byte) error {
	var base OutputBase
	if err := yaml.Unmarshal(data, &base); err != nil {
		return err
	}
	o.Type = base.Type
	o.Indent = base.Indent
	o.Events = base.Events
	o.BufferSize = base.BufferSize
	o.BufferMode = base.BufferMode
	o.AllowStartupFailure = base.AllowStartupFailure

	switch base.Type {
	case OutputKafka:
		var w struct {
			OutputBase        `yaml:",inline"`
			KafkaOutputConfig `yaml:",inline"`
		}
		if err := yaml.UnmarshalWithOptions(data, &w, yaml.DisallowUnknownField()); err != nil {
			return err
		}
		o.Kafka = &w.KafkaOutputConfig

	case OutputFile:
		var w struct {
			OutputBase       `yaml:",inline"`
			FileOutputConfig `yaml:",inline"`
		}
		if err := yaml.UnmarshalWithOptions(data, &w, yaml.DisallowUnknownField()); err != nil {
			return err
		}
		o.File = &w.FileOutputConfig

	case OutputHTTP:
		var w struct {
			OutputBase       `yaml:",inline"`
			HTTPOutputConfig `yaml:",inline"`
		}
		if err := yaml.UnmarshalWithOptions(data, &w, yaml.DisallowUnknownField()); err != nil {
			return err
		}
		o.HTTP = &w.HTTPOutputConfig

	case OutputSocket:
		var w struct {
			OutputBase         `yaml:",inline"`
			SocketOutputConfig `yaml:",inline"`
		}
		if err := yaml.UnmarshalWithOptions(data, &w, yaml.DisallowUnknownField()); err != nil {
			return err
		}
		o.Socket = &w.SocketOutputConfig

	case OutputStdout:
		if err := yaml.UnmarshalWithOptions(data, &base, yaml.DisallowUnknownField()); err != nil {
			return err
		}

	default:
		return fmt.Errorf("unknown output type: %q", base.Type)
	}
	return nil
}

func prepareOutputs(outputs []OutputConfig) error {
	stdoutCnt := 0
	for i := range outputs {
		o := &outputs[i]
		if len(o.Events) == 0 {
			o.Events = []EventType{EventTypeAlerts}
		}
		for _, et := range o.Events {
			if _, ok := validEventTypes[et]; !ok {
				return fmt.Errorf("output %d: unknown event type %q", i, et)
			}
		}
		switch o.Type {
		case OutputKafka:
			k := o.Kafka
			var err error
			k.KafkaVersion, err = sarama.ParseKafkaVersion(k.RawKafkaVersion)
			if err != nil {
				return fmt.Errorf("kafka output: %w", err)
			}
		case OutputFile:
			f := o.File
			if f.MaxSizeMB > 0 && f.MaxFiles == 0 {
				f.MaxFiles = 5
			}
		case OutputStdout:
			stdoutCnt++
		}
	}
	if stdoutCnt > 1 {
		return errors.New("cannot have multiple stdout outputs")
	}
	for i := range outputs {
		o := &outputs[i]
		if o.BufferSize != nil {
			if *o.BufferSize <= 0 {
				return fmt.Errorf("output %d: buffer_size must be positive", i)
			}
			if !IsNetworkOutput(o.Type) {
				return fmt.Errorf("output %d: buffer_size is only valid for network outputs (kafka, http, socket)", i)
			}
		}
		if o.BufferMode != "" && o.BufferMode != BufferBlock && o.BufferMode != BufferDrop {
			return fmt.Errorf("output %d: buffer_mode must be \"block\" or \"drop\"", i)
		}
		if o.BufferMode != "" && !IsNetworkOutput(o.Type) {
			return fmt.Errorf("output %d: buffer_mode is only valid for network outputs (kafka, http, socket)", i)
		}
		if o.AllowStartupFailure && !IsNetworkOutput(o.Type) {
			return fmt.Errorf("output %d: allow_startup_failure is only valid for network outputs", i)
		}
	}
	return nil
}

func (o *OutputConfig) Accepts(et EventType) bool {
	return slices.Contains(o.Events, et)
}

func IsNetworkOutput(t OutputType) bool {
	return t == OutputKafka || t == OutputHTTP || t == OutputSocket
}

const defaultBufferSize = 1000

func (o *OutputConfig) EffectiveBufferSize() int {
	if o.BufferSize != nil {
		return *o.BufferSize
	}
	return defaultBufferSize
}

func (o *OutputConfig) EffectiveBufferMode() BufferMode {
	if o.BufferMode != "" {
		return o.BufferMode
	}
	return BufferBlock
}
