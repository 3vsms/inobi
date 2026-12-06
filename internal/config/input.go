package config

import (
	"fmt"
	"time"

	"github.com/IBM/sarama"
	"github.com/goccy/go-yaml"
)

type InputType string

const (
	InputFile   InputType = "file"
	InputKafka  InputType = "kafka"
	InputSocket InputType = "socket"
	InputTest   InputType = "test"
)

type ThrottleMode string

const (
	ThrottleBackpressure = "backpressure"
	ThrottleDiscard      = "discard"
)

type StartPosition string

const (
	StartResume    StartPosition = "resume"
	StartBeginning StartPosition = "beginning"
	StartEnd       StartPosition = "end"
)

type InputConfig struct {
	Type          InputType          `yaml:"type" json:"type" validate:"required,oneof=file kafka socket"`
	Throttle      ThrottleConfig     `json:"throttle,omitzero"`
	StartPosition StartPosition      `json:"start_position,omitempty" validate:"omitempty,oneof=resume beginning end"`
	File          *FileInputConfig   `json:"file,omitempty"`
	Kafka         *KafkaInputConfig  `json:"kafka,omitempty"`
	Socket        *SocketInputConfig `json:"socket,omitempty"`
}

type FileInputConfig struct {
	Path          string `yaml:"path" json:"path" validate:"required"`
	MaxLineLength int    `yaml:"max_line_length" json:"max_line_length,omitempty"`
}

type KafkaInputConfig struct {
	Brokers         []string            `yaml:"brokers" json:"brokers" validate:"required"`
	Topic           string              `yaml:"topic" json:"topic" validate:"required"`
	ConsumerGroup   string              `yaml:"consumer_group" json:"consumer_group" validate:"required"`
	SharedGroup     bool                `yaml:"shared_group" json:"shared_group,omitempty"`
	TLS             *ClientTLSConfig    `yaml:"tls" json:"tls,omitempty"`
	Auth            *KafkaAuthConfig    `yaml:"auth" json:"auth,omitempty"`
	RawKafkaVersion string              `yaml:"kafka_version" json:"kafka_version" validate:"required"`
	KafkaVersion    sarama.KafkaVersion `yaml:"-" json:"-"`
}

type SocketInputConfig struct {
	Mode           string     `yaml:"mode" json:"mode" validate:"required,oneof=tcp unix"`
	Address        string     `yaml:"address" json:"address,omitempty" validate:"required_if=Mode tcp"`
	Path           string     `yaml:"path" json:"path,omitempty" validate:"required_if=Mode unix"`
	MaxConnections int        `yaml:"max_connections" json:"max_connections,omitempty"`
	MaxLineLength  int        `yaml:"max_line_length" json:"max_line_length,omitempty"`
	TLS            *TLSConfig `yaml:"tls" json:"tls,omitempty"`
}

type TLSConfig struct {
	CertFile string `yaml:"cert_file" json:"cert_file" validate:"required"`
	KeyFile  string `yaml:"key_file" json:"key_file" validate:"required"`
	CAFile   string `yaml:"ca_file" json:"ca_file,omitempty"`
}

type ThrottleConfig struct {
	Enabled    bool          `yaml:"enabled" json:"enabled"`
	Mode       ThrottleMode  `yaml:"mode" json:"mode,omitempty" validate:"required_if=Enabled true,omitempty,oneof=backpressure discard"`
	MaxEvents  int           `yaml:"max_events" json:"max_events,omitempty" validate:"required_if=Enabled true"`
	Period     time.Duration `yaml:"period" json:"period,omitempty" validate:"required_if=Enabled true"`
	BufferSize int           `yaml:"buffer_size" json:"buffer_size,omitempty" validate:"required_if=Enabled true"`
}

type InputBase struct {
	Type          InputType      `yaml:"type"`
	Throttle      ThrottleConfig `yaml:"throttle"`
	StartPosition StartPosition  `yaml:"start_position"`
}

func (i *InputConfig) UnmarshalYAML(data []byte) error {
	var base InputBase
	if err := yaml.Unmarshal(data, &base); err != nil {
		return err
	}
	i.Type = base.Type
	i.Throttle = base.Throttle
	i.StartPosition = base.StartPosition

	switch base.Type {
	case InputFile:
		var w struct {
			InputBase       `yaml:",inline"`
			FileInputConfig `yaml:",inline"`
		}
		if err := yaml.UnmarshalWithOptions(data, &w, yaml.DisallowUnknownField()); err != nil {
			return err
		}
		i.File = &w.FileInputConfig

	case InputKafka:
		var w struct {
			InputBase        `yaml:",inline"`
			KafkaInputConfig `yaml:",inline"`
		}
		if err := yaml.UnmarshalWithOptions(data, &w, yaml.DisallowUnknownField()); err != nil {
			return err
		}
		i.Kafka = &w.KafkaInputConfig

	case InputSocket:
		var w struct {
			InputBase         `yaml:",inline"`
			SocketInputConfig `yaml:",inline"`
		}
		if err := yaml.UnmarshalWithOptions(data, &w, yaml.DisallowUnknownField()); err != nil {
			return err
		}
		i.Socket = &w.SocketInputConfig

	default:
		return fmt.Errorf("unknown input type: %q", base.Type)
	}
	return nil
}

func prepareInput(input *InputConfig) error {
	if input.StartPosition == "" {
		input.StartPosition = StartResume
	}
	if input.Kafka != nil {
		var err error
		input.Kafka.KafkaVersion, err = sarama.ParseKafkaVersion(input.Kafka.RawKafkaVersion)
		if err != nil {
			return fmt.Errorf("kafka input: %w", err)
		}
	}
	return nil
}
