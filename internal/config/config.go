// Package config handles loading and validation of the main configuration file.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/IBM/sarama"

	"github.com/3vsms/inobi/internal/loader"
)

type LoggingType string

const (
	LoggingFile   LoggingType = "file"
	LoggingStdout LoggingType = "stdout"
)

type LoggingLevel string

const (
	LoggingDebug    LoggingLevel = "debug"
	LoggingInfo     LoggingLevel = "info"
	LoggingWarn     LoggingLevel = "warn"
	LoggingError    LoggingLevel = "error"
	LoggingDisabled LoggingLevel = "disabled"
)

type Config struct {
	Input           InputConfig       `yaml:"input" json:"input"`
	Outputs         []OutputConfig    `yaml:"outputs" json:"outputs" validate:"required"`
	Rules           RulesConfig       `yaml:"rules" json:"rules"`
	Functions       FunctionsConfig   `yaml:"functions" json:"functions,omitzero"`
	Scopes          ScopesConfig      `yaml:"scopes" json:"scopes,omitzero"`
	Logging         LoggingConfig     `yaml:"logging" json:"logging"`
	Metrics         MetricsConfig     `yaml:"metrics" json:"metrics,omitzero"`
	Concurrency     ConcurrencyConfig `yaml:"concurrency" json:"concurrency,omitzero"`
	State           StateConfig       `yaml:"state" json:"state,omitzero"`
	GeoIP           GeoIPConfig       `yaml:"geoip" json:"geoip,omitzero"`
	Risk            *RiskConfig       `yaml:"risk" json:"risk,omitempty"`
	ShutdownTimeout time.Duration     `yaml:"shutdown_timeout" json:"shutdown_timeout,omitempty" validate:"gte=0"`
	Delivery        Delivery          `yaml:"delivery" json:"delivery,omitempty" validate:"omitempty,oneof=at-most-once at-least-once"`
}

type Delivery string

const (
	DeliveryAtMostOnce  Delivery = "at-most-once"
	DeliveryAtLeastOnce Delivery = "at-least-once"
)

func (c *Config) AtLeastOnce() bool {
	return c.Delivery == DeliveryAtLeastOnce
}

type FunctionsConfig struct {
	Directory string `yaml:"directory" json:"directory,omitempty"`
}

type KafkaAuthConfig struct {
	SASL *KafkaSASLConfig `yaml:"sasl" json:"sasl,omitempty"`
}

type SASLMechanism string

const (
	SASLPlain       SASLMechanism = "PLAIN"
	SASLSCRAMSHA256 SASLMechanism = "SCRAM-SHA-256"
	SASLSCRAMSHA512 SASLMechanism = "SCRAM-SHA-512"
)

type KafkaSASLConfig struct {
	Mechanism SASLMechanism `yaml:"mechanism" json:"mechanism" validate:"required,oneof=PLAIN SCRAM-SHA-256 SCRAM-SHA-512"`
	Username  string        `yaml:"username" json:"username" validate:"required"`
	Password  string        `yaml:"password" json:"-" validate:"required"`
}

type RulesConfig struct {
	Directory string `yaml:"directory" json:"directory,omitempty" validate:"required"`
}

type ScopesConfig struct {
	Directory string `yaml:"directory" json:"directory,omitempty"`
}

type StateConfig struct {
	Directory string `yaml:"directory" json:"directory,omitempty"`
	// FlushInterval bounds how much state a crash can lose (default 1s).
	FlushInterval time.Duration `yaml:"flush_interval" json:"flush_interval,omitempty" validate:"gte=0"`
	InMemory      bool          `yaml:"-" json:"-"`
}

func (s StateConfig) IsZero() bool {
	return s.Directory == "" && s.FlushInterval == 0
}

type LoggingConfig struct {
	Type   LoggingType  `yaml:"type" json:"type" validate:"omitempty,oneof=file stdout"`
	Level  LoggingLevel `yaml:"level" json:"level" validate:"omitempty,oneof=debug info warn error"`
	Path   string       `yaml:"path" json:"path,omitempty" validate:"required_if=Type file"`
	Writer io.Writer    `yaml:"-" json:"-"`
}

type MetricsConfig struct {
	Port int `yaml:"port" json:"port,omitempty"`
}

type ConcurrencyConfig struct {
	ParseWorkers    *int `yaml:"parse_workers" json:"parse_workers,omitempty"`
	MatchWorkers    *int `yaml:"match_workers" json:"match_workers,omitempty"`
	ExtMatchWorkers *int `yaml:"extended_match_workers" json:"extended_match_workers,omitempty"`
	// CompositeWorkers shards composite evaluation by rule and group key.
	CompositeWorkers *int `yaml:"composite_workers" json:"composite_workers,omitempty"`
}

type GeoIPConfig struct {
	Path string `yaml:"path" json:"path,omitempty"`
}

const DefaultShutdownTimeout = 10 * time.Second

func LoadConfig(path string) (Config, error) {
	raw, err := os.ReadFile(path) //nolint:gosec // no file inclusion risk (G304)
	if err != nil {
		return Config{}, fmt.Errorf("failed to load config: %w", err)
	}
	expanded, err := expandEnv(string(raw))
	if err != nil {
		return Config{}, fmt.Errorf("failed to load config: %s: %w", path, err)
	}
	var cfg Config
	if err := loader.LoadYAMLBytes([]byte(expanded), &cfg, true); err != nil {
		return Config{}, fmt.Errorf("failed to load config: %s: %w", path, err)
	}
	if err := validateConcurrency(&cfg.Concurrency); err != nil {
		return Config{}, fmt.Errorf("failed to load config: %w", err)
	}
	if err := prepareInput(&cfg.Input); err != nil {
		return Config{}, fmt.Errorf("failed to load config: %w", err)
	}
	if err := prepareOutputs(cfg.Outputs); err != nil {
		return Config{}, fmt.Errorf("failed to load config: %w", err)
	}
	if cfg.Logging.Type == "" {
		cfg.Logging.Type = LoggingStdout
	}
	if cfg.Logging.Level == "" {
		cfg.Logging.Level = LoggingInfo
	}
	if cfg.State.Directory == "" {
		cfg.State.Directory = "./state"
	}
	if cfg.ShutdownTimeout == 0 {
		cfg.ShutdownTimeout = DefaultShutdownTimeout
	}
	resolvePaths(&cfg, filepath.Dir(path))
	if err := validateRiskConfig(cfg.Risk); err != nil {
		return Config{}, fmt.Errorf("failed to load config: %w", err)
	}
	if err := validateDelivery(&cfg); err != nil {
		return Config{}, fmt.Errorf("failed to load config: %w", err)
	}
	return cfg, nil
}

func NewTestConfig(geoDB string, logBuf *bytes.Buffer) Config {
	logLevel := LoggingDisabled
	if logBuf != nil {
		logLevel = LoggingDebug
	}
	config := Config{
		Input: InputConfig{
			Type: InputTest,
		},
		Outputs: []OutputConfig{
			{Type: OutputTest, Events: []EventType{EventTypeAlerts}},
		},
		Logging: LoggingConfig{
			Type:   LoggingStdout,
			Writer: logBuf,
			Level:  logLevel,
		},
		Concurrency: ConcurrencyConfig{
			ParseWorkers:     new(1),
			MatchWorkers:     new(1),
			ExtMatchWorkers:  new(1),
			CompositeWorkers: new(1),
		},
		State: StateConfig{
			Directory: "",
			InMemory:  true,
		},
		GeoIP: GeoIPConfig{
			Path: geoDB,
		},
	}
	return config
}

func validateConcurrency(cc *ConcurrencyConfig) error {
	// Distinguish between not set and 0
	if cc.ParseWorkers == nil {
		cc.ParseWorkers = new(1)
	}
	if cc.MatchWorkers == nil {
		cc.MatchWorkers = new(1)
	}
	if cc.ExtMatchWorkers == nil {
		cc.ExtMatchWorkers = new(1)
	}
	if cc.CompositeWorkers == nil {
		cc.CompositeWorkers = new(1)
	}
	if *cc.ParseWorkers <= 0 {
		return errors.New("parse_workers must be greater than 0")
	}
	if *cc.MatchWorkers <= 0 {
		return errors.New("match_workers must be greater than 0")
	}
	if *cc.ExtMatchWorkers <= 0 {
		return errors.New("extended_match_workers must be greater than 0")
	}
	if *cc.CompositeWorkers <= 0 {
		return errors.New("composite_workers must be greater than 0")
	}
	return nil
}

func validateDelivery(cfg *Config) error {
	if cfg.Delivery == "" {
		cfg.Delivery = DeliveryAtMostOnce
	}
	if !cfg.AtLeastOnce() {
		return nil
	}
	if cfg.Input.Type != InputKafka {
		return fmt.Errorf("delivery %q requires a kafka input", cfg.Delivery)
	}
	if cfg.Input.Throttle.Enabled && cfg.Input.Throttle.Mode == ThrottleDiscard {
		return fmt.Errorf("delivery %q cannot be combined with throttle mode %q", cfg.Delivery, ThrottleDiscard)
	}
	for i := range cfg.Outputs {
		o := &cfg.Outputs[i]
		if o.Type != OutputKafka {
			return fmt.Errorf("output %d: delivery %q supports only kafka outputs", i, cfg.Delivery)
		}
		if o.Kafka != nil && !o.Kafka.KafkaVersion.IsAtLeast(sarama.V0_11_0_0) {
			return fmt.Errorf("output %d: delivery %q requires kafka_version 0.11.0 or later", i, cfg.Delivery)
		}
		if o.EffectiveBufferMode() == BufferDrop {
			return fmt.Errorf("output %d: delivery %q cannot be combined with buffer_mode %q", i, cfg.Delivery, BufferDrop)
		}
	}
	return nil
}
