package engine

import (
	"cmp"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/3vsms/inobi/internal/config"
	"github.com/3vsms/inobi/internal/connector"
	"github.com/3vsms/inobi/internal/state"
	"github.com/3vsms/inobi/internal/streams"
	"github.com/3vsms/inobi/internal/streams/flow"

	"github.com/IBM/sarama"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/xdg-go/scram"
)

const kafkaStartupRetries = 10

func (de *DetectionEngine) newSource(ctx context.Context) (streams.Source, error) {
	var (
		source streams.Source
		err    error
	)
	switch de.config.Input.Type {
	case config.InputFile:
		source, err = de.newTailingFileSource(ctx)
	case config.InputKafka:
		source, err = de.newKafkaSource(ctx)
	case config.InputSocket:
		source, err = de.newSocketSource(ctx)
	default:
		err = fmt.Errorf("invalid input type: %s", de.config.Input.Type)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to initialize source: %w", err)
	}
	return source, nil
}

func (de *DetectionEngine) newTailingFileSource(ctx context.Context) (streams.Source, error) {
	f := de.config.Input.File
	dropped := de.metrics.sourceLinesDropped.With(prometheus.Labels{
		"type":   string(config.InputFile),
		"reason": "oversized",
	})
	onDrop := func() {
		dropped.Inc()
		k := logKey{msg: "input line exceeds max_line_length, discarding it", ruleID: noRule}
		if de.logs.allow(slog.LevelWarn, k, nil) {
			de.Logger.Warn(k.msg, "path", f.Path, "max_line_length", cmp.Or(f.MaxLineLength, connector.DefaultMaxLineLength))
		}
	}
	opts := []connector.Opt{
		connector.WithContext(ctx),
		connector.WithLogger(de.Logger.Logger),
		connector.WithOnDrop(onDrop),
	}
	return connector.NewTailingFileSource(
		connector.FileSourceConfig{
			Path:          f.Path,
			Start:         connector.StartPosition(de.config.Input.StartPosition),
			MaxLineLength: f.MaxLineLength,
			Positions:     de.state.Sources(),
		},
		opts...,
	)
}

func (de *DetectionEngine) newKafkaSource(ctx context.Context) (streams.Source, error) {
	k := de.config.Input.Kafka
	s := sarama.NewConfig()
	s.Version = k.KafkaVersion
	s.Consumer.Group.Rebalance.GroupStrategies = []sarama.BalanceStrategy{sarama.NewBalanceStrategySticky()}
	s.Consumer.Offsets.Initial = sarama.OffsetOldest
	s.Net.DialTimeout = 5 * time.Second
	s.Net.ReadTimeout = 5 * time.Second
	if err := applyKafkaAuth(s, k.TLS, k.Auth); err != nil {
		return nil, err
	}

	var (
		client sarama.Client
		err    error
	)
	for attempt := range kafkaStartupRetries {
		client, err = sarama.NewClient(k.Brokers, s)
		if err == nil {
			break
		}
		de.Logger.Warn("failed to connect to Kafka, retrying",
			"attempt", fmt.Sprintf("%d/%d", attempt+1, kafkaStartupRetries),
			"error", err)
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("failed to connect to Kafka: %w", err)
		case <-time.After(3 * time.Second):
		}
	}
	if err != nil {
		return nil, fmt.Errorf("failed to connect to Kafka: %w", err)
	}
	opts := []connector.Opt{
		connector.WithContext(ctx),
		connector.WithLogger(de.Logger.Logger),
	}
	if !k.SharedGroup {
		opts = append(opts, connector.WithExclusiveGroup())
	}
	if de.config.AtLeastOnce() {
		drain := cmp.Or(de.config.ShutdownTimeout, config.DefaultShutdownTimeout)
		de.checkpointer = newCheckpointer(de.state, k.ConsumerGroup,
			cmp.Or(de.config.State.FlushInterval, state.DefaultFlushInterval), drain, de.Logger.Logger, de.metrics)
		opts = append(opts, connector.WithAtLeastOnce(drain, de.checkpointer))
	}
	source, err := connector.NewKafkaSource(
		client,
		k.ConsumerGroup,
		[]string{k.Topic},
		connector.StartPosition(de.config.Input.StartPosition),
		opts...,
	)
	if err != nil {
		client.Close() //nolint:errcheck
		return nil, fmt.Errorf("failed to create Kafka consumer group: %w", err)
	}
	return source, nil
}

func clientTLS(c *config.ClientTLSConfig) *connector.ClientTLSConfig {
	if c == nil {
		return nil
	}
	return &connector.ClientTLSConfig{
		Enabled:    c.Enabled,
		SkipVerify: c.SkipVerify,
		CertFile:   c.CertFile,
		KeyFile:    c.KeyFile,
		CAFile:     c.CAFile,
	}
}

func applyKafkaAuth(s *sarama.Config, tlsCfg *config.ClientTLSConfig, auth *config.KafkaAuthConfig) error {
	if tlsCfg != nil && tlsCfg.Enabled {
		tc, err := connector.NewClientTLS(clientTLS(tlsCfg))
		if err != nil {
			return fmt.Errorf("kafka TLS: %w", err)
		}
		s.Net.TLS.Enable = true
		s.Net.TLS.Config = tc
	}
	if auth != nil && auth.SASL != nil {
		s.Net.SASL.Enable = true
		s.Net.SASL.User = auth.SASL.Username
		s.Net.SASL.Password = auth.SASL.Password
		switch auth.SASL.Mechanism {
		case config.SASLSCRAMSHA256:
			s.Net.SASL.Mechanism = sarama.SASLTypeSCRAMSHA256
			s.Net.SASL.SCRAMClientGeneratorFunc = func() sarama.SCRAMClient {
				return &scramClient{HashGeneratorFcn: scram.SHA256}
			}
		case config.SASLSCRAMSHA512:
			s.Net.SASL.Mechanism = sarama.SASLTypeSCRAMSHA512
			s.Net.SASL.SCRAMClientGeneratorFunc = func() sarama.SCRAMClient {
				return &scramClient{HashGeneratorFcn: scram.SHA512}
			}
		default:
			s.Net.SASL.Mechanism = sarama.SASLTypePlaintext
		}
	}
	return nil
}

type scramClient struct {
	*scram.ClientConversation
	scram.HashGeneratorFcn
}

func (c *scramClient) Begin(userName, password, authzID string) error {
	client, err := c.NewClient(userName, password, authzID)
	if err != nil {
		return err
	}
	c.ClientConversation = client.NewConversation()
	return nil
}

func (c *scramClient) Step(challenge string) (string, error) {
	return c.ClientConversation.Step(challenge)
}

func (c *scramClient) Done() bool {
	return c.ClientConversation.Done()
}

func (de *DetectionEngine) newSocketSource(ctx context.Context) (streams.Source, error) {
	s := de.config.Input.Socket
	cfg := connector.SocketSourceConfig{
		Mode:           s.Mode,
		Address:        s.Address,
		Path:           s.Path,
		MaxConnections: s.MaxConnections,
		MaxLineLength:  s.MaxLineLength,
	}
	if s.TLS != nil {
		tlsCfg, err := buildTLSConfig(s.TLS)
		if err != nil {
			return nil, fmt.Errorf("socket TLS: %w", err)
		}
		cfg.TLS = tlsCfg
	}
	return connector.NewSocketSource(
		cfg,
		connector.WithContext(ctx),
		connector.WithLogger(de.Logger.Logger),
	)
}

func buildTLSConfig(cfg *config.TLSConfig) (*tls.Config, error) {
	cert, err := tls.LoadX509KeyPair(cfg.CertFile, cfg.KeyFile)
	if err != nil {
		return nil, fmt.Errorf("failed to load certificate: %w", err)
	}
	tlsCfg := &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS12,
	}
	if cfg.CAFile != "" {
		caPEM, err := os.ReadFile(cfg.CAFile)
		if err != nil {
			return nil, fmt.Errorf("failed to read CA file: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caPEM) {
			return nil, errors.New("failed to parse CA certificate")
		}
		tlsCfg.ClientCAs = pool
		tlsCfg.ClientAuth = tls.RequireAndVerifyClientCert
	}
	return tlsCfg, nil
}

func (de *DetectionEngine) newThrottle() (streams.Flow, error) {
	tConfig := de.config.Input.Throttle
	var mode flow.ThrottleMode
	switch tConfig.Mode {
	case config.ThrottleBackpressure:
		mode = flow.Backpressure
	case config.ThrottleDiscard:
		mode = flow.Discard
	default:
		return nil, fmt.Errorf(
			"failed to initialize throttle: invalid throttle type: %s",
			tConfig.Mode,
		)
	}
	return flow.NewThrottler(
		tConfig.MaxEvents,
		tConfig.Period,
		tConfig.BufferSize,
		mode,
	), nil
}
