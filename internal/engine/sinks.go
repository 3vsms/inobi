package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/3vsms/inobi/internal/ack"
	"github.com/3vsms/inobi/internal/config"
	"github.com/3vsms/inobi/internal/connector"
	"github.com/3vsms/inobi/internal/streams"
	ext "github.com/3vsms/inobi/internal/streams/extension"
	"github.com/3vsms/inobi/internal/streams/flow"
	"github.com/IBM/sarama"
	"github.com/prometheus/client_golang/prometheus"
)

func (de *DetectionEngine) newFilterMarshalers() []streams.Flow {
	flows := make([]streams.Flow, 0, len(de.config.Outputs))
	for _, output := range de.config.Outputs {
		flows = append(flows, de.newFilterMarshaler(output))
	}
	return flows
}

func (de *DetectionEngine) newFilterMarshaler(output config.OutputConfig) streams.Flow {
	indent := output.Indent
	return flow.NewFlatMap(func(msg sinkMessage) []any {
		if !output.Accepts(msg.Type) {
			msg.ack.Done()
			return nil
		}
		var (
			jsonBytes []byte
			err       error
		)
		switch msg.Type {
		case config.EventTypeAlerts:
			if indent {
				jsonBytes, err = json.MarshalIndent(msg.Alert, "", "   ")
			} else {
				jsonBytes, err = json.Marshal(msg.Alert)
			}
		case config.EventTypeRiskEvents:
			if indent {
				jsonBytes, err = json.MarshalIndent(msg.RiskEvent, "", "   ")
			} else {
				jsonBytes, err = json.Marshal(msg.RiskEvent)
			}
		}
		if err != nil {
			de.Logger.Error("error marshaling JSON", "type", msg.Type)
			msg.ack.Done()
			return nil
		}
		if id := msg.id(); msg.ack != nil || id != "" {
			return []any{ack.Payload{Value: string(jsonBytes), Key: id, Handle: msg.ack}}
		}
		return []any{string(jsonBytes)}
	}, 1)
}

func (de *DetectionEngine) newSink(ctx context.Context, cancel context.CancelFunc,
	output config.OutputConfig) (streams.Sink, error) {
	switch output.Type {
	case config.OutputKafka:
		return de.newKafkaSink(ctx, output.Kafka)
	case config.OutputStdout:
		return ext.NewStdoutSink(), nil
	case config.OutputFile:
		f := output.File
		return connector.NewAppendingFileSink(
			f.Path,
			connector.WithLogger(de.Logger.Logger),
			connector.WithContext(ctx),
			connector.WithContextCancel(cancel),
			connector.WithRotation(f.MaxSizeMB, f.MaxFiles, f.Compress),
		), nil
	case config.OutputHTTP:
		return de.newHTTPSink(ctx, output)
	case config.OutputSocket:
		return de.newSocketSink(ctx, cancel, output)
	default:
		return nil, fmt.Errorf("invalid output type: %s", output.Type)
	}
}

func (de *DetectionEngine) newSinks(ctx context.Context, cancel context.CancelFunc) ([]streams.Sink, error) {
	sinks := make([]streams.Sink, 0, len(de.config.Outputs))
	for _, output := range de.config.Outputs {
		sink, err := de.newSink(ctx, cancel, output)
		if err != nil {
			return nil, fmt.Errorf("failed to initialize sink: %w", err)
		}
		sinks = append(sinks, sink)
	}
	return sinks, nil
}

func (de *DetectionEngine) newHTTPSink(ctx context.Context,
	output config.OutputConfig) (streams.Sink, error) {
	h := output.HTTP
	opts := []connector.Opt{
		connector.WithLogger(de.Logger.Logger),
		connector.WithContext(ctx),
	}
	if de.metrics.sinkConnectionFailures != nil {
		opts = append(opts, connector.WithConnectionFailureCounter(
			de.metrics.sinkConnectionFailures.With(prometheus.Labels{
				"type":   "http",
				"target": h.URI,
			}),
		))
	}
	if de.metrics.sinkMessagesDelivered != nil {
		opts = append(opts, connector.WithDeliveredCounter(
			de.metrics.sinkMessagesDelivered.With(prometheus.Labels{
				"type":   "http",
				"target": h.URI,
			}),
		))
	}
	if de.metrics.sinkMessagesRejected != nil {
		opts = append(opts, connector.WithRejectedCounter(
			de.metrics.sinkMessagesRejected.With(prometheus.Labels{
				"type":   "http",
				"target": h.URI,
				"reason": "poison_message",
			}),
		))
	}
	return connector.NewHTTPSink(
		connector.HTTPSinkConfig{
			URI:                 h.URI,
			Method:              h.Method,
			Headers:             h.Headers,
			Timeout:             h.Timeout,
			TLS:                 clientTLS(h.TLS),
			AllowStartupFailure: output.AllowStartupFailure,
			BufferMode:          string(output.EffectiveBufferMode()),
		},
		opts...,
	)
}

func (de *DetectionEngine) newSocketSink(ctx context.Context, cancel context.CancelFunc,
	output config.OutputConfig) (streams.Sink, error) {
	cfg := output.Socket
	target := cfg.Path
	if cfg.Mode != "unix" {
		target = cfg.Address
	}
	opts := []connector.Opt{
		connector.WithLogger(de.Logger.Logger),
		connector.WithContext(ctx),
		connector.WithContextCancel(cancel),
	}
	if de.metrics.sinkConnectionFailures != nil {
		opts = append(opts, connector.WithConnectionFailureCounter(
			de.metrics.sinkConnectionFailures.With(prometheus.Labels{
				"type":   "socket",
				"target": target,
			}),
		))
	}
	if de.metrics.sinkMessagesDelivered != nil {
		opts = append(opts, connector.WithDeliveredCounter(
			de.metrics.sinkMessagesDelivered.With(prometheus.Labels{
				"type":   "socket",
				"target": target,
			}),
		))
	}
	return connector.NewSocketSink(
		connector.SocketSinkConfig{
			Mode:                cfg.Mode,
			Address:             cfg.Address,
			Path:                cfg.Path,
			AllowStartupFailure: output.AllowStartupFailure,
			BufferMode:          string(output.EffectiveBufferMode()),
			TLS:                 clientTLS(cfg.TLS),
		},
		opts...,
	)
}

func (de *DetectionEngine) newKafkaSink(ctx context.Context, cfg *config.KafkaOutputConfig) (streams.Sink, error) {
	s := sarama.NewConfig()
	s.Version = cfg.KafkaVersion
	s.Net.DialTimeout = 5 * time.Second
	s.Net.ReadTimeout = 5 * time.Second
	s.Producer.Return.Successes = true
	s.Producer.Return.Errors = true
	s.Producer.Retry.Max = 10_000
	s.Producer.Retry.BackoffFunc = func(retries, _ int) time.Duration {
		backoff := time.Duration(min(
			int64(time.Second)<<min(retries, 5),
			int64(30*time.Second),
		))
		jitter := time.Duration(rand.Int64N(max(int64(backoff)/2, 1))) //nolint:gosec
		return backoff + jitter
	}
	s.Producer.Timeout = 5 * time.Second
	s.Producer.RequiredAcks = sarama.WaitForAll
	if de.config.AtLeastOnce() {
		s.Producer.Idempotent = true
		s.Net.MaxOpenRequests = 1
	}
	if err := applyKafkaAuth(s, cfg.TLS, cfg.Auth); err != nil {
		return nil, err
	}
	var (
		producer sarama.AsyncProducer
		err      error
	)
	for attempt := range kafkaStartupRetries {
		producer, err = sarama.NewAsyncProducer(cfg.Brokers, s)
		if err == nil {
			break
		}
		de.Logger.Warn("failed to create Kafka producer, retrying",
			"attempt", fmt.Sprintf("%d/%d", attempt+1, kafkaStartupRetries),
			"error", err)
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("failed to create Kafka producer: %w", err)
		case <-time.After(3 * time.Second):
		}
	}
	if err != nil {
		return nil, fmt.Errorf("failed to create Kafka producer: %w", err)
	}
	opts := []connector.Opt{
		connector.WithContext(ctx),
		connector.WithLogger(de.Logger.Logger),
	}
	target := strings.Join(cfg.Brokers, ",")
	if de.metrics.sinkConnectionFailures != nil {
		opts = append(opts, connector.WithConnectionFailureCounter(
			de.metrics.sinkConnectionFailures.With(prometheus.Labels{"type": "kafka", "target": target}),
		))
	}
	if de.metrics.sinkMessagesDelivered != nil {
		opts = append(opts, connector.WithDeliveredCounter(
			de.metrics.sinkMessagesDelivered.With(prometheus.Labels{"type": "kafka", "target": target}),
		))
	}
	return connector.NewKafkaSink(producer, cfg.Topic, opts...), nil
}

func (de *DetectionEngine) newBufferFlows(ctx context.Context) []streams.Flow {
	flows := make([]streams.Flow, len(de.config.Outputs))
	for i, output := range de.config.Outputs {
		if !config.IsNetworkOutput(output.Type) {
			continue
		}
		opts := []connector.Opt{
			connector.WithLogger(de.Logger.Logger),
			connector.WithContext(ctx),
		}
		mode := connector.BufferMode(output.EffectiveBufferMode())
		if mode == connector.BufferDrop && de.metrics.bufferMessagesDropped != nil {
			opts = append(opts, connector.WithDroppedCounter(
				de.metrics.bufferMessagesDropped.With(prometheus.Labels{
					"type":   string(output.Type),
					"target": bufferTarget(output),
				}),
			))
		}
		flows[i] = connector.NewBufferFlow(
			output.EffectiveBufferSize(),
			mode,
			opts...,
		)
	}
	return flows
}

func bufferTarget(o config.OutputConfig) string {
	switch o.Type {
	case config.OutputHTTP:
		return o.HTTP.URI
	case config.OutputSocket:
		if o.Socket.Mode == "unix" {
			return o.Socket.Path
		}
		return o.Socket.Address
	case config.OutputKafka:
		return strings.Join(o.Kafka.Brokers, ",")
	default:
		return ""
	}
}
