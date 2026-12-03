package connector

import (
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/3vsms/inobi/internal/streams"
	"github.com/3vsms/inobi/internal/streams/flow"
	"github.com/IBM/sarama"
)

const (
	kafkaConsumeMinBackoff = 100 * time.Millisecond
	kafkaConsumeMaxBackoff = 30 * time.Second
)

type KafkaSource struct {
	client   sarama.Client
	consumer sarama.ConsumerGroup
	topics   []string
	start    StartPosition
	out      chan any
	opts     options
}

var _ streams.Source = (*KafkaSource)(nil)

func NewKafkaSource(client sarama.Client, group string, topics []string,
	start StartPosition, opts ...Opt) (*KafkaSource, error) {
	consumer, err := sarama.NewConsumerGroupFromClient(group, client)
	if err != nil {
		return nil, err
	}
	ks := &KafkaSource{
		client:   client,
		consumer: consumer,
		topics:   topics,
		start:    start,
		out:      make(chan any),
		opts:     makeDefaultOptions(),
	}
	for _, opt := range opts {
		opt(&ks.opts)
	}
	go ks.process()
	return ks, nil
}

func (ks *KafkaSource) process() {
	defer close(ks.out)
	ctx := ks.opts.ctx
	handler := &kafkaGroupHandler{out: ks.out, logger: ks.opts.logger, start: ks.start, offsets: ks.client}
	backoff := kafkaConsumeMinBackoff
	for ctx.Err() == nil {
		err := ks.consumer.Consume(ctx, ks.topics, handler)
		if err == nil || ctx.Err() != nil {
			backoff = kafkaConsumeMinBackoff
			continue
		}
		if errors.Is(err, sarama.ErrClosedConsumerGroup) {
			break
		}
		ks.opts.logger.Error("kafka source: consume failed", "error", err, "retry_in", backoff)
		select {
		case <-ctx.Done():
		case <-time.After(backoff):
		}
		backoff = min(2*backoff, kafkaConsumeMaxBackoff)
	}
	if err := ks.consumer.Close(); err != nil {
		ks.opts.logger.Warn("kafka source: failed to close consumer group", "error", err)
	}
	if err := ks.client.Close(); err != nil {
		ks.opts.logger.Warn("kafka source: failed to close client", "error", err)
	}
}

func (ks *KafkaSource) Via(operator streams.Flow) streams.Flow {
	flow.DoStream(ks, operator)
	return operator
}

func (ks *KafkaSource) Out() <-chan any {
	return ks.out
}

type offsetLookup interface {
	GetOffset(topic string, partition int32, time int64) (int64, error)
}

type kafkaGroupHandler struct {
	out     chan<- any
	logger  *slog.Logger
	start   StartPosition
	offsets offsetLookup
	seeked  bool
}

func (h *kafkaGroupHandler) Setup(session sarama.ConsumerGroupSession) error {
	if h.seeked || (h.start != StartBeginning && h.start != StartEnd) {
		return nil
	}
	at := sarama.OffsetOldest
	if h.start == StartEnd {
		at = sarama.OffsetNewest
	}
	for topic, partitions := range session.Claims() {
		for _, p := range partitions {
			offset, err := h.offsets.GetOffset(topic, p, at)
			if err != nil {
				return fmt.Errorf("looking up %s offset of %s/%d: %w", h.start, topic, p, err)
			}
			session.ResetOffset(topic, p, offset, "")
			session.MarkOffset(topic, p, offset, "")
		}
	}
	h.seeked = true
	return nil
}

func (*kafkaGroupHandler) Cleanup(sarama.ConsumerGroupSession) error { return nil }

func (h *kafkaGroupHandler) ConsumeClaim(session sarama.ConsumerGroupSession,
	claim sarama.ConsumerGroupClaim) error {
	done := session.Context().Done()
	for {
		select {
		case msg, ok := <-claim.Messages():
			if !ok {
				return nil
			}
			select {
			case h.out <- string(msg.Value):
				session.MarkMessage(msg, "")
			case <-done:
				return nil
			}
		case <-done:
			return nil
		}
	}
}

type KafkaSink struct {
	producer sarama.AsyncProducer
	topic    string
	in       chan any
	done     chan struct{}
	opts     options
}

var _ streams.Sink = (*KafkaSink)(nil)

// NewKafkaSink needs Producer.Return.Successes and Producer.Return.Errors enabled.
func NewKafkaSink(producer sarama.AsyncProducer, topic string, opts ...Opt) *KafkaSink {
	ks := &KafkaSink{
		producer: producer,
		topic:    topic,
		in:       make(chan any),
		done:     make(chan struct{}),
		opts:     makeDefaultOptions(),
	}
	for _, opt := range opts {
		opt(&ks.opts)
	}
	go ks.process()
	return ks
}

func (ks *KafkaSink) process() {
	defer close(ks.done)
	results := make(chan struct{})
	go ks.collect(results)

	ctx := ks.opts.ctx
	aborted := false
	for element := range ks.in {
		if aborted {
			continue
		}
		msg := toString(element)
		if msg == "" {
			continue
		}
		select {
		case ks.producer.Input() <- &sarama.ProducerMessage{Topic: ks.topic, Value: sarama.StringEncoder(msg)}:
		case <-ctx.Done():
			aborted = true
		}
	}
	ks.producer.AsyncClose()
	select {
	case <-results:
	case <-ctx.Done():
		ks.opts.logger.Warn("kafka sink: shutdown deadline reached, abandoning undelivered messages")
	}
}

func (ks *KafkaSink) collect(done chan<- struct{}) {
	defer close(done)
	successes, errs := ks.producer.Successes(), ks.producer.Errors()
	for successes != nil || errs != nil {
		select {
		case _, ok := <-successes:
			if !ok {
				successes = nil
				continue
			}
			if ks.opts.deliveredCounter != nil {
				ks.opts.deliveredCounter.Inc()
			}
		case perr, ok := <-errs:
			if !ok {
				errs = nil
				continue
			}
			ks.opts.logger.Error("kafka sink: delivery failed",
				slog.String("topic", ks.topic), slog.Any("error", perr.Err))
			if ks.opts.connFailureCounter != nil {
				ks.opts.connFailureCounter.Inc()
			}
		}
	}
}

func (ks *KafkaSink) In() chan<- any {
	return ks.in
}

func (ks *KafkaSink) AwaitCompletion() {
	<-ks.done
}
