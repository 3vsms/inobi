package connector

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/3vsms/inobi/internal/ack"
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
	handler  *kafkaGroupHandler
}

var _ streams.Source = (*KafkaSource)(nil)

// TopicPartition names a Kafka partition.
type TopicPartition struct {
	Topic     string
	Partition int32
}

func (tp TopicPartition) String() string {
	return tp.Topic + "/" + strconv.FormatInt(int64(tp.Partition), 10)
}

type Checkpoints interface {
	Offset(tp TopicPartition) (int64, bool, error)
	Checkpoint(ctx context.Context) error
}

func (ks *KafkaSource) Pause(ctx context.Context) (map[TopicPartition]int64, error) {
	return ks.handler.pause(ctx)
}

func (ks *KafkaSource) Resume() { ks.handler.gate.Unlock() }

func (ks *KafkaSource) Mark(committed map[TopicPartition]int64) { ks.handler.mark(committed) }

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
	if ks.opts.atLeastOnce && ks.opts.checkpoints == nil {
		return nil, errors.New("kafka source: at-least-once delivery needs checkpoints")
	}
	ks.handler = &kafkaGroupHandler{out: ks.out, logger: ks.opts.logger, start: start, offsets: client,
		atLeastOnce: ks.opts.atLeastOnce, drainTimeout: ks.opts.drainTimeout, checkpoints: ks.opts.checkpoints,
		markersOnly: func(tp TopicPartition, from, to int64) (bool, error) {
			return controlOnly(client, tp, from, to)
		}}
	if ks.opts.exclusive {
		ks.handler.exclusive = &exclusiveGroup{group: group, topics: topics, partitions: client.Partitions,
			remind: exclusiveRemindInterval}
	}
	go ks.process()
	return ks, nil
}

func (ks *KafkaSource) process() {
	defer close(ks.out)
	ctx := ks.opts.ctx
	handler := ks.handler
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
		ks.opts.logger.Warn("kafka source: consumer group session failed, rejoining",
			"error", err, "retry_in", backoff.String())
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

	atLeastOnce  bool
	drainTimeout time.Duration
	checkpoints  Checkpoints

	markersOnly func(tp TopicPartition, from, to int64) (bool, error)
	exclusive   *exclusiveGroup
	gate        sync.RWMutex
	mu          sync.Mutex
	claims      map[TopicPartition]*claimState
	abandoned   []*claimState
}

type claimState struct {
	tp      TopicPartition
	session sarama.ConsumerGroupSession
	claim   sarama.ConsumerGroupClaim
	tracker *ack.Tracker
	next    atomic.Int64

	probeMu              sync.Mutex
	probedFrom, probedTo int64
	probedOnlyMarkers    bool
}

func (ks *KafkaSource) CaughtUp() bool {
	return ks.handler.caughtUp()
}

func (h *kafkaGroupHandler) caughtUp() bool {
	h.mu.Lock()
	claims := make([]*claimState, 0, len(h.claims))
	for _, c := range h.claims {
		claims = append(claims, c)
	}
	h.mu.Unlock()
	if len(claims) == 0 {
		return false
	}
	for _, c := range claims {
		if !h.claimCaughtUp(c) {
			return false
		}
	}
	return true
}

func (h *kafkaGroupHandler) claimCaughtUp(c *claimState) bool {
	next, hwm := c.next.Load(), c.claim.HighWaterMarkOffset()
	switch {
	case c.tracker.InFlight() > 0:
		return false
	case hwm == 0 && next != 0:
		return false
	case next >= hwm:
		return true
	case len(c.claim.Messages()) > 0:
		return false
	}
	c.probeMu.Lock()
	defer c.probeMu.Unlock()
	if c.probedFrom == next && c.probedTo == hwm {
		return c.probedOnlyMarkers
	}
	if h.markersOnly == nil {
		return false
	}
	only, err := h.markersOnly(c.tp, next, hwm)
	if err != nil {
		h.logger.Debug("kafka source: checking for transaction markers failed", "partition", c.tp.String(), "error", err)
		return false
	}
	c.probedFrom, c.probedTo, c.probedOnlyMarkers = next, hwm, only
	return only
}

const markerProbeBytes = 64 << 10

func controlOnly(client sarama.Client, tp TopicPartition, from, to int64) (bool, error) {
	if !client.Config().Version.IsAtLeast(sarama.V0_11_0_0) {
		return false, nil
	}
	broker, err := client.Leader(tp.Topic, tp.Partition)
	if err != nil {
		return false, err
	}
	for from < to {
		req := &sarama.FetchRequest{Version: 4, MaxBytes: markerProbeBytes, Isolation: sarama.ReadUncommitted}
		req.AddBlock(tp.Topic, tp.Partition, from, markerProbeBytes, -1)
		resp, err := broker.Fetch(req)
		if err != nil {
			return false, err
		}
		block := resp.GetBlock(tp.Topic, tp.Partition)
		if block == nil {
			return false, fmt.Errorf("no fetch response for %s", tp)
		}
		if block.Err != sarama.ErrNoError {
			return false, block.Err
		}
		start := from
		for _, recs := range block.RecordsSet {
			b := recs.RecordBatch
			if b == nil {
				return false, nil
			}
			if b.PartialTrailingRecord {
				break
			}
			last := b.FirstOffset + int64(b.LastOffsetDelta)
			if last < from {
				continue
			}
			if !b.Control {
				return false, nil
			}
			from = last + 1
		}
		if from == start {
			return false, nil
		}
	}
	return true, nil
}

func (h *kafkaGroupHandler) pause(ctx context.Context) (map[TopicPartition]int64, error) {
	h.gate.Lock()
	h.mu.Lock()
	claims := make([]*claimState, 0, len(h.claims))
	for _, c := range h.claims {
		claims = append(claims, c)
	}
	abandoned := slices.Clone(h.abandoned)
	h.mu.Unlock()
	for _, c := range abandoned {
		select {
		case <-c.tracker.Idle():
		case <-ctx.Done():
			return nil, fmt.Errorf("%d messages of released partition %s in flight: %w",
				c.tracker.InFlight(), c.tp, ctx.Err())
		}
	}
	offsets := make(map[TopicPartition]int64, len(claims))
	for _, c := range claims {
		select {
		case <-c.tracker.Idle():
		case <-ctx.Done():
			return nil, fmt.Errorf("%d messages of %s in flight: %w", c.tracker.InFlight(), c.tp, ctx.Err())
		}
		if next := c.next.Load(); next >= 0 {
			offsets[c.tp] = next
		}
	}
	if len(abandoned) > 0 {
		h.mu.Lock()
		h.abandoned = slices.DeleteFunc(h.abandoned, func(c *claimState) bool { return slices.Contains(abandoned, c) })
		h.mu.Unlock()
	}
	return offsets, nil
}

func (h *kafkaGroupHandler) mark(committed map[TopicPartition]int64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for tp, next := range committed {
		if c := h.claims[tp]; c != nil {
			c.session.MarkOffset(tp.Topic, tp.Partition, next, "")
		}
	}
}

func (h *kafkaGroupHandler) register(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) *claimState {
	tp := TopicPartition{claim.Topic(), claim.Partition()}
	c := &claimState{tp: tp, session: session, claim: claim, tracker: ack.NewTracker(tp.String(), nil)}
	c.next.Store(h.initialOffset(claim))
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.claims == nil {
		h.claims = make(map[TopicPartition]*claimState)
	}
	h.claims[tp] = c
	return c
}

func (h *kafkaGroupHandler) initialOffset(claim sarama.ConsumerGroupClaim) int64 {
	offset := claim.InitialOffset()
	if offset != sarama.OffsetOldest || h.offsets == nil {
		return offset
	}
	resolved, err := h.offsets.GetOffset(claim.Topic(), claim.Partition(), sarama.OffsetOldest)
	if err != nil {
		h.logger.Debug("kafka source: looking up oldest offset failed", "partition",
			TopicPartition{claim.Topic(), claim.Partition()}.String(), "error", err)
		return offset
	}
	return resolved
}

func (h *kafkaGroupHandler) unregister(c *claimState, abandoned bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.claims[c.tp] == c {
		delete(h.claims, c.tp)
	}
	if abandoned {
		h.abandoned = append(h.abandoned, c)
	}
}

func (h *kafkaGroupHandler) Setup(session sarama.ConsumerGroupSession) error {
	if h.exclusive != nil {
		if consume, err := h.exclusive.setup(session, h.logger); err != nil || !consume {
			return err
		}
	}
	var restored map[TopicPartition]bool
	if h.atLeastOnce {
		var err error
		if restored, err = h.restoreOffsets(session); err != nil {
			return err
		}
	}
	if h.seeked || (h.start != StartBeginning && h.start != StartEnd) {
		return nil
	}
	at := sarama.OffsetOldest
	if h.start == StartEnd {
		at = sarama.OffsetNewest
	}
	for topic, partitions := range session.Claims() {
		for _, p := range partitions {
			if restored[TopicPartition{topic, p}] {
				continue
			}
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

func (h *kafkaGroupHandler) restoreOffsets(session sarama.ConsumerGroupSession) (map[TopicPartition]bool, error) {
	restored := make(map[TopicPartition]bool)
	for topic, partitions := range session.Claims() {
		for _, p := range partitions {
			tp := TopicPartition{topic, p}
			next, ok, err := h.checkpoints.Offset(tp)
			if err != nil {
				return nil, fmt.Errorf("reading checkpointed offset of %s: %w", tp, err)
			}
			if ok {
				session.MarkOffset(topic, p, next, "")
				restored[tp] = true
			}
		}
	}
	return restored, nil
}

func (*kafkaGroupHandler) Cleanup(sarama.ConsumerGroupSession) error { return nil }

func (h *kafkaGroupHandler) ConsumeClaim(session sarama.ConsumerGroupSession,
	claim sarama.ConsumerGroupClaim) error {
	if h.exclusive != nil && h.exclusive.waiting.Load() {
		return nil
	}
	if h.atLeastOnce {
		c := h.register(session, claim)
		defer h.release(c)
		h.consumeTracked(session, claim, c)
		return nil
	}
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

func (h *kafkaGroupHandler) consumeTracked(session sarama.ConsumerGroupSession,
	claim sarama.ConsumerGroupClaim, c *claimState) {
	done := session.Context().Done()
	for {
		select {
		case msg, ok := <-claim.Messages():
			if !ok || !h.handOut(c, msg, done) {
				return
			}
		case <-done:
			return
		}
	}
}

func (h *kafkaGroupHandler) handOut(c *claimState, msg *sarama.ConsumerMessage, done <-chan struct{}) bool {
	handle := h.track(c, msg.Offset)
	select {
	case h.out <- ack.Message{Value: string(msg.Value), Handle: handle}:
		return true
	case <-done:
		c.next.Store(msg.Offset)
		c.tracker.Untrack(handle)
		return false
	}
}

func (h *kafkaGroupHandler) track(c *claimState, offset int64) *ack.Handle {
	h.gate.RLock()
	defer h.gate.RUnlock()
	handle := c.tracker.Track(offset)
	c.next.Store(offset + 1)
	return handle
}

func (h *kafkaGroupHandler) release(c *claimState) {
	abandoned := false
	defer func() {
		h.unregister(c, abandoned)
		if n := c.tracker.Negative(); n > 0 {
			h.logger.Error("kafka source: delivery tracking released messages too often",
				"partition", c.tp.String(), "count", n)
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), h.drainTimeout)
	defer cancel()
	select {
	case <-c.tracker.Idle():
	case <-ctx.Done():
		h.logger.Warn("kafka source: partition released with unfinished messages, they will be consumed again; "+
			"checkpoints wait until they finish", "partition", c.tp.String(), "in_flight", c.tracker.InFlight())
		abandoned = true
		return
	}
	if err := h.checkpoints.Checkpoint(ctx); err != nil {
		h.logger.Warn("kafka source: partition released before a checkpoint included it, "+
			"its latest messages will be consumed again", "partition", c.tp.String(), "error", err)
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
		var (
			handle *ack.Handle
			key    string
		)
		if p, ok := element.(ack.Payload); ok {
			handle, key = p.Handle, p.Key
		}
		if msg == "" {
			handle.Done()
			continue
		}
		pm := &sarama.ProducerMessage{Topic: ks.topic, Value: sarama.StringEncoder(msg), Metadata: handle}
		if key != "" {
			pm.Key = sarama.StringEncoder(key)
		}
		select {
		case ks.producer.Input() <- pm:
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
		case msg, ok := <-successes:
			if !ok {
				successes = nil
				continue
			}
			if handle, ok := msg.Metadata.(*ack.Handle); ok {
				handle.Done()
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
			if handle, ok := perr.Msg.Metadata.(*ack.Handle); ok && !errors.Is(perr.Err, sarama.ErrShuttingDown) {
				handle.Done()
			}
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
