package connector

import (
	"fmt"
	"log/slog"
	"slices"
	"sync/atomic"
	"time"

	"github.com/IBM/sarama"
)

const exclusiveRemindInterval = time.Minute

// exclusiveGroup keeps a Kafka source from consuming while its consumer group
// session lacks some partitions of its topics.
type exclusiveGroup struct {
	group      string
	topics     []string
	partitions func(topic string) ([]int32, error)
	remind     time.Duration
	waiting    atomic.Bool
	waited     bool
}

func (e *exclusiveGroup) setup(session sarama.ConsumerGroupSession, logger *slog.Logger) (bool, error) {
	missing, err := e.missing(session.Claims())
	if err != nil {
		return false, err
	}
	if len(missing) == 0 {
		e.waiting.Store(false)
		if e.waited {
			logger.Info("kafka source: all partitions assigned, consuming", "consumer_group", e.group)
			e.waited = false
		}
		return true, nil
	}
	e.waiting.Store(true)
	e.waited = true
	warn := func() {
		logger.Warn("kafka source: waiting for partitions held by another consumer group member",
			"consumer_group", e.group, "missing", missing,
			"hint", "a crashed instance leaves when its session times out; set shared_group: true to share the group on purpose")
	}
	warn()
	ticker := time.NewTicker(e.remind)
	defer ticker.Stop()
	for {
		select {
		case <-session.Context().Done():
			return false, nil
		case <-ticker.C:
			warn()
		}
	}
}

func (e *exclusiveGroup) missing(claims map[string][]int32) ([]string, error) {
	var missing []string
	for _, topic := range e.topics {
		all, err := e.partitions(topic)
		if err != nil {
			return nil, fmt.Errorf("listing partitions of %s: %w", topic, err)
		}
		for _, p := range all {
			if !slices.Contains(claims[topic], p) {
				missing = append(missing, TopicPartition{topic, p}.String())
			}
		}
	}
	return missing, nil
}
