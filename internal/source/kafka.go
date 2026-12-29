package source

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

type rawTelemetry struct {
	Key       string    `json:"key"`
	EventTime time.Time `json:"event_time"`
	Value     float64   `json:"value"`
}

// KafkaSource consumes standard JSON telemetry payloads from a Kafka/Redpanda topic.
type KafkaSource struct {
	client *kgo.Client
	topic  string
}

func NewKafkaSource(brokers, topic, groupID string) (*KafkaSource, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(brokers, ",")...),
		kgo.ConsumerGroup(groupID),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		return nil, fmt.Errorf("source/kafka: create consumer: %w", err)
	}

	return &KafkaSource{
		client: client,
		topic:  topic,
	}, nil
}

func (k *KafkaSource) Stream(ctx context.Context) (<-chan Event, <-chan error) {
	out := make(chan Event, 4096)
	errCh := make(chan error, 1)

	go func() {
		defer close(out)
		defer close(errCh)

		for {
			fetches := k.client.PollFetches(ctx)
			if fetches.IsClientClosed() || errors.Is(fetches.Err0(), context.Canceled) {
				return
			}

			if errs := fetches.Errors(); len(errs) > 0 {
				for _, fe := range errs {
					if !errors.Is(fe.Err, context.Canceled) {
						select {
						case errCh <- fmt.Errorf("source/kafka: fetch error on topic %s partition %d: %w", fe.Topic, fe.Partition, fe.Err):
						default:
						}
					}
				}
				continue
			}

			fetches.EachRecord(func(rec *kgo.Record) {
				var msg rawTelemetry
				if err := json.Unmarshal(rec.Value, &msg); err != nil {
					return
				}

				key := msg.Key
				if key == "" && len(rec.Key) > 0 {
					key = string(rec.Key)
				}

				evTime := msg.EventTime.UTC()
				if evTime.IsZero() {
					evTime = rec.Timestamp.UTC()
				}

				select {
				case <-ctx.Done():
					return
				case out <- Event{
					Partition:     rec.Partition,
					Key:           key,
					EventTime:     evTime,
					IngestionTime: rec.Timestamp.UTC(),
					Value:         msg.Value,
				}:
				}
			})
		}
	}()

	return out, errCh
}

func (k *KafkaSource) Close() error {
	k.client.Close()
	return nil
}
