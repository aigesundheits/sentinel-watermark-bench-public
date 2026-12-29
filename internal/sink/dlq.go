package sink

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

type dlqEnvelope struct {
	SourceSystem  string            `json:"source_system"`
	Partition     int32             `json:"partition"`
	Key           string            `json:"key"`
	EventTime     time.Time         `json:"event_time"`
	IngestionTime time.Time         `json:"ingestion_time"`
	ObservedAt    time.Time         `json:"observed_at"`
	LagMillis     int64             `json:"lag_ms"`
	Value         float64           `json:"value"`
	Metadata      map[string]string `json:"metadata,omitempty"`
}

// KafkaDLQSink routes ultra-late events to a dedicated Kafka topic without bloating RocksDB state.
type KafkaDLQSink struct {
	client *kgo.Client
	topic  string
}

func NewKafkaDLQSink(brokers, topic string) (*KafkaDLQSink, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(brokers, ",")...),
		kgo.ProducerBatchMaxBytes(1<<20),
		kgo.ProducerLinger(25*time.Millisecond),
	)
	if err != nil {
		return nil, fmt.Errorf("sink/dlq: create Kafka producer: %w", err)
	}

	return &KafkaDLQSink{
		client: client,
		topic:  topic,
	}, nil
}

func (d *KafkaDLQSink) PublishLateEvent(ctx context.Context, sourceSystem string, ev source.Event) error {
	now := time.Now().UTC()
	payload, err := json.Marshal(dlqEnvelope{
		SourceSystem:  sourceSystem,
		Partition:     ev.Partition,
		Key:           ev.Key,
		EventTime:     ev.EventTime.UTC(),
		IngestionTime: ev.IngestionTime.UTC(),
		ObservedAt:    now,
		LagMillis:     now.Sub(ev.EventTime).Milliseconds(),
		Value:         ev.Value,
		Metadata:      ev.Metadata,
	})
	if err != nil {
		return fmt.Errorf("sink/dlq: marshal late event: %w", err)
	}

	rec := &kgo.Record{
		Topic: d.topic,
		Key:   []byte(ev.Key),
		Value: payload,
		Headers: []kgo.RecordHeader{
			{Key: "source_system", Value: []byte(sourceSystem)},
			{Key: "reason", Value: []byte("exceeded_allowed_lateness")},
		},
	}

	if err := d.client.ProduceSync(ctx, rec).FirstErr(); err != nil {
		return fmt.Errorf("sink/dlq: produce to %s: %w", d.topic, err)
	}
	return nil
}

func (d *KafkaDLQSink) Close() error {
	d.client.Close()
	return nil
}
