package sap

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// cloudEventEnvelope models the standard CNCF CloudEvents JSON format used by SAP Event Mesh.
type cloudEventEnvelope struct {
	SpecVersion string    `json:"specversion"`
	ID          string    `json:"id"`
	Source      string    `json:"source"`
	Type        string    `json:"type"`
	Subject     string    `json:"subject"`
	Time        time.Time `json:"time"`
	Data        struct {
		Key   string  `json:"key"`
		Value float64 `json:"value"`
	} `json:"data"`
}

// EventMeshSource consumes SAP Event Mesh CloudEvents bridged to Kafka/Redpanda.
type EventMeshSource struct {
	client *kgo.Client
	topic  string
}

func NewEventMeshSource(brokers, topic, groupID string) (*EventMeshSource, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(brokers, ",")...),
		kgo.ConsumerGroup(groupID),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		return nil, fmt.Errorf("source/sap/eventmesh: create consumer: %w", err)
	}

	return &EventMeshSource{
		client: client,
		topic:  topic,
	}, nil
}

func (e *EventMeshSource) Stream(ctx context.Context) (<-chan source.Event, <-chan error) {
	out := make(chan source.Event, 4096)
	errCh := make(chan error, 1)

	go func() {
		defer close(out)
		defer close(errCh)

		for {
			fetches := e.client.PollFetches(ctx)
			if fetches.IsClientClosed() || errors.Is(fetches.Err0(), context.Canceled) {
				return
			}

			if errs := fetches.Errors(); len(errs) > 0 {
				for _, fe := range errs {
					if !errors.Is(fe.Err, context.Canceled) {
						select {
						case errCh <- fmt.Errorf("source/sap/eventmesh: fetch error: %w", fe.Err):
						default:
						}
					}
				}
				continue
			}

			fetches.EachRecord(func(rec *kgo.Record) {
				var ce cloudEventEnvelope
				if err := json.Unmarshal(rec.Value, &ce); err != nil {
					return
				}

				evTime := ce.Time.UTC()
				if evTime.IsZero() {
					evTime = rec.Timestamp.UTC()
				}

				key := ce.Data.Key
				if key == "" {
					key = ce.Subject
				}

				select {
				case <-ctx.Done():
					return
				case out <- source.Event{
					Partition:     rec.Partition,
					Key:           key,
					EventTime:     evTime,
					IngestionTime: rec.Timestamp.UTC(),
					Value:         ce.Data.Value,
					Metadata: map[string]string{
						"ce_id":     ce.ID,
						"ce_type":   ce.Type,
						"ce_source": ce.Source,
					},
				}:
				}
			})
		}
	}()

	return out, errCh
}

func (e *EventMeshSource) Close() error {
	e.client.Close()
	return nil
}
