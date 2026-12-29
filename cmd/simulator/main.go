package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"math/rand"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

type telemetryPayload struct {
	Key       string    `json:"key"`
	EventTime time.Time `json:"event_time"`
	Value     float64   `json:"value"`
}

func main() {
	var (
		brokers    = flag.String("brokers", "localhost:19092", "Comma-separated Kafka/Redpanda brokers")
		topic      = flag.String("topic", "telemetry-events", "Target Kafka topic")
		scenario   = flag.String("scenario", "partition-skew-burst", "Scenario: steady | partition-skew | partition-skew-burst")
		partitions = flag.Int("partitions", 8, "Number of partitions on target topic")
		ratePerSec = flag.Int("rate", 5000, "Target events per second")
		keysCount  = flag.Int("keys", 500, "Distinct sensor key cardinality")
	)
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Use ManualPartitioner so we can deterministically isolate Partition (N-1) for skew tests
	client, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(*brokers, ",")...),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
		kgo.ProducerBatchMaxBytes(1<<20),
	)
	if err != nil {
		logger.Error("failed creating Kafka producer", "error", err)
		os.Exit(1)
	}
	defer client.Close()

	logger.Info("starting telemetry simulator",
		"topic", *topic,
		"scenario", *scenario,
		"rate_per_sec", *ratePerSec,
		"partitions", *partitions,
	)

	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	startTime := time.Now().UTC()
	idlePartition := int32(*partitions - 1)
	burstInjected := false

	// Seed the idle partition once at t=0 so the worker registers it in PartitionState
	if strings.Contains(*scenario, "skew") && *partitions > 1 {
		seedRec := buildRecord(*topic, idlePartition, "sensor-staging-01", startTime, 100.0)
		if err := client.ProduceSync(ctx, seedRec).FirstErr(); err != nil {
			logger.Error("failed seeding idle partition", "error", err)
			os.Exit(1)
		}
		logger.Info("seeded low-volume partition; going silent to trigger partition skew trap", "idle_partition", idlePartition)
	}

	tickInterval := 50 * time.Millisecond
	batchSize := (*ratePerSec * int(tickInterval.Milliseconds())) / 1000
	if batchSize < 1 {
		batchSize = 1
	}

	ticker := time.NewTicker(tickInterval)
	defer ticker.Stop()

	var sent uint64
	for {
		select {
		case <-ctx.Done():
			logger.Info("simulator stopped", "total_sent", sent)
			return

		case now := <-ticker.C:
			nowUTC := now.UTC()
			elapsed := nowUTC.Sub(startTime)

			// At T+45s in burst scenarios, replay a 6-minute-old edge buffer dump
			if strings.Contains(*scenario, "burst") && !burstInjected && elapsed >= 45*time.Second {
				burstInjected = true
				logger.Warn("injecting 6-minute delayed edge buffer burst (25,000 events)...")
				injectDelayedBurst(ctx, client, *topic, *partitions, *keysCount, nowUTC, 6*time.Minute, 25_000, rng)
				logger.Info("burst replay complete")
			}

			activePartitions := *partitions
			if strings.Contains(*scenario, "skew") && *partitions > 1 {
				activePartitions = *partitions - 1 // Exclude idlePartition
			}

			for i := 0; i < batchSize; i++ {
				part := int32(rng.Intn(activePartitions))
				key := fmt.Sprintf("sensor-%04d", rng.Intn(*keysCount))

				// 10% of normal traffic arrives 2s–18s out-of-order
				evTime := nowUTC
				if rng.Float64() < 0.10 {
					evTime = nowUTC.Add(-time.Duration(2+rng.Intn(16)) * time.Second)
				}

				val := rng.NormFloat64()*5 + 100
				rec := buildRecord(*topic, part, key, evTime, val)
				client.Produce(ctx, rec, func(_ *kgo.Record, err error) {
					if err != nil && !errorsIsCanceled(err) {
						logger.Warn("async produce error", "error", err)
					}
				})
				sent++
			}
		}
	}
}

func injectDelayedBurst(
	ctx context.Context,
	client *kgo.Client,
	topic string,
	partitions int,
	keysCount int,
	now time.Time,
	lag time.Duration,
	count int,
	rng *rand.Rand,
) {
	burstBase := now.Add(-lag)
	for i := 0; i < count; i++ {
		part := int32(i % partitions)
		key := fmt.Sprintf("sensor-%04d", rng.Intn(keysCount))
		evTime := burstBase.Add(time.Duration(i) * time.Millisecond)
		rec := buildRecord(topic, part, key, evTime, rng.NormFloat64()*8+125)
		client.Produce(ctx, rec, nil)
	}
	_ = client.Flush(ctx)
}

func buildRecord(topic string, partition int32, key string, eventTime time.Time, value float64) *kgo.Record {
	payload, _ := json.Marshal(telemetryPayload{
		Key:       key,
		EventTime: eventTime,
		Value:     value,
	})
	return &kgo.Record{
		Topic:     topic,
		Partition: partition,
		Key:       []byte(key),
		Value:     payload,
	}
}

func errorsIsCanceled(err error) bool {
	return strings.Contains(err.Error(), "context canceled")
}
