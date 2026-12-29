package watermark

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
)

// Metrics exposes OpenTelemetry instruments for watermark lag, idle partitions, and late-event drops.
type Metrics struct {
	WatermarkLagSeconds metric.Float64Histogram
	IdlePartitions      metric.Int64UpDownCounter
	LateEventsDLQ       metric.Int64Counter
	RetractionsEmitted  metric.Int64Counter
}

func NewMetrics() (*Metrics, error) {
	meter := otel.Meter("github.com")

	lagHist, err := meter.Float64Histogram(
		"sentinel.watermark.lag_seconds",
		metric.WithDescription("Difference between wall-clock time and global event-time watermark"),
		metric.WithUnit("s"),
	)
	if err != nil {
		return nil, err
	}

	idleCounter, err := meter.Int64UpDownCounter(
		"sentinel.watermark.idle_partitions",
		metric.WithDescription("Number of Kafka partitions currently excluded due to idleTimeout"),
	)
	if err != nil {
		return nil, err
	}

	dlqCounter, err := meter.Int64Counter(
		"sentinel.late_events.dlq_total",
		metric.WithDescription("Total events routed to side-output DLQ after exceeding allowedLateness"),
	)
	if err != nil {
		return nil, err
	}

	retractCounter, err := meter.Int64Counter(
		"sentinel.windows.retractions_total",
		metric.WithDescription("Total window update retractions emitted during allowedLateness"),
	)
	if err != nil {
		return nil, err
	}

	return &Metrics{
		WatermarkLagSeconds: lagHist,
		IdlePartitions:      idleCounter,
		LateEventsDLQ:       dlqCounter,
		RetractionsEmitted:  retractCounter,
	}, nil
}

func (m *Metrics) RecordLateDLQ(ctx context.Context) {
	if m != nil {
		m.LateEventsDLQ.Add(ctx, 1)
	}
}

func (m *Metrics) RecordRetraction(ctx context.Context) {
	if m != nil {
		m.RetractionsEmitted.Add(ctx, 1)
	}
}
