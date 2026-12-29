package window

import (
	"context"
	"testing"
	"time"

	"github.com"
)

func TestTumblingManager_OnTimeFireRetractionAndPurge(t *testing.T) {
	ctx := context.Background()
	store := state.NewMemoryStore()
	mgr := NewTumblingManager(60*time.Second, 2*time.Minute, store)

	base := time.Date(2026, 9, 10, 12, 0, 0, 0, time.UTC)

	// 1. Two on-time events arrive in [12:00:00, 12:01:00)
	_, dlq, err := mgr.ProcessEvent(ctx, source.Event{
		Partition: 0,
		Key:       "sensor-01",
		EventTime: base.Add(10 * time.Second),
		Value:     100,
	}, base)
	if err != nil || dlq {
		t.Fatalf("unexpected error=%v dlq=%v", err, dlq)
	}

	_, dlq, err = mgr.ProcessEvent(ctx, source.Event{
		Partition: 0,
		Key:       "sensor-01",
		EventTime: base.Add(40 * time.Second),
		Value:     110,
	}, base.Add(30*time.Second))
	if err != nil || dlq {
		t.Fatalf("unexpected error=%v dlq=%v", err, dlq)
	}

	// 2. Watermark crosses windowEnd (12:01:00) -> window fires initial emission (Version 1)
	emissions, purged, err := mgr.OnWatermark(ctx, base.Add(60*time.Second))
	if err != nil {
		t.Fatalf("OnWatermark failed: %v", err)
	}
	if len(emissions) != 1 || emissions[0].Version != 1 || emissions[0].IsRetract {
		t.Fatalf("expected 1 initial emission with version=1, got %+v", emissions)
	}
	if emissions[0].Count != 2 || emissions[0].Mean != 105 {
		t.Fatalf("expected count=2 mean=105, got count=%d mean=%v", emissions[0].Count, emissions[0].Mean)
	}
	// State must NOT be purged yet because allowedLateness is 2m (purgeAt = 12:03:00)
	if purged != 0 {
		t.Fatalf("expected 0 purged windows during allowedLateness, got %d", purged)
	}

	// 3. Late event arrives for 12:00:25 while watermark is 12:01:30 (< 12:03:00) -> emits retraction (Version 2)
	retract, dlq, err := mgr.ProcessEvent(ctx, source.Event{
		Partition: 0,
		Key:       "sensor-01",
		EventTime: base.Add(25 * time.Second),
		Value:     120,
	}, base.Add(90*time.Second))
	if err != nil || dlq || retract == nil {
		t.Fatalf("expected retraction emission, got retract=%+v dlq=%v err=%v", retract, dlq, err)
	}
	if retract.Version != 2 || !retract.IsRetract || retract.Count != 3 || retract.Mean != 110 {
		t.Fatalf("unexpected retraction payload: %+v", retract)
	}

	// 4. Watermark crosses purgeAt (12:03:00) -> state deleted from store
	_, purged, err = mgr.OnWatermark(ctx, base.Add(3*time.Minute))
	if err != nil || purged != 1 {
		t.Fatalf("expected 1 purged window at 12:03:00, got purged=%d err=%v", purged, err)
	}

	// 5. Ultra-late event arrives after 12:03:00 -> routed straight to DLQ
	_, dlq, err = mgr.ProcessEvent(ctx, source.Event{
		Partition: 0,
		Key:       "sensor-01",
		EventTime: base.Add(15 * time.Second),
		Value:     95,
	}, base.Add(3*time.Minute+5*time.Second))
	if err != nil || !dlq {
		t.Fatalf("expected ultra-late event to route to DLQ, got dlq=%v err=%v", dlq, err)
	}
}
