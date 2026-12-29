package watermark

import (
	"testing"
	"time"
)

func TestGenerator_BoundedOutOfOrdernessAndMonotonicity(t *testing.T) {
	base := time.Date(2026, 9, 10, 12, 0, 0, 0, time.UTC)
	gen := NewGenerator(10*time.Second, 30*time.Second)

	// 1. First event arrives at 12:00:20 -> watermark should be 12:00:10
	gen.Observe(0, base.Add(20*time.Second), base.Add(20*time.Second))
	wm, advanced := gen.Advance(base.Add(20 * time.Second))
	if !advanced || !wm.Equal(base.Add(10*time.Second)) {
		t.Fatalf("expected watermark 12:00:10, got %v (advanced=%v)", wm, advanced)
	}

	// 2. Out-of-order late event arrives (12:00:15) -> watermark must NOT move backward
	gen.Observe(0, base.Add(15*time.Second), base.Add(21*time.Second))
	wm, advanced = gen.Advance(base.Add(21 * time.Second))
	if advanced || !wm.Equal(base.Add(10*time.Second)) {
		t.Fatalf("expected watermark to remain monotonic at 12:00:10, got %v (advanced=%v)", wm, advanced)
	}

	// 3. New event advances maxEventTime to 12:00:35 -> watermark advances to 12:00:25
	gen.Observe(0, base.Add(35*time.Second), base.Add(35*time.Second))
	wm, advanced = gen.Advance(base.Add(35 * time.Second))
	if !advanced || !wm.Equal(base.Add(25*time.Second)) {
		t.Fatalf("expected watermark 12:00:25, got %v (advanced=%v)", wm, advanced)
	}
}

func TestGenerator_PartitionSkewAndIdleBypass(t *testing.T) {
	base := time.Date(2026, 9, 10, 12, 0, 0, 0, time.UTC)
	gen := NewGenerator(10*time.Second, 30*time.Second)

	// Partition 0 (high traffic) and Partition 1 (low-volume staging tenant) both observe events at T+05s
	gen.Observe(0, base.Add(5*time.Second), base.Add(5*time.Second))
	gen.Observe(1, base.Add(5*time.Second), base.Add(5*time.Second))

	wm, advanced := gen.Advance(base.Add(5 * time.Second))
	if !advanced || !wm.Equal(base.Add(-5*time.Second)) {
		t.Fatalf("expected initial watermark 11:59:55, got %v", wm)
	}

	// Partition 0 advances to T+30s, while Partition 1 receives NO traffic (elapsed = 25s < 30s idleTimeout)
	gen.Observe(0, base.Add(30*time.Second), base.Add(30*time.Second))
	wm, advanced = gen.Advance(base.Add(30 * time.Second))
	if advanced || !wm.Equal(base.Add(-5*time.Second)) {
		t.Fatalf("expected Partition 1 to hold watermark at 11:59:55 before idle timeout, got %v", wm)
	}

	// At T+36s, Partition 1 has been silent for 31s (> 30s idleTimeout) -> marked IDLE and bypassed
	wm, advanced = gen.Advance(base.Add(36 * time.Second))
	if !advanced || !wm.Equal(base.Add(20*time.Second)) {
		t.Fatalf("expected idle bypass to advance watermark to 12:00:20, got %v (advanced=%v)", wm, advanced)
	}

	// Partition 1 wakes up at T+40s with a delayed event (12:00:12).
	// Even though 12:00:12 - 10s = 12:00:02 < currentWatermark (12:00:20), strict monotonicity protects the clock.
	gen.Observe(1, base.Add(12*time.Second), base.Add(40*time.Second))
	wm, advanced = gen.Advance(base.Add(40 * time.Second))
	if advanced || !wm.Equal(base.Add(20*time.Second)) {
		t.Fatalf("expected watermark to stay at 12:00:20 when idle partition resumes with old data, got %v", wm)
	}
}

func TestGenerator_SAPBatchBurstScenario(t *testing.T) {
	base := time.Date(2026, 9, 10, 12, 0, 0, 0, time.UTC)
	gen := NewGenerator(15*time.Second, 60*time.Second)

	// Normal real-time stream progresses up to 12:10:00 (watermark = 12:09:45)
	gen.Observe(0, base.Add(10*time.Minute), base.Add(10*time.Minute))
	wm, _ := gen.Advance(base.Add(10 * time.Minute))
	if !wm.Equal(base.Add(9*time.Minute + 45*time.Second)) {
		t.Fatalf("unexpected watermark: %v", wm)
	}

	// SAP month-end IDoc queue flushes 50,000 records delayed by 6 minutes (EventTime = 12:04:00)
	for i := 0; i < 100; i++ {
		delayedTime := base.Add(4 * time.Minute).Add(time.Duration(i) * time.Millisecond)
		gen.Observe(0, delayedTime, base.Add(10*time.Minute+1*time.Second))
	}

	// Watermark must remain anchored at 12:09:45 and never regress during the burst
	wmAfterBurst, advanced := gen.Advance(base.Add(10*time.Minute + 1*time.Second))
	if advanced || !wmAfterBurst.Equal(wm) {
		t.Fatalf("SAP batch burst regressed watermark from %v to %v", wm, wmAfterBurst)
	}
}
