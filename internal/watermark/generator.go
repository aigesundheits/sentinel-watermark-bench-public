package watermark

import (
	"math"
	"sync"
	"time"
)

// PartitionState tracks event-time progress and wall-clock liveness for one Kafka partition.
type PartitionState struct {
	maxEventTime time.Time
	lastActivity time.Time
	idle         bool
}

// Generator computes a monotonic global watermark across multiple partitions
// using bounded out-of-orderness and an idle-partition bypass timeout.
type Generator struct {
	mu               sync.Mutex
	maxOutOfOrder    time.Duration
	idleTimeout      time.Duration
	partitions       map[int32]*PartitionState
	currentWatermark time.Time
}

// NewGenerator initializes a thread-safe multi-partition watermark generator.
func NewGenerator(maxOutOfOrder, idleTimeout time.Duration) *Generator {
	return &Generator{
		maxOutOfOrder: maxOutOfOrder,
		idleTimeout:   idleTimeout,
		partitions:    make(map[int32]*PartitionState),
	}
}

// Observe records an incoming event's timestamp for a specific partition and marks it active.
func (g *Generator) Observe(partition int32, eventTime, now time.Time) {
	g.mu.Lock()
	defer g.mu.Unlock()

	ps, exists := g.partitions[partition]
	if !exists {
		ps = &PartitionState{}
		g.partitions[partition] = ps
	}

	ps.lastActivity = now
	ps.idle = false

	if eventTime.After(ps.maxEventTime) {
		ps.maxEventTime = eventTime
	}
}

// Advance evaluates all active partitions, excludes partitions exceeding idleTimeout,
// and monotonically advances the global watermark.
func (g *Generator) Advance(now time.Time) (time.Time, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()

	minWatermark := time.Unix(0, math.MaxInt64)
	activeCount := 0

	for _, ps := range g.partitions {
		// Exclude partitions silent longer than idleTimeout so low-volume partitions
		// cannot stall global watermark advancement.
		if g.idleTimeout > 0 && !ps.lastActivity.IsZero() && now.Sub(ps.lastActivity) > g.idleTimeout {
			ps.idle = true
		}
		if ps.idle || ps.maxEventTime.IsZero() {
			continue
		}

		activeCount++
		candidate := ps.maxEventTime.Add(-g.maxOutOfOrder)
		if candidate.Before(minWatermark) {
			minWatermark = candidate
		}
	}

	// Enforce strict monotonicity: watermarks never move backward.
	if activeCount > 0 && minWatermark.After(g.currentWatermark) {
		g.currentWatermark = minWatermark
		return g.currentWatermark, true
	}

	return g.currentWatermark, false
}

// Current returns the latest emitted global watermark.
func (g *Generator) Current() time.Time {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.currentWatermark
}

// IdlePartitionCount returns how many tracked partitions are currently flagged idle.
func (g *Generator) IdlePartitionCount() int {
	g.mu.Lock()
	defer g.mu.Unlock()

	count := 0
	for _, ps := range g.partitions {
		if ps.idle {
			count++
		}
	}
	return count
}
