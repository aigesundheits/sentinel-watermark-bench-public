package window

import (
	"context"
	"encoding/json"
	"fmt"
	"time"
)

// WindowResult is emitted to downstream sinks (ClickHouse / alerts) on trigger or retraction.
type WindowResult struct {
	Key         string    `json:"key"`
	WindowStart time.Time `json:"window_start"`
	WindowEnd   time.Time `json:"window_end"`
	Count       int64     `json:"count"`
	Mean        float64   `json:"mean"`
	StdDev      float64   `json:"std_dev"`
	LCL         float64   `json:"lcl"`
	UCL         float64   `json:"ucl"`
	Version     uint64    `json:"version"`    // 1 = initial fire; >1 = late-event retraction
	IsRetract   bool      `json:"is_retract"` // True if emitted during allowedLateness window
}

// WindowMeta tracks active window boundaries so OnWatermark knows which keys to trigger or purge.
type WindowMeta struct {
	Key         string
	WindowStart time.Time
	WindowEnd   time.Time
	Fired       bool
}

// TumblingManager coordinates event-time windowing, state mutations, and late-event routing.
type TumblingManager struct {
	size            time.Duration
	allowedLateness time.Duration
	store           state.Store
	active          map[string]*WindowMeta // In-memory index of open window keys awaiting trigger/purge
}

func NewTumblingManager(size, allowedLateness time.Duration, store state.Store) *TumblingManager {
	return &TumblingManager{
		size:            size,
		allowedLateness: allowedLateness,
		store:           store,
		active:          make(map[string]*WindowMeta),
	}
}

// ProcessEvent routes an incoming event into its aligned window, updates state, or flags it for DLQ.
// Returns (retractionResult, routedToDLQ, error).
func (m *TumblingManager) ProcessEvent(ctx context.Context, ev source.Event, currentWatermark time.Time) (*WindowResult, bool, error) {
	winStart := ev.EventTime.Truncate(m.size).UTC()
	winEnd := winStart.Add(m.size)
	purgeAt := winEnd.Add(m.allowedLateness)

	// Pattern 3: Event arrived past (windowEnd + allowedLateness) -> route to side-output DLQ
	if !currentWatermark.IsZero() && !currentWatermark.Before(purgeAt) {
		return nil, true, nil
	}

	stateKey := formatStateKey(ev.Key, winStart)
	acc, err := m.loadAccumulator(ctx, stateKey)
	if err != nil {
		return nil, false, err
	}

	acc.Add(ev.Value)

	meta, exists := m.active[stateKey]
	if !exists {
		meta = &WindowMeta{
			Key:         ev.Key,
			WindowStart: winStart,
			WindowEnd:   winEnd,
		}
		m.active[stateKey] = meta
	}

	// Pattern 2: Window already fired once, but we are still inside allowedLateness -> emit retraction
	var retraction *WindowResult
	if meta.Fired {
		acc.Version++
		res := buildResult(meta, acc, true)
		retraction = &res
	}

	if err := m.saveAccumulator(ctx, stateKey, acc); err != nil {
		return nil, false, err
	}

	return retraction, false, nil
}

// OnWatermark evaluates all active windows against the newly advanced watermark:
// - Fires windows where watermark >= windowEnd (if not yet fired)
// - Purges state from RocksDB where watermark >= windowEnd + allowedLateness
func (m *TumblingManager) OnWatermark(ctx context.Context, watermark time.Time) ([]WindowResult, int, error) {
	var emissions []WindowResult
	purgedCount := 0

	for stateKey, meta := range m.active {
		// 1. Trigger initial emission once watermark passes windowEnd
		if !meta.Fired && !watermark.Before(meta.WindowEnd) {
			acc, err := m.loadAccumulator(ctx, stateKey)
			if err != nil {
				return nil, purgedCount, err
			}
			acc.Version++
			meta.Fired = true

			emissions = append(emissions, buildResult(meta, acc, false))

			// Persist updated Version if window stays open for allowedLateness
			if m.allowedLateness > 0 {
				if err := m.saveAccumulator(ctx, stateKey, acc); err != nil {
					return nil, purgedCount, err
				}
			}
		}

		// 2. Purge state once watermark passes (windowEnd + allowedLateness)
		purgeAt := meta.WindowEnd.Add(m.allowedLateness)
		if !watermark.Before(purgeAt) {
			// Writes tombstone in RocksDB; triggers compaction tax if key promoted to deeper SSTable levels
			if err := m.store.Delete(ctx, stateKey); err != nil {
				return nil, purgedCount, err
			}
			delete(m.active, stateKey)
			purgedCount++
		}
	}

	return emissions, purgedCount, nil
}

func (m *TumblingManager) loadAccumulator(ctx context.Context, stateKey string) (*SPCAccumulator, error) {
	raw, found, err := m.store.Get(ctx, stateKey)
	if err != nil {
		return nil, fmt.Errorf("window: state get %s: %w", stateKey, err)
	}
	var acc SPCAccumulator
	if found && len(raw) > 0 {
		if err := json.Unmarshal(raw, &acc); err != nil {
			return nil, fmt.Errorf("window: unmarshal accumulator %s: %w", stateKey, err)
		}
	}
	return &acc, nil
}

func (m *TumblingManager) saveAccumulator(ctx context.Context, stateKey string, acc *SPCAccumulator) error {
	raw, err := json.Marshal(acc)
	if err != nil {
		return fmt.Errorf("window: marshal accumulator %s: %w", stateKey, err)
	}
	if err := m.store.Put(ctx, stateKey, raw); err != nil {
		return fmt.Errorf("window: state put %s: %w", stateKey, err)
	}
	return nil
}

func formatStateKey(key string, winStart time.Time) string {
	return fmt.Sprintf("%s|%d", key, winStart.UnixMilli())
}

func buildResult(meta *WindowMeta, acc *SPCAccumulator, isRetract bool) WindowResult {
	lcl, ucl := acc.ControlLimits()
	return WindowResult{
		Key:         meta.Key,
		WindowStart: meta.WindowStart,
		WindowEnd:   meta.WindowEnd,
		Count:       acc.Count,
		Mean:        acc.Mean,
		StdDev:      acc.StdDev(),
		LCL:         lcl,
		UCL:         ucl,
		Version:     acc.Version,
		IsRetract:   isRetract,
	}
}
