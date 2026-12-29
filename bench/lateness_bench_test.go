//go:build rocksdb

package bench

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"
)

type scenarioConfig struct {
	name            string
	allowedLateness time.Duration
}

type scenarioResult struct {
	name          string
	activeWindows string
	diskSizeGB    float64
	writeAmp      float64
	p99LatencyMs  float64
}

func TestLatenessWriteAmplification(t *testing.T) {
	scenarios := []scenarioConfig{
		{name: "10 seconds", allowedLateness: 10 * time.Second},
		{name: "2 minutes", allowedLateness: 2 * time.Minute},
		{name: "15 minutes", allowedLateness: 15 * time.Minute},
	}

	const (
		totalEvents     = 2_500_000 // Increase to 10M+ for full multi-GB SSTable promotion
		cardinalityKeys = 25_000    // Distinct telemetry sensors / SAP material keys
		windowSize      = 60 * time.Second
		maxOutOfOrder   = 10 * time.Second
		lateFraction    = 0.12 // 12% of events arrive out-of-order within allowedLateness
	)

	if err := os.MkdirAll("results", 0o755); err != nil {
		t.Fatalf("failed creating bench/results dir: %v", err)
	}

	var results []scenarioResult

	for _, sc := range scenarios {
		t.Run(sc.name, func(t *testing.T) {
			dbDir := filepath.Join(os.TempDir(), fmt.Sprintf("sentinel-rocksdb-%d", sc.allowedLateness.Seconds()))
			_ = os.RemoveAll(dbDir)
			defer os.RemoveAll(dbDir)

			store, err := state.NewRocksDBStore(state.RocksDBConfig{
				Path:            dbDir,
				WriteBufferSize: 32 << 20, // 32 MiB MemTable to force realistic L0->L3 flushes
				BlockCacheSize:  64 << 20, // 64 MiB Block Cache to expose cache-spill penalty
				DisableWAL:      false,
			})
			if err != nil {
				t.Fatalf("failed opening RocksDB: %v", err)
			}
			defer store.Close()

			wmGen := watermark.NewGenerator(maxOutOfOrder, 30*time.Second)
			winMgr := window.NewTumblingManager(windowSize, sc.allowedLateness, store)

			ctx := context.Background()
			rng := rand.New(rand.NewSource(42))
			baseTime := time.Date(2026, 9, 10, 12, 0, 0, 0, time.UTC)

			latencies := make([]time.Duration, 0, totalEvents)

			for i := 0; i < totalEvents; i++ {
				// Advance stream clock ~1ms every 500 events (~500k events/sec simulation)
				streamClock := baseTime.Add(time.Duration(i/500) * time.Millisecond)
				eventTime := streamClock

				// Inject out-of-order late events distributed across the allowedLateness horizon
				if sc.allowedLateness > 0 && rng.Float64() < lateFraction {
					lag := time.Duration(rng.Int63n(int64(sc.allowedLateness)))
					eventTime = streamClock.Add(-lag)
				}

				key := fmt.Sprintf("sensor-%05d", i%cardinalityKeys)
				ev := source.Event{
					Partition:     int32(i % 8),
					Key:           key,
					EventTime:     eventTime,
					IngestionTime: streamClock,
					Value:         rng.NormFloat64()*10 + 100,
				}

				opStart := time.Now()

				wmGen.Observe(ev.Partition, ev.EventTime, streamClock)
				wm, advanced := wmGen.Advance(streamClock)

				if _, _, err := winMgr.ProcessEvent(ctx, ev, wm); err != nil {
					t.Fatalf("ProcessEvent error: %v", err)
				}

				if advanced && i%1000 == 0 {
					if _, _, err := winMgr.OnWatermark(ctx, wm); err != nil {
						t.Fatalf("OnWatermark error: %v", err)
					}
				}

				latencies = append(latencies, time.Since(opStart))
			}

			stats, err := store.Stats()
			if err != nil {
				t.Fatalf("failed reading RocksDB stats: %v", err)
			}

			// Dump raw RocksDB STATISTICS to bench/results/ for blog post verification
			logFile := filepath.Join("results", fmt.Sprintf("rocksdb_%s.log", sanitizeName(sc.name)))
			_ = os.WriteFile(logFile, []byte(stats.RawEngineStatistics), 0o644)

			p99 := computeP99Ms(latencies)
			openWindows := int(sc.allowedLateness/windowSize) + 1

			results = append(results, scenarioResult{
				name:          sc.name,
				activeWindows: fmt.Sprintf("%d", openWindows),
				diskSizeGB:    float64(stats.TotalDiskBytes) / (1024 * 1024 * 1024),
				writeAmp:      stats.WriteAmplification,
				p99LatencyMs:  p99,
			})
		})
	}

	// Print copy-pasteable Markdown summary table
	fmt.Println("\n| Allowed Lateness | Active Open Windows / Key | RocksDB Disk Size | Write Amplification | P99 Processing Latency |")
	fmt.Println("| :--- | :--- | :--- | :--- | :--- |")
	for _, r := range results {
		fmt.Printf("| **%s** | %s | %.2f GB | %.1fx | %.1f ms |\n",
			r.name, r.activeWindows, r.diskSizeGB, r.writeAmp, r.p99LatencyMs)
	}
}

func computeP99Ms(samples []time.Duration) float64 {
	if len(samples) == 0 {
		return 0
	}
	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	idx := int(float64(len(samples)) * 0.99)
	if idx >= len(samples) {
		idx = len(samples) - 1
	}
	return float64(samples[idx].Microseconds()) / 1000.0
}

func sanitizeName(s string) string {
	switch s {
	case "10 seconds":
		return "10s"
	case "2 minutes":
		return "2m"
	case "15 minutes":
		return "15m"
	default:
		return "custom"
	}
}
