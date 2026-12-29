package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

type config struct {
	sourceType      string
	brokers         string
	topic           string
	groupID         string
	dlqTopic        string
	clickhouseAddr  string
	stateBackend    string
	rocksdbPath     string
	windowSize      time.Duration
	maxOutOfOrder   time.Duration
	idleTimeout     time.Duration
	allowedLateness time.Duration
	watermarkTick   time.Duration
	metricsAddr     string
}

func main() {
	cfg := parseFlags()
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// 1. Expose lightweight health & diagnostics endpoint (Prometheus / pprof hook)
	go startDiagnosticsServer(ctx, cfg.metricsAddr, logger)

	// 2. Initialize pluggable state backend (Pure-Go MemoryStore or CGo RocksDBStore)
	store, err := initStateStore(cfg)
	if err != nil {
		logger.Error("failed initializing state store", "error", err)
		os.Exit(1)
	}
	defer func() {
		if cerr := store.Close(); cerr != nil {
			logger.Warn("error closing state store", "error", cerr)
		}
	}()

	// 3. Initialize pluggable upstream source (Standard Kafka or optional SAP adapter)
	src, err := initEventSource(cfg)
	if err != nil {
		logger.Error("failed initializing event source", "error", err)
		os.Exit(1)
	}
	defer src.Close()

	// 4. Initialize downstream sinks (ClickHouse ReplacingMergeTree + Kafka Late-Event DLQ)
	chSink, err := sink.NewClickHouseSink(cfg.clickhouseAddr)
	if err != nil {
		logger.Error("failed initializing ClickHouse sink", "error", err)
		os.Exit(1)
	}
	defer chSink.Close()

	dlqSink, err := sink.NewKafkaDLQSink(cfg.brokers, cfg.dlqTopic)
	if err != nil {
		logger.Error("failed initializing DLQ sink", "error", err)
		os.Exit(1)
	}
	defer dlqSink.Close()

	// 5. Wire Watermark Generator + Event-Time Tumbling Window Manager
	wmGen := watermark.NewGenerator(cfg.maxOutOfOrder, cfg.idleTimeout)
	winMgr := window.NewTumblingManager(cfg.windowSize, cfg.allowedLateness, store)

	logger.Info("sentinel-worker started",
		"source", cfg.sourceType,
		"state_backend", cfg.stateBackend,
		"window_size", cfg.windowSize,
		"max_out_of_order", cfg.maxOutOfOrder,
		"idle_timeout", cfg.idleTimeout,
		"allowed_lateness", cfg.allowedLateness,
	)

	if err := runLoop(ctx, cfg, src, wmGen, winMgr, chSink, dlqSink, store, logger); err != nil && !errors.Is(err, context.Canceled) {
		logger.Error("worker terminated with error", "error", err)
		os.Exit(1)
	}

	logger.Info("sentinel-worker shut down cleanly")
}

func runLoop(
	ctx context.Context,
	cfg config,
	src source.EventSource,
	wmGen *watermark.Generator,
	winMgr *window.TumblingManager,
	chSink sink.WindowSink,
	dlqSink sink.DLQSink,
	store state.Store,
	logger *slog.Logger,
) error {
	eventsCh, errCh := src.Stream(ctx)

	// Periodic ticker ensures idle partitions time out and advance watermarks
	// even if all partitions temporarily go quiet.
	wmTicker := time.NewTicker(cfg.watermarkTick)
	defer wmTicker.Stop()

	statsTicker := time.NewTicker(15 * time.Second)
	defer statsTicker.Stop()

	var currentWM time.Time
	var processedCount, lateDLQCount, retractionCount uint64

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()

		case err := <-errCh:
			if err != nil {
				return fmt.Errorf("source stream error: %w", err)
			}

		case ev, ok := <-eventsCh:
			if !ok {
				return nil
			}

			now := time.Now().UTC()
			wmGen.Observe(ev.Partition, ev.EventTime, now)

			retraction, routedToDLQ, err := winMgr.ProcessEvent(ctx, ev, currentWM)
			if err != nil {
				return fmt.Errorf("window process error: %w", err)
			}

			if routedToDLQ {
				lateDLQCount++
				if err := dlqSink.PublishLateEvent(ctx, cfg.sourceType, ev); err != nil {
					logger.Warn("failed publishing late event to DLQ", "key", ev.Key, "error", err)
				}
				continue
			}

			processedCount++

			// Pattern 2: Emit updated window aggregate if late event arrived inside allowedLateness
			if retraction != nil {
				retractionCount++
				if err := chSink.WriteWindow(ctx, *retraction); err != nil {
					logger.Warn("failed writing window retraction", "key", retraction.Key, "error", err)
				}
			}

		case now := <-wmTicker.C:
			wm, advanced := wmGen.Advance(now.UTC())
			if !advanced {
				continue
			}
			currentWM = wm

			emissions, purged, err := winMgr.OnWatermark(ctx, currentWM)
			if err != nil {
				return fmt.Errorf("on-watermark error: %w", err)
			}

			for _, res := range emissions {
				if err := chSink.WriteWindow(ctx, res); err != nil {
					logger.Warn("failed writing window emission", "key", res.Key, "error", err)
				}
			}

			if len(emissions) > 0 || purged > 0 {
				logger.Debug("watermark advanced",
					"watermark", currentWM.Format(time.RFC3339),
					"windows_fired", len(emissions),
					"windows_purged", purged,
				)
			}

		case <-statsTicker.C:
			st, err := store.Stats()
			if err == nil {
				logger.Info("pipeline heartbeat",
					"watermark", currentWM.Format(time.RFC3339),
					"processed", processedCount,
					"retractions", retractionCount,
					"dlq_late", lateDLQCount,
					"state_keys", st.EstimatedKeys,
					"disk_mb", float64(st.TotalDiskBytes)/(1024*1024),
					"write_amp", fmt.Sprintf("%.2fx", st.WriteAmplification),
				)
			}
		}
	}
}

func initStateStore(cfg config) (state.Store, error) {
	switch cfg.stateBackend {
	case "memory":
		return state.NewMemoryStore(), nil
	case "rocksdb":
		return state.NewRocksDBStore(state.RocksDBConfig{
			Path:            cfg.rocksdbPath,
			WriteBufferSize: 64 << 20,  // 64 MiB
			BlockCacheSize:  256 << 20, // 256 MiB
		})
	default:
		return nil, fmt.Errorf("unsupported --state-backend %q (use memory or rocksdb)", cfg.stateBackend)
	}
}

func initEventSource(cfg config) (source.EventSource, error) {
	switch cfg.sourceType {
	case "kafka":
		return source.NewKafkaSource(cfg.brokers, cfg.topic, cfg.groupID)
	case "sap-cdc":
		// Uses SAP DATS/TIMS business posting clock extraction over Kafka/SLT topic
		return sap.NewSLTCDCSource(cfg.brokers, cfg.topic, cfg.groupID)
	case "sap-eventmesh":
		// Uses CloudEvents envelope parser for SAP Event Mesh streams
		return sap.NewEventMeshSource(cfg.brokers, cfg.topic, cfg.groupID)
	default:
		return nil, fmt.Errorf("unsupported --source %q (use kafka, sap-cdc, or sap-eventmesh)", cfg.sourceType)
	}
}

func startDiagnosticsServer(ctx context.Context, addr string, logger *slog.Logger) {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	srv := &http.Server{Addr: addr, Handler: mux}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()

	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Warn("diagnostics server stopped", "error", err)
	}
}

func parseFlags() config {
	var cfg config
	flag.StringVar(&cfg.sourceType, "source", "kafka", "Upstream source adapter: kafka | sap-cdc | sap-eventmesh")
	flag.StringVar(&cfg.brokers, "brokers", "localhost:19092", "Comma-separated Kafka/Redpanda broker addresses")
	flag.StringVar(&cfg.topic, "topic", "telemetry-events", "Input Kafka topic")
	flag.StringVar(&cfg.groupID, "group-id", "sentinel-watermark-worker", "Kafka consumer group ID")
	flag.StringVar(&cfg.dlqTopic, "dlq-topic", "events-late-dlq", "Side-output DLQ topic for ultra-late events")
	flag.StringVar(&cfg.clickhouseAddr, "clickhouse-addr", "localhost:9000", "ClickHouse native TCP address")
	flag.StringVar(&cfg.stateBackend, "state-backend", "memory", "State engine: memory | rocksdb")
	flag.StringVar(&cfg.rocksdbPath, "rocksdb-path", "/tmp/sentinel-rocksdb-state", "Directory for RocksDB SSTables & WAL")
	flag.DurationVar(&cfg.windowSize, "window-size", 60*time.Second, "Tumbling event-time window duration")
	flag.DurationVar(&cfg.maxOutOfOrder, "max-out-of-order", 10*time.Second, "Bounded out-of-orderness watermark lag")
	flag.DurationVar(&cfg.idleTimeout, "idle-timeout", 30*time.Second, "Idle partition bypass timeout")
	flag.DurationVar(&cfg.allowedLateness, "allowed-lateness", 2*time.Minute, "Extra retention window for late retractions")
	flag.DurationVar(&cfg.watermarkTick, "watermark-tick", 500*time.Millisecond, "Interval to evaluate watermark advancement")
	flag.StringVar(&cfg.metricsAddr, "metrics-addr", ":2112", "HTTP address for health & metrics")
	flag.Parse()
	return cfg
}
