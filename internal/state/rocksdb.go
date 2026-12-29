//go:build rocksdb

package state

import (
	"context"
	"fmt"
	"regexp"
	"strconv"
	"sync/atomic"
)

var writeAmpRegex = regexp.MustCompile(`Sum\s+[\d.]+\s+[\d.]+\s+[\d.]+\s+([\d.]+)`)

// RocksDBConfig tunes the LSM-tree parameters for streaming window state.
type RocksDBConfig struct {
	Path            string
	WriteBufferSize uint64 // MemTable size (e.g., 64MB)
	BlockCacheSize  uint64 // Uncompressed block cache size (e.g., 256MB)
	DisableWAL      bool   // Toggle WAL to isolate SSTable compaction cost vs. WAL sync cost
}

// RocksDBStore implements Store backed by an embedded RocksDB LSM-tree engine.
type RocksDBStore struct {
	db           *grocksdb.DB
	opts         *grocksdb.Options
	ro           *grocksdb.ReadOptions
	wo           *grocksdb.WriteOptions
	logicalBytes atomic.Uint64
}

func NewRocksDBStore(cfg RocksDBConfig) (*RocksDBStore, error) {
	if cfg.WriteBufferSize == 0 {
		cfg.WriteBufferSize = 64 << 20 // 64 MiB
	}
	if cfg.BlockCacheSize == 0 {
		cfg.BlockCacheSize = 256 << 20 // 256 MiB
	}

	bbto := grocksdb.NewDefaultBlockBasedTableOptions()
	bbto.SetBlockCache(grocksdb.NewLRUCache(cfg.BlockCacheSize))
	bbto.SetFilterPolicy(grocksdb.NewBloomFilter(10))

	opts := grocksdb.NewDefaultOptions()
	opts.SetBlockBasedTableFactory(bbto)
	opts.SetCreateIfMissing(true)
	opts.SetWriteBufferSize(cfg.WriteBufferSize)
	opts.SetMaxWriteBufferNumber(3)
	opts.SetTargetFileSizeBase(64 << 20)
	opts.SetCompression(grocksdb.LZ4Compression)
	opts.EnableStatistics() // Required to measure exact compaction & write amplification

	db, err := grocksdb.OpenDb(opts, cfg.Path)
	if err != nil {
		opts.Destroy()
		return nil, fmt.Errorf("state/rocksdb: failed opening db at %s: %w", cfg.Path, err)
	}

	ro := grocksdb.NewDefaultReadOptions()
	wo := grocksdb.NewDefaultWriteOptions()
	wo.SetDisableWAL(cfg.DisableWAL)

	return &RocksDBStore{
		db:   db,
		opts: opts,
		ro:   ro,
		wo:   wo,
	}, nil
}

func (r *RocksDBStore) Get(_ context.Context, key string) ([]byte, bool, error) {
	slice, err := r.db.Get(r.ro, []byte(key))
	if err != nil {
		return nil, false, fmt.Errorf("state/rocksdb: get error: %w", err)
	}
	defer slice.Free()

	if !slice.Exists() {
		return nil, false, nil
	}

	raw := slice.Data()
	cp := make([]byte, len(raw))
	copy(cp, raw)
	return cp, true, nil
}

func (r *RocksDBStore) Put(_ context.Context, key string, val []byte) error {
	if err := r.db.Put(r.wo, []byte(key), val); err != nil {
		return fmt.Errorf("state/rocksdb: put error: %w", err)
	}
	r.logicalBytes.Add(uint64(len(key) + len(val)))
	return nil
}

func (r *RocksDBStore) Delete(_ context.Context, key string) error {
	// Appends a tombstone marker; space is reclaimed only when compaction merges the target SSTable level
	if err := r.db.Delete(r.wo, []byte(key)); err != nil {
		return fmt.Errorf("state/rocksdb: delete error: %w", err)
	}
	return nil
}

func (r *RocksDBStore) Stats() (Stats, error) {
	estKeys, _ := strconv.ParseUint(r.db.GetProperty("rocksdb.estimate-num-keys"), 10, 64)
	liveBytes, _ := strconv.ParseUint(r.db.GetProperty("rocksdb.estimate-live-data-size"), 10, 64)
	totalSSTBytes, _ := strconv.ParseUint(r.db.GetProperty("rocksdb.total-sst-files-size"), 10, 64)
	pendingCompaction := r.db.GetProperty("rocksdb.compaction-pending") == "1"

	cfStats := r.db.GetProperty("rocksdb.cfstats")
	writeAmp := parseWriteAmplification(cfStats)

	return Stats{
		Backend:             "rocksdb",
		EstimatedKeys:       estKeys,
		LiveDataBytes:       liveBytes,
		TotalDiskBytes:      totalSSTBytes,
		WriteAmplification:  writeAmp,
		CompactionPending:   pendingCompaction,
		RawEngineStatistics: r.opts.GetStatisticsString(),
	}, nil
}

func (r *RocksDBStore) Close() error {
	r.ro.Destroy()
	r.wo.Destroy()
	r.db.Close()
	r.opts.Destroy()
	return nil
}

// parseWriteAmplification extracts the cumulative W-Amp column from rocksdb.cfstats.
func parseWriteAmplification(cfStats string) float64 {
	matches := writeAmpRegex.FindStringSubmatch(cfStats)
	if len(matches) >= 2 {
		if val, err := strconv.ParseFloat(matches[1], 64); err == nil {
			return val
		}
	}
	return 0
}
