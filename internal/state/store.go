package state

import (
	"context"
	"sync"
)

// Stats captures point-in-time storage footprint and LSM-tree compaction metrics.
type Stats struct {
	Backend             string  // "memory" or "rocksdb"
	EstimatedKeys       uint64  // Approximate live keys in state
	LiveDataBytes       uint64  // Active SSTable + MemTable payload size
	TotalDiskBytes      uint64  // Total bytes on disk (including uncompacted SSTables & tombstones)
	WriteAmplification  float64 // Total bytes written to disk / logical bytes written by user
	CompactionPending   bool    // True if background compaction is lagging behind flushes
	RawEngineStatistics string  // Full RocksDB STATISTICS dump for benchmark logs
}

// Store defines the pluggable state backend used by TumblingManager.
type Store interface {
	Get(ctx context.Context, key string) ([]byte, bool, error)
	Put(ctx context.Context, key string, val []byte) error
	Delete(ctx context.Context, key string) error
	Stats() (Stats, error)
	Close() error
}

// MemoryStore is a zero-CGo thread-safe map backend for pure-Go unit tests and lightweight runs.
type MemoryStore struct {
	mu           sync.RWMutex
	data         map[string][]byte
	logicalBytes uint64
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		data: make(map[string][]byte),
	}
}

func (m *MemoryStore) Get(_ context.Context, key string) ([]byte, bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	val, ok := m.data[key]
	if !ok {
		return nil, false, nil
	}
	cp := make([]byte, len(val))
	copy(cp, val)
	return cp, true, nil
}

func (m *MemoryStore) Put(_ context.Context, key string, val []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if prev, exists := m.data[key]; exists {
		m.logicalBytes -= uint64(len(key) + len(prev))
	}
	cp := make([]byte, len(val))
	copy(cp, val)
	m.data[key] = cp
	m.logicalBytes += uint64(len(key) + len(cp))
	return nil
}

func (m *MemoryStore) Delete(_ context.Context, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if prev, exists := m.data[key]; exists {
		m.logicalBytes -= uint64(len(key) + len(prev))
		delete(m.data, key)
	}
	return nil
}

func (m *MemoryStore) Stats() (Stats, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	return Stats{
		Backend:            "memory",
		EstimatedKeys:      uint64(len(m.data)),
		LiveDataBytes:      m.logicalBytes,
		TotalDiskBytes:     0,
		WriteAmplification: 1.0,
	}, nil
}

func (m *MemoryStore) Close() error {
	return nil
}
