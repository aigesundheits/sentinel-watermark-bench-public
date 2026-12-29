//go:build !rocksdb

package state

import "errors"

// RocksDBConfig mirrors the CGo build struct so cmd/worker compiles without build tags.
type RocksDBConfig struct {
	Path            string
	WriteBufferSize uint64
	BlockCacheSize  uint64
	DisableWAL      bool
}

func NewRocksDBStore(_ RocksDBConfig) (Store, error) {
	return nil, errors.New("state/rocksdb: binary built without -tags rocksdb; rebuild with `make build-rocksdb` or use --state-backend=memory")
}
