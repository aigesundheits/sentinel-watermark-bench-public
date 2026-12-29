#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RESULTS_DIR="${ROOT_DIR}/bench/results"

ROCKSDB_CFLAGS="${ROCKSDB_CFLAGS:--I/usr/local/include -I/usr/include}"
ROCKSDB_LDFLAGS="${ROCKSDB_LDFLAGS:--L/usr/local/lib -L/usr/lib/x86_64-linux-gnu -lrocksdb -lstdc++ -lm -lz -lsnappy -llz4 -lzstd}"

mkdir -p "${RESULTS_DIR}"

echo "==> [1/4] Checking RocksDB C headers and build prerequisites..."
if ! echo '#include <rocksdb/c.h>' | cc ${ROCKSDB_CFLAGS} -E - >/dev/null 2>&1; then
  echo "ERROR: rocksdb/c.h not found. Install librocksdb-dev (Linux) or brew install rocksdb (macOS),"
  echo "       or set ROCKSDB_CFLAGS and ROCKSDB_LDFLAGS explicitly."
  exit 1
fi

echo "==> [2/4] Building CGo RocksDB worker binary..."
cd "${ROOT_DIR}"
CGO_ENABLED=1 \
CGO_CFLAGS="${ROCKSDB_CFLAGS}" \
CGO_LDFLAGS="${ROCKSDB_LDFLAGS}" \
  go build -tags rocksdb -o "${ROOT_DIR}/bin/worker-rocksdb" ./cmd/worker

echo "==> [3/4] Running RocksDB lateness write-amplification suite (10s vs 2m vs 15m)..."
CGO_ENABLED=1 \
CGO_CFLAGS="${ROCKSDB_CFLAGS}" \
CGO_LDFLAGS="${ROCKSDB_LDFLAGS}" \
  go test -tags rocksdb -v -timeout 30m \
    -memprofile="${RESULTS_DIR}/mem.prof" \
    -run TestLatenessWriteAmplification ./bench/... | tee "${RESULTS_DIR}/benchmark_run.txt"

echo "==> [4/4] Generating heap profile SVG (if graphviz is installed)..."
if command -v dot >/dev/null 2>&1 && [[ -f "${RESULTS_DIR}/mem.prof" ]]; then
  go tool pprof -svg "${RESULTS_DIR}/mem.prof" > "${RESULTS_DIR}/pprof_heap.svg"
  echo "Saved heap profile to ${RESULTS_DIR}/pprof_heap.svg"
else
  echo "Skipping SVG generation (graphviz 'dot' not installed). Raw profile saved at ${RESULTS_DIR}/mem.prof"
fi

echo ""
echo "✅ Benchmark complete! Artifacts saved in ${RESULTS_DIR}:"
ls -lh "${RESULTS_DIR}"
