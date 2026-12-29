BINARY_DIR := bin
WORKER_BIN := $(BINARY_DIR)/worker
SIM_BIN := $(BINARY_DIR)/simulator
SAP_SIM_BIN := $(BINARY_DIR)/sap-simulator

# Optional CGo paths for RocksDB and SAP NW RFC SDK
ROCKSDB_CFLAGS ?= -I/usr/local/include
ROCKSDB_LDFLAGS ?= -L/usr/local/lib -lrocksdb -lstdc++ -lm -lz -lsnappy -llz4 -lzstd
SAPNWRFC_HOME ?= /usr/local/sap/nwrfcsdk

.PHONY: all build build-rocksdb build-sap test bench-rocksdb infra-up infra-down clean

all: test build

## Pure Go build (Zero CGo dependencies; includes Kafka + pure-Go SAP EventMesh/SLT adapters)
build:
	@mkdir -p $(BINARY_DIR)
	CGO_ENABLED=0 go build -o $(WORKER_BIN) ./cmd/worker
	CGO_ENABLED=0 go build -o $(SIM_BIN) ./cmd/simulator
	CGO_ENABLED=0 go build -o $(SAP_SIM_BIN) ./cmd/sap-simulator

## Build worker with RocksDB LSM-tree state backend enabled
build-rocksdb:
	@mkdir -p $(BINARY_DIR)
	CGO_ENABLED=1 CGO_CFLAGS="$(ROCKSDB_CFLAGS)" CGO_LDFLAGS="$(ROCKSDB_LDFLAGS)" \
		go build -tags rocksdb -o $(WORKER_BIN)-rocksdb ./cmd/worker

## Build worker with both RocksDB and SAP NetWeaver RFC CGo SDK
build-sap:
	@mkdir -p $(BINARY_DIR)
	CGO_ENABLED=1 \
		CGO_CFLAGS="$(ROCKSDB_CFLAGS) -I$(SAPNWRFC_HOME)/include" \
		CGO_LDFLAGS="$(ROCKSDB_LDFLAGS) -L$(SAPNWRFC_HOME)/lib -lsapnwrfc -lsapucum" \
		go build -tags "rocksdb saprfc" -o $(WORKER_BIN)-sap ./cmd/worker

## Run deterministic pure-Go unit tests with race detector
test:
	CGO_ENABLED=0 go test -race -v ./internal/...

## Reproduce the 10s vs 2m vs 15m RocksDB write-amplification benchmark
bench-rocksdb:
	CGO_ENABLED=1 CGO_CFLAGS="$(ROCKSDB_CFLAGS)" CGO_LDFLAGS="$(ROCKSDB_LDFLAGS)" \
		go test -tags rocksdb -v -run TestLatenessWriteAmplification ./bench/...

## Start local Redpanda (Kafka), ClickHouse, and Prometheus stack
infra-up:
	docker compose -f deploy/docker-compose.yml up -d

## Stop local infrastructure and wipe volumes
infra-down:
	docker compose -f deploy/docker-compose.yml down -v

clean:
	rm -rf $(BINARY_DIR) /tmp/sentinel-rocksdb-*

