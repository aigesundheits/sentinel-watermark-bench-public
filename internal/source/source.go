package source

import (
	"context"
	"time"
)

// Event represents a normalized streaming record decoupled from its transport protocol.
type Event struct {
	Partition     int32             // Upstream partition ID (used for per-partition watermark tracking)
	Key           string            // Entity/metric key (e.g., sensor_id or SAP BUKRS+BELNR)
	EventTime     time.Time         // True business occurrence timestamp
	IngestionTime time.Time         // Broker/middleware enqueue timestamp
	Value         float64           // Numeric observation for Statistical Process Control (SPC)
	Metadata      map[string]string // Optional source attributes (e.g., SAP IDoc DOCNUM, MESTYP)
}

// EventSource defines a pluggable stream consumer (Kafka, SAP Event Mesh, SAP SLT CDC, etc.).
type EventSource interface {
	// Stream continuously emits normalized events onto the returned channel until ctx is canceled.
	Stream(ctx context.Context) (<-chan Event, <-chan error)
	Close() error
}
