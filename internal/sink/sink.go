package sink

import (
	"context"
)

// WindowSink persists initial window emissions and late-event retractions.
type WindowSink interface {
	WriteWindow(ctx context.Context, res window.WindowResult) error
	Close() error
}

// DLQSink routes ultra-late events arriving past (windowEnd + allowedLateness) to a side output.
type DLQSink interface {
	PublishLateEvent(ctx context.Context, sourceSystem string, ev source.Event) error
	Close() error
}
