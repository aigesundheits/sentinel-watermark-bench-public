//go:build saprfc

package sap

import (
	"context"
	"fmt"
	"time"

	"github.com"
)

// RFCConfig configures direct SAP NetWeaver RFC polling (requires libsapnwrfc).
type RFCConfig struct {
	ASHost       string
	SysNr        string
	Client       string
	User         string
	Password     string
	FunctionName string // e.g., Z_SENTINEL_READ_IDOC_METRICS
	PollInterval time.Duration
}

// RFCSource polls an ABAP RFC-enabled function module directly via SAP NW RFC SDK.
type RFCSource struct {
	cfg RFCConfig
}

func NewRFCSource(cfg RFCConfig) (*RFCSource, error) {
	if cfg.ASHost == "" || cfg.FunctionName == "" {
		return nil, fmt.Errorf("source/sap/rfc: ASHost and FunctionName are required")
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 2 * time.Second
	}
	// NOTE: Bind github.com ConnectionFromParams here when linking libsapnwrfc.
	return &RFCSource{cfg: cfg}, nil
}

func (r *RFCSource) Stream(ctx context.Context) (<-chan source.Event, <-chan error) {
	out := make(chan source.Event, 1024)
	errCh := make(chan error, 1)

	go func() {
		defer close(out)
		defer close(errCh)

		ticker := time.NewTicker(r.cfg.PollInterval)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				// Invoke RFC function module and convert returned ABAP table rows via ExtractEventTime
			}
		}
	}()

	return out, errCh
}

func (r *RFCSource) Close() error {
	return nil
}
