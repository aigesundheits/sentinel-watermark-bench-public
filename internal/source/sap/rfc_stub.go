//go:build !saprfc

package sap

import (
	"context"
	"errors"
	"time"

	"github.com"
)

// RFCConfig mirrors the CGo build struct so non-SAP builds compile without libsapnwrfc.
type RFCConfig struct {
	ASHost       string
	SysNr        string
	Client       string
	User         string
	Password     string
	FunctionName string
	PollInterval time.Duration
}

type RFCSource struct{}

func NewRFCSource(_ RFCConfig) (*RFCSource, error) {
	return nil, errors.New("source/sap/rfc: binary built without -tags saprfc; rebuild with `make build-sap`")
}

func (r *RFCSource) Stream(_ context.Context) (<-chan source.Event, <-chan error) {
	out := make(chan source.Event)
	errCh := make(chan error, 1)
	close(out)
	errCh <- errors.New("source/sap/rfc: saprfc build tag not enabled")
	close(errCh)
	return out, errCh
}

func (r *RFCSource) Close() error {
	return nil
}
