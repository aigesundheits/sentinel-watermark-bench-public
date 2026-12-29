package sink

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com"
)

// SAPODataSink pushes SPC control-limit breaches or window emissions back to SAP S/4HANA / Cloud Integration via REST/OData.
type SAPODataSink struct {
	endpoint   string
	username   string
	password   string
	httpClient *http.Client
}

type sapAlertPayload struct {
	MetricKey   string  `json:"MetricKey"`
	WindowStart string  `json:"WindowStart"`
	WindowEnd   string  `json:"WindowEnd"`
	Observation int64   `json:"ObservationCount"`
	MeanValue   float64 `json:"MeanValue"`
	UpperLimit  float64 `json:"UpperControlLimit"`
	LowerLimit  float64 `json:"LowerControlLimit"`
	Version     uint64  `json:"Version"`
	IsRetract   bool    `json:"IsRetraction"`
}

func NewSAPODataSink(endpoint, username, password string) *SAPODataSink {
	return &SAPODataSink{
		endpoint: endpoint,
		username: username,
		password: password,
		httpClient: &http.Client{
			Timeout: 5 * time.Second,
		},
	}
}

func (s *SAPODataSink) WriteWindow(ctx context.Context, res window.WindowResult) error {
	body, err := json.Marshal(sapAlertPayload{
		MetricKey:   res.Key,
		WindowStart: res.WindowStart.UTC().Format(time.RFC3339),
		WindowEnd:   res.WindowEnd.UTC().Format(time.RFC3339),
		Observation: res.Count,
		MeanValue:   res.Mean,
		UpperLimit:  res.UCL,
		LowerLimit:  res.LCL,
		Version:     res.Version,
		IsRetract:   res.IsRetract,
	})
	if err != nil {
		return fmt.Errorf("sink/sap_odata: marshal payload: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.endpoint, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("sink/sap_odata: build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	if s.username != "" {
		req.SetBasicAuth(s.username, s.password)
	}

	resp, err := s.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("sink/sap_odata: post to %s: %w", s.endpoint, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 300 {
		return fmt.Errorf("sink/sap_odata: unexpected HTTP status %d", resp.StatusCode)
	}
	return nil
}

func (s *SAPODataSink) Close() error {
	s.httpClient.CloseIdleConnections()
	return nil
}
