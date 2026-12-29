package sap

import (
	"testing"
	"time"
)

func TestExtractEventTime(t *testing.T) {
	enqueueFallback := time.Date(2026, 9, 10, 14, 0, 0, 0, time.UTC)

	tests := []struct {
		name      string
		rec       ControlRecord
		wantUTC   time.Time
		expectErr bool
	}{
		{
			name: "Valid Europe/Berlin CEST timestamp converts to UTC (-2h)",
			rec: ControlRecord{
				DocNum:       "0000000000123456",
				MessageType:  "FIDCCP02",
				BusinessDate: "20260910",
				BusinessTime: "143015",
				Timezone:     "Europe/Berlin",
				EnqueueTime:  enqueueFallback,
			},
			wantUTC: time.Date(2026, 9, 10, 12, 30, 15, 0, time.UTC),
		},
		{
			name: "Initial ABAP date 00000000 falls back to EnqueueTime",
			rec: ControlRecord{
				DocNum:       "0000000000123457",
				BusinessDate: "00000000",
				BusinessTime: "000000",
				EnqueueTime:  enqueueFallback,
			},
			wantUTC: enqueueFallback,
		},
		{
			name: "Blank time defaults to midnight 00:00:00",
			rec: ControlRecord{
				DocNum:       "0000000000123458",
				BusinessDate: "20260910",
				BusinessTime: "",
				Timezone:     "UTC",
			},
			wantUTC: time.Date(2026, 9, 10, 0, 0, 0, 0, time.UTC),
		},
		{
			name: "Missing both business date and enqueue time returns error",
			rec: ControlRecord{
				DocNum:       "0000000000123459",
				BusinessDate: "00000000",
			},
			expectErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ExtractEventTime(tc.rec)
			if tc.expectErr {
				if err == nil {
					t.Fatalf("expected error, got nil")
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !got.Equal(tc.wantUTC) {
				t.Fatalf("got %v, want %v", got, tc.wantUTC)
			}
		})
	}
}
