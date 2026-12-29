package sap

import (
	"fmt"
	"strings"
	"time"
)

// ControlRecord models common timestamp fields found in SAP IDoc EDIDC or SLT CDC headers.
type ControlRecord struct {
	DocNum       string // IDoc number or CDC transaction ID
	MessageType  string // e.g., MATMAS, ORDERS, FIDCCP02
	BusinessDate string // SAP DATS format: "YYYYMMDD" (e.g., CPUDT / CREDAT)
	BusinessTime string // SAP TIMS format: "HHMMSS"   (e.g., CPUTM / CRETIM)
	Timezone     string // IANA timezone of the SAP application server (e.g., "Europe/Berlin", "UTC")
	EnqueueTime  time.Time
}

// ExtractEventTime parses SAP DATS/TIMS pairs into a UTC time.Time for watermark evaluation.
// If SAP sends initial/blank dates ("00000000"), it safely falls back to EnqueueTime.
func ExtractEventTime(rec ControlRecord) (time.Time, error) {
	dateStr := strings.TrimSpace(rec.BusinessDate)
	timeStr := strings.TrimSpace(rec.BusinessTime)

	// Handle uninitialized ABAP DATS/TIMS values
	if dateStr == "" || dateStr == "00000000" {
		if !rec.EnqueueTime.IsZero() {
			return rec.EnqueueTime.UTC(), nil
		}
		return time.Time{}, fmt.Errorf("sap/idoc_clock: missing both business date and enqueue time for doc %s", rec.DocNum)
	}

	if timeStr == "" || timeStr == "000000" {
		timeStr = "000000"
	}

	loc := time.UTC
	if rec.Timezone != "" {
		loadedLoc, err := time.LoadLocation(rec.Timezone)
		if err != nil {
			return time.Time{}, fmt.Errorf("sap/idoc_clock: invalid timezone %q: %w", rec.Timezone, err)
		}
		loc = loadedLoc
	}

	parsed, err := time.ParseInLocation("20060102150405", dateStr+timeStr, loc)
	if err != nil {
		return time.Time{}, fmt.Errorf("sap/idoc_clock: failed parsing DATS/TIMS (%s %s): %w", dateStr, timeStr, err)
	}

	return parsed.UTC(), nil
}
