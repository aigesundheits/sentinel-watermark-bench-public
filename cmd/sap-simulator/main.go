package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"math/rand"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

// sapCDCEvent models a typical SAP SLT / Datasphere JSON envelope from accounting table BKPF/ACDOCA.
type sapCDCEvent struct {
	DocNum      string  `json:"DOCNUM"` // IDoc or SLT transaction sequence number
	MessageType string  `json:"MESTYP"` // e.g., FIDCCP02 (FI Document)
	CompanyCode string  `json:"BUKRS"`  // SAP Company Code (e.g., 1000, 2000)
	DocNumber   string  `json:"BELNR"`  // Accounting document number
	CPUDT       string  `json:"CPUDT"`  // ABAP DATS: Entry Date (YYYYMMDD)
	CPUTM       string  `json:"CPUTM"`  // ABAP TIMS: Entry Time (HHMMSS)
	Timezone    string  `json:"TZONE"`  // SAP Application Server timezone
	Amount      float64 `json:"DMBTR"`  // Local currency amount monitored for SPC anomalies
}

func main() {
	var (
		brokers    = flag.String("brokers", "localhost:19092", "Comma-separated Kafka/Redpanda brokers")
		topic      = flag.String("topic", "sap-cdc-events", "Target Kafka topic for SAP SLT/IDoc events")
		burstDelay = flag.Duration("burst-delay", 12*time.Minute, "Simulated batch posting lag for backlog replay")
		records    = flag.Int("records", 100_000, "Total SAP records to emit in the backlog burst")
		sapTZ      = flag.String("sap-timezone", "Europe/Berlin", "IANA timezone of simulated SAP S/4HANA server")
	)
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	loc, err := time.LoadLocation(*sapTZ)
	if err != nil {
		logger.Error("invalid --sap-timezone", "tz", *sapTZ, "error", err)
		os.Exit(1)
	}

	client, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(*brokers, ",")...),
		kgo.ProducerBatchMaxBytes(2<<20),
	)
	if err != nil {
		logger.Error("failed creating Kafka producer", "error", err)
		os.Exit(1)
	}
	defer client.Close()

	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	companyCodes := []string{"1000", "2000", "3000", "4500"}

	logger.Info("starting SAP S/4HANA SLT/IDoc batch-burst simulator",
		"topic", *topic,
		"burst_delay", *burstDelay,
		"records", *records,
		"sap_timezone", *sapTZ,
	)

	// Phase 1: Emit 10 seconds of normal real-time postings to establish current watermark
	logger.Info("phase 1: streaming real-time FI postings for 10s...")
	for i := 0; i < 2000; i++ {
		if ctx.Err() != nil {
			return
		}
		sapNow := time.Now().In(loc)
		rec := buildSAPRecord(*topic, i, companyCodes[i%len(companyCodes)], sapNow, *sapTZ, rng.NormFloat64()*250+5000)
		client.Produce(ctx, rec, nil)
		if i%200 == 0 {
			time.Sleep(100 * time.Millisecond)
		}
	}
	_ = client.Flush(ctx)

	// Phase 2: Dump delayed month-end batch posting backlog
	logger.Warn("phase 2: flushing delayed SAP batch posting backlog...",
		"lag", *burstDelay,
		"records", *records,
	)
	startFlush := time.Now()
	backlogStart := time.Now().In(loc).Add(-*burstDelay)

	for i := 0; i < *records; i++ {
		if ctx.Err() != nil {
			return
		}
		// Spread historical posting timestamps across a 3-minute batch window
		postingTime := backlogStart.Add(time.Duration(i%180_000) * time.Millisecond)
		bukrs := companyCodes[i%len(companyCodes)]
		rec := buildSAPRecord(*topic, 100000+i, bukrs, postingTime, *sapTZ, rng.NormFloat64()*400+5200)
		client.Produce(ctx, rec, nil)
	}

	if err := client.Flush(ctx); err != nil {
		logger.Error("failed flushing SAP backlog", "error", err)
		os.Exit(1)
	}

	logger.Info("SAP backlog burst complete",
		"records_sent", *records,
		"elapsed", time.Since(startFlush).Round(time.Millisecond),
	)
}

func buildSAPRecord(
	topic string,
	seq int,
	bukrs string,
	sapLocalTime time.Time,
	tzName string,
	amount float64,
) *kgo.Record {
	payload, _ := json.Marshal(sapCDCEvent{
		DocNum:      fmt.Sprintf("%016d", seq),
		MessageType: "FIDCCP02",
		CompanyCode: bukrs,
		DocNumber:   fmt.Sprintf("19%08d", seq),
		CPUDT:       sapLocalTime.Format("20060102"), // ABAP DATS
		CPUTM:       sapLocalTime.Format("150405"),   // ABAP TIMS
		Timezone:    tzName,
		Amount:      amount,
	})

	return &kgo.Record{
		Topic: topic,
		Key:   []byte("BUKRS-" + bukrs),
		Value: payload,
	}
}
