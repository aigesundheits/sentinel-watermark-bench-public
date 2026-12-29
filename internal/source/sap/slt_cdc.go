package sap

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

type sltCDCEnvelope struct {
	DocNum      string  `json:"DOCNUM"`
	MessageType string  `json:"MESTYP"`
	CompanyCode string  `json:"BUKRS"`
	DocNumber   string  `json:"BELNR"`
	CPUDT       string  `json:"CPUDT"`
	CPUTM       string  `json:"CPUTM"`
	Timezone    string  `json:"TZONE"`
	Amount      float64 `json:"DMBTR"`
}

// SLTCDCSource consumes SAP SLT / Datasphere CDC records and extracts ABAP business timestamps.
type SLTCDCSource struct {
	client *kgo.Client
	topic  string
}

func NewSLTCDCSource(brokers, topic, groupID string) (*SLTCDCSource, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(brokers, ",")...),
		kgo.ConsumerGroup(groupID),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		return nil, fmt.Errorf("source/sap/slt_cdc: create consumer: %w", err)
	}

	return &SLTCDCSource{
		client: client,
		topic:  topic,
	}, nil
}

func (s *SLTCDCSource) Stream(ctx context.Context) (<-chan source.Event, <-chan error) {
	out := make(chan source.Event, 4096)
	errCh := make(chan error, 1)

	go func() {
		defer close(out)
		defer close(errCh)

		for {
			fetches := s.client.PollFetches(ctx)
			if fetches.IsClientClosed() || errors.Is(fetches.Err0(), context.Canceled) {
				return
			}

			if errs := fetches.Errors(); len(errs) > 0 {
				for _, fe := range errs {
					if !errors.Is(fe.Err, context.Canceled) {
						select {
						case errCh <- fmt.Errorf("source/sap/slt_cdc: fetch error: %w", fe.Err):
						default:
						}
					}
				}
				continue
			}

			fetches.EachRecord(func(rec *kgo.Record) {
				var msg sltCDCEnvelope
				if err := json.Unmarshal(rec.Value, &msg); err != nil {
					return
				}

				evTime, err := ExtractEventTime(ControlRecord{
					DocNum:       msg.DocNum,
					MessageType:  msg.MessageType,
					BusinessDate: msg.CPUDT,
					BusinessTime: msg.CPUTM,
					Timezone:     msg.Timezone,
					EnqueueTime:  rec.Timestamp.UTC(),
				})
				if err != nil {
					evTime = rec.Timestamp.UTC()
				}

				key := "BUKRS-" + msg.CompanyCode
				if msg.CompanyCode == "" && len(rec.Key) > 0 {
					key = string(rec.Key)
				}

				select {
				case <-ctx.Done():
					return
				case out <- source.Event{
					Partition:     rec.Partition,
					Key:           key,
					EventTime:     evTime,
					IngestionTime: rec.Timestamp.UTC(),
					Value:         msg.Amount,
					Metadata: map[string]string{
						"sap_docnum": msg.DocNum,
						"sap_mestyp": msg.MessageType,
						"sap_bukrs":  msg.CompanyCode,
						"sap_belnr":  msg.DocNumber,
					},
				}:
				}
			})
		}
	}()

	return out, errCh
}

func (s *SLTCDCSource) Close() error {
	s.client.Close()
	return nil
}
