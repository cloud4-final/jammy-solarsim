package main

import (
	"fmt"
	"time"

	pb "github.com/cloud4-final/jammy-solarsim/pb/jammyv1"
	"google.golang.org/protobuf/proto"
)

type telemetry interface {
	Reading(idx int, id string, seq uint64, t time.Time) (reading, error)
}

type csvTelemetry []reading

func newFleetTelemetry(cfg fleetConfig) (telemetry, error) {
	rows, err := loadReadings(cfg.csvPath)
	if err != nil {
		return nil, err
	}
	return csvTelemetry(rows), nil
}

func (readings csvTelemetry) Reading(i int, id string, seq uint64, _ time.Time) (reading, error) {
	var rows []reading
	for _, r := range readings {
		if r.inverterIdx == i {
			rows = append(rows, r)
		}
	}
	if len(rows) == 0 {
		return reading{}, fmt.Errorf("no CSV rows for inverter_idx %d (plant %s)", i, id)
	}
	return rows[int(seq)%len(rows)], nil
}

func buildFleetBatch(f *fleet, src telemetry, cfg fleetConfig, nonce string, seq uint64, t time.Time) (*pb.EventBatch, error) {
	batchID := fmt.Sprintf("%s-%s-fleet-%06d", cfg.producerID, nonce, seq)
	nowMs := t.UTC().UnixMilli()
	eb := &pb.EventBatch{BatchId: batchID, ProducerId: cfg.producerID, Events: make([]*pb.Event, 0, len(cfg.ids))}
	for i, id := range cfg.ids {
		row, err := src.Reading(i, id, seq, t)
		if err != nil {
			return nil, err
		}
		// Preserve the per-plant curtailment clock read in fleet mode.
		payload, err := proto.MarshalOptions{Deterministic: true}.Marshal(&pb.SolarReading{
			AssetId: id, PowerKw: f.outputKW(id, row.powerKw, f.now()), IrradianceWm2: row.irradianceWm2,
			TemperatureC: row.temperatureC, Status: row.status,
		})
		if err != nil {
			return nil, err
		}
		eb.Events = append(eb.Events, &pb.Event{
			EventId: fmt.Sprintf("%s-%05d", batchID, i+1), RoutingKey: id, Profile: "solar",
			SchemaVersion: 1, EventTimeUnixMs: nowMs, Payload: payload,
		})
	}
	return eb, nil
}
