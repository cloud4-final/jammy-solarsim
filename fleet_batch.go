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

func newFleetTelemetry(cfg fleetConfig) (solarTelemetry, error) {
	return newSolarTelemetry(cfg.modelConfig, len(cfg.ids))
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
	eb := &pb.EventBatch{BatchId: batchID, ProducerId: cfg.producerID, Events: make([]*pb.Event, 0, len(cfg.ids)+len(cfg.resources))}
	for i, id := range cfg.ids {
		row, err := src.Reading(i, id, seq, t)
		if err != nil {
			return nil, err
		}
		payload, err := proto.MarshalOptions{Deterministic: true}.Marshal(&pb.SolarReading{
			AssetId: id, PowerKw: f.outputKW(id, row.powerKw, t), IrradianceWm2: row.irradianceWm2,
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
	state := readResourceState(cfg.resourcesStateFile, t)
	for i, r := range cfg.resources {
		suppliedESS := r.ID == "ess-test-01" && r.Type == "ess" && state != nil && state.ESS != nil && state.ESS.valid()
		event, err := r.event(batchID, len(cfg.ids)+i+1, t, suppliedESS)
		if err != nil {
			return nil, err
		}
		if event != nil {
			if err := state.apply(event); err != nil {
				return nil, err
			}
			eb.Events = append(eb.Events, event)
		}
	}
	return eb, nil
}
