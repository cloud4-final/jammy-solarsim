package main

import (
	"math"
	"net/http"
	"testing"
	"time"

	pb "github.com/cloud4-final/jammy-solarsim/pb/jammyv1"
	"google.golang.org/protobuf/proto"
)

func TestFleetBatchTelemetryContractAndCurtailment(t *testing.T) {
	at := time.Date(2026, time.June, 21, 12, 0, 0, 0, testKST())
	c := &clock{t: at}
	ids := []string{"plant-test-01", "plant-test-02", "plant-test-03", "pv-smoke-01"}
	cfg := fleetConfig{
		ids:         ids,
		producerID:  "solarsim",
		modelConfig: testModelConfig(t, "-sky", "clear", "-plant-capacity-kw", "20,20,20,100"),
	}
	src, err := newFleetTelemetry(cfg)
	if err != nil {
		t.Fatal(err)
	}
	f := newFleet(ids, c.now)
	before, err := buildFleetBatch(f, src, cfg, "n", 1, at)
	if err != nil {
		t.Fatal(err)
	}
	if code, body := post(t, f, cmd("fourth", ids[3], 1, "7", at.Add(time.Minute))); code != http.StatusOK {
		t.Fatalf("command: %d %s", code, body)
	}
	c.add(2 * time.Minute)
	b, err := buildFleetBatch(f, src, cfg, "n", 2, at)
	if err != nil {
		t.Fatal(err)
	}
	if len(b.Events) != len(ids) || b.ProducerId != "solarsim" || b.BatchId != "solarsim-n-fleet-000002" {
		t.Fatalf("batch: %d events %s %s", len(b.Events), b.ProducerId, b.BatchId)
	}
	for i, e := range b.Events {
		id := ids[i]
		if e.RoutingKey != id || e.Profile != "solar" || e.SchemaVersion != 1 || e.EventTimeUnixMs != at.UnixMilli() {
			t.Fatalf("event %d: %v", i, e)
		}
		var payload pb.SolarReading
		if err := proto.Unmarshal(e.Payload, &payload); err != nil {
			t.Fatal(err)
		}
		if payload.AssetId != id || payload.Status != pb.Status_STATUS_OK || payload.IrradianceWm2 <= 0 {
			t.Fatalf("solar payload: %v", &payload)
		}
		want := eventKW(t, before, id)
		if i == 3 {
			if want <= 7 {
				t.Fatalf("need daytime output above the requested reduction, got %.4f kW", want)
			}
			want -= 7
		}
		if payload.PowerKw != want {
			t.Fatalf("%s at tick time: %.4f kW, want %.4f kW", id, payload.PowerKw, want)
		}
	}
}

func matchesModelPower(t *testing.T, batch *pb.EventBatch, id string, reduction float64) bool {
	t.Helper()
	src, err := newFleetTelemetry(fleetConfig{ids: make([]string, len(batch.Events))})
	if err != nil {
		t.Fatal(err)
	}
	for i, event := range batch.Events {
		if event.RoutingKey == id {
			at := time.UnixMilli(event.EventTimeUnixMs)
			row, err := src.Reading(i, id, 0, at)
			if err != nil {
				t.Fatal(err)
			}
			want := math.Max(row.powerKw-reduction, 0)
			// The wire timestamp truncates the model tick to milliseconds.
			return math.Abs(eventKW(t, batch, id)-want) < 0.001
		}
	}
	t.Fatalf("no event for %s", id)
	return false
}
