package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	pb "github.com/cloud4-final/jammy-solarsim/pb/jammyv1"
	"google.golang.org/protobuf/proto"
)

func resourceFile(t *testing.T, version int, edit func(storage, hall map[string]any)) string {
	t.Helper()
	power, charge, load := make([]float64, 288), make([]float64, 288), make([]float64, 288)
	for i := range power {
		power[i], charge[i], load[i] = float64(i-144), float64(i)/3, float64(i)
	}
	storage := map[string]any{"id": "ess-test-01", "type": "ess", "capacity_kwh": 500, "power_kw": power, "soc_pct": charge}
	hall := map[string]any{"id": "dc-test-01", "type": "datacenter", "power_kw": load}
	if edit != nil {
		edit(storage, hall)
	}
	raw, err := json.Marshal(map[string]any{"schema_version": version, "step_minutes": 5, "resources": []any{storage, hall}})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "resources.json")
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestFleetBatchAppendsResourcesAfterSolar(t *testing.T) {
	at := time.Date(2026, time.December, 24, 12, 4, 59, 0, testKST())
	ids := []string{"plant-test-01", "pv-smoke-01"}
	cfg := fleetConfig{ids: ids, producerID: "solarsim", modelConfig: testModelConfig(t, "-sky", "clear")}
	src, err := newFleetTelemetry(cfg)
	if err != nil {
		t.Fatal(err)
	}
	f := newFleet(ids, func() time.Time { return at })
	solar, err := buildFleetBatch(f, src, cfg, "n", 1, at)
	if err != nil {
		t.Fatal(err)
	}
	cfg.resources, err = loadResources(resourceFile(t, 1, nil), ids)
	if err != nil {
		t.Fatal(err)
	}
	mixed, err := buildFleetBatch(f, src, cfg, "n", 1, at)
	if err != nil {
		t.Fatal(err)
	}
	if len(solar.Events) != 2 || len(mixed.Events) != 4 {
		t.Fatalf("events: %d solar, %d mixed", len(solar.Events), len(mixed.Events))
	}
	for i := range solar.Events {
		if !proto.Equal(solar.Events[i], mixed.Events[i]) {
			t.Fatalf("solar event %d changed", i)
		}
	}
	var storage pb.EssReading
	var hall pb.DatacenterReading
	if err := proto.Unmarshal(mixed.Events[2].Payload, &storage); err != nil {
		t.Fatal(err)
	}
	if err := proto.Unmarshal(mixed.Events[3].Payload, &hall); err != nil {
		t.Fatal(err)
	}
	if storage.PowerKw != 0 || storage.SocPct != 48 || storage.CapacityKwh != 500 || hall.PowerKw != 144 {
		t.Fatalf("readings: %v %v", &storage, &hall)
	}
	for i, profile := range []string{"ess", "datacenter"} {
		event := mixed.Events[i+2]
		if event.Profile != profile || event.EventTimeUnixMs != at.UnixMilli() || event.EventId == mixed.Events[i].EventId {
			t.Fatalf("event: %v", event)
		}
	}

	cfg.resources, err = loadResources(resourceFile(t, 2, func(storage, _ map[string]any) {
		for _, key := range []string{"power_kw", "soc_pct"} {
			values := storage[key].([]float64)
			withGap := make([]any, len(values))
			for i, value := range values {
				withGap[i] = value
			}
			withGap[144] = nil
			storage[key] = withGap
		}
	}), ids)
	if err != nil {
		t.Fatal(err)
	}
	skipped, err := buildFleetBatch(f, src, cfg, "n", 1, at)
	if err != nil {
		t.Fatal(err)
	}
	if len(skipped.Events) != 3 || !proto.Equal(mixed.Events[3], skipped.Events[2]) {
		t.Fatalf("expected the gap to omit only the ESS event: %v", skipped.Events)
	}
}

func TestLoadResourcesRejectsInvalidFiles(t *testing.T) {
	for name, edit := range map[string]func(storage, hall map[string]any){
		"solar id":      func(storage, _ map[string]any) { storage["id"] = "plant-test-01" },
		"duplicate id":  func(storage, hall map[string]any) { hall["id"] = storage["id"] },
		"unknown type":  func(_, hall map[string]any) { hall["type"] = "wind" },
		"no capacity":   func(storage, _ map[string]any) { storage["capacity_kwh"] = 0 },
		"short day":     func(_, hall map[string]any) { hall["power_kw"] = []float64{1} },
		"negative load": func(_, hall map[string]any) { hall["power_kw"].([]float64)[0] = -1 },
		"missing soc":   func(storage, _ map[string]any) { delete(storage, "soc_pct") },
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := loadResources(resourceFile(t, 1, edit), []string{"plant-test-01"}); err == nil {
				t.Fatal("accepted")
			}
		})
	}
	if resources, err := loadResources("", nil); err != nil || resources != nil {
		t.Fatal(resources, err)
	}
}

func TestResourcesRejectUnpairedV2Readings(t *testing.T) {
	path := resourceFile(t, 2, func(storage, _ map[string]any) {
		power := storage["power_kw"].([]float64)
		withGap := make([]any, len(power))
		for i, value := range power {
			withGap[i] = value
		}
		withGap[0] = nil
		storage["power_kw"] = withGap
	})
	if _, err := loadResources(path, nil); err == nil {
		t.Fatal("accepted a power gap without a matching SoC gap")
	}
}
