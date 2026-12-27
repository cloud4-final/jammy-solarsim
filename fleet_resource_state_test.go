package main

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
	"time"

	pb "github.com/cloud4-final/jammy-solarsim/pb/jammyv1"
	"google.golang.org/protobuf/proto"
)

func TestVirtualResourcesReplayAndActiveMetering(t *testing.T) {
	dir := t.TempDir()
	statePath := filepath.Join(dir, "meter-state.json")
	at := time.Unix(1860000000, 0)
	base, soc := 50.0, 52.0
	cfg := fleetConfig{resourcesOnly: true, resources: []resource{
		{ID: "ess-test-01", Type: "ess", CapacityKWh: 100, PowerKW: []*float64{&base}, SoCPct: []*float64{&soc}},
		{ID: "dc-test-01", Type: "datacenter", PowerKW: []*float64{&base}},
	}}
	build := func() *pb.EventBatch {
		t.Helper()
		batch, err := buildFleetBatch(nil, nil, cfg, "test", 1, at)
		if err != nil {
			t.Fatal(err)
		}
		return batch
	}
	original := build()
	cfg.resourcesStateFile = statePath
	absent, _ := proto.MarshalOptions{Deterministic: true}.Marshal(build())
	replay, _ := proto.MarshalOptions{Deterministic: true}.Marshal(original)
	if !bytes.Equal(absent, replay) {
		t.Fatal("missing state file changed the original replay batch")
	}
	state := []byte(`{"version":1,"observed_at":1860000000,"ess-test-01":{"soc_pct":51,"capacity_kwh":100,
		"min_soc_pct":40,"max_soc_pct":60,"max_power_kw":60,"active":{"instruction_id":"ess-1","power_kw":15,"end":1860000010}},
		"dc-test-01":{"instruction_id":"dc-1","power_kw":10,"end":1860000010}}`)
	if err := os.WriteFile(statePath, state, 0600); err != nil {
		t.Fatal(err)
	}
	controlled := build()
	var ess pb.EssReading
	var dc pb.DatacenterReading
	if err := proto.Unmarshal(controlled.Events[0].Payload, &ess); err != nil {
		t.Fatal(err)
	}
	if err := proto.Unmarshal(controlled.Events[1].Payload, &dc); err != nil {
		t.Fatal(err)
	}
	if ess.PowerKw != 15 || ess.SocPct != 51 || dc.PowerKw != 60 {
		t.Fatalf("wrong virtual readings: ESS power %v, SoC %v, datacenter power %v", ess.PowerKw, ess.SocPct, dc.PowerKw)
	}
	at = at.Add(6 * time.Second)
	fallback := build()
	if err := proto.Unmarshal(fallback.Events[0].Payload, &ess); err != nil {
		t.Fatal(err)
	}
	if err := proto.Unmarshal(fallback.Events[1].Payload, &dc); err != nil {
		t.Fatal(err)
	}
	if ess.PowerKw != 0 || ess.SocPct != 51 || dc.PowerKw != 50 {
		t.Fatalf("stale state did not recover safely: ESS power %v, SoC %v, datacenter power %v", ess.PowerKw, ess.SocPct, dc.PowerKw)
	}
}
