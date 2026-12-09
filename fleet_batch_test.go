package main

import (
	"testing"
	"time"
)

func TestTelemetryUsesCurrentTimeAndPlantIDs(t *testing.T) {
	c := newClock()
	c.add(7 * time.Second)
	f := newFleet(testIDs, c.now)
	b, err := buildFleetBatch(f, testReadings(t), fleetConfig{ids: testIDs, producerID: "solarsim"}, "n", 1, c.now())
	if err != nil {
		t.Fatal(err)
	}
	if len(b.Events) != 3 || b.ProducerId != "solarsim" || b.BatchId != "solarsim-n-fleet-000001" {
		t.Fatalf("batch: %d events %s %s", len(b.Events), b.ProducerId, b.BatchId)
	}
	for i, e := range b.Events {
		if e.RoutingKey != testIDs[i] || e.Profile != "solar" || e.EventTimeUnixMs != c.now().UnixMilli() {
			t.Fatalf("event %d: %s %s %d", i, e.RoutingKey, e.Profile, e.EventTimeUnixMs)
		}
		if got := eventKW(t, b, testIDs[i]); got != 12.0 {
			t.Fatalf("%s base power %v, want 12", testIDs[i], got)
		}
	}
	c.add(time.Minute)
	b2, _ := buildFleetBatch(f, testReadings(t), fleetConfig{ids: testIDs, producerID: "solarsim"}, "n", 2, c.now())
	if b2.Events[0].EventTimeUnixMs != c.now().UnixMilli() {
		t.Fatal("event time must follow the clock, not the CSV")
	}
}
