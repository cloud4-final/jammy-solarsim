package main

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"time"

	pb "github.com/cloud4-final/jammy-solarsim/pb/jammyv1"
	"google.golang.org/protobuf/proto"
)

const minutesPerDay = 24 * 60

var kst = time.FixedZone("KST", 9*60*60)

// resource replays one day of storage or datacenter power by Korean time of day.
type resource struct {
	ID          string    `json:"id"`
	Type        string    `json:"type"`
	CapacityKWh float64   `json:"capacity_kwh"`
	PowerKW     []float64 `json:"power_kw"`
	SoCPct      []float64 `json:"soc_pct"`
}

func loadResources(path string, plants []string) ([]resource, error) {
	if path == "" {
		return nil, nil
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var file struct {
		SchemaVersion int        `json:"schema_version"`
		StepMinutes   int        `json:"step_minutes"`
		Resources     []resource `json:"resources"`
	}
	if err := json.Unmarshal(raw, &file); err != nil {
		return nil, err
	}
	if file.SchemaVersion != 1 || file.StepMinutes < 1 || minutesPerDay%file.StepMinutes != 0 {
		return nil, fmt.Errorf("unsupported schema_version or step_minutes")
	}
	seen := make(map[string]bool, len(plants)+len(file.Resources))
	for _, id := range plants {
		seen[id] = true
	}
	for _, r := range file.Resources {
		if r.ID == "" || seen[r.ID] {
			return nil, fmt.Errorf("empty or duplicate resource id %q", r.ID)
		}
		seen[r.ID] = true
		if err := r.validate(minutesPerDay / file.StepMinutes); err != nil {
			return nil, fmt.Errorf("resource %s: %w", r.ID, err)
		}
	}
	return file.Resources, nil
}

func (r resource) validate(points int) error {
	lowest := 0.0
	switch r.Type {
	case "ess":
		lowest = -100000
		if !(r.CapacityKWh > 0) || math.IsInf(r.CapacityKWh, 0) || !allWithin(r.SoCPct, points, 0, 100) {
			return fmt.Errorf("invalid capacity_kwh or soc_pct")
		}
	case "datacenter":
	default:
		return fmt.Errorf("unknown type %q", r.Type)
	}
	if !allWithin(r.PowerKW, points, lowest, 100000) {
		return fmt.Errorf("invalid power_kw")
	}
	return nil
}

func allWithin(values []float64, points int, lowest, highest float64) bool {
	for _, value := range values {
		if !(value >= lowest && value <= highest) {
			return false
		}
	}
	return len(values) == points
}

func (r resource) event(batchID string, position int, t time.Time) (*pb.Event, error) {
	local := t.In(kst)
	minute := local.Hour()*60 + local.Minute()
	at := minute * len(r.PowerKW) / minutesPerDay
	var reading proto.Message
	if r.Type == "ess" {
		reading = &pb.EssReading{AssetId: r.ID, PowerKw: r.PowerKW[at], SocPct: r.SoCPct[at],
			CapacityKwh: r.CapacityKWh, Status: pb.Status_STATUS_OK}
	} else {
		reading = &pb.DatacenterReading{AssetId: r.ID, PowerKw: r.PowerKW[at], Status: pb.Status_STATUS_OK}
	}
	payload, err := proto.MarshalOptions{Deterministic: true}.Marshal(reading)
	if err != nil {
		return nil, err
	}
	return &pb.Event{
		EventId: fmt.Sprintf("%s-%05d", batchID, position), RoutingKey: r.ID, Profile: r.Type,
		SchemaVersion: 1, EventTimeUnixMs: t.UTC().UnixMilli(), Payload: payload,
	}, nil
}
