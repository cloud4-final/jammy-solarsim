package main

import (
	"encoding/json"
	"errors"
	"io"
	"log"
	"math"
	"os"
	"time"

	pb "github.com/cloud4-final/jammy-solarsim/pb/jammyv1"
	"google.golang.org/protobuf/proto"
)

const resourceStateMaxBytes = 8192

type virtualSchedule struct {
	InstructionID string  `json:"instruction_id"`
	PowerKW       float64 `json:"power_kw"`
	End           int64   `json:"end"`
}

type virtualESS struct {
	SoCPct      float64          `json:"soc_pct"`
	CapacityKWh float64          `json:"capacity_kwh"`
	MinimumSoC  float64          `json:"min_soc_pct"`
	MaximumSoC  float64          `json:"max_soc_pct"`
	MaxPowerKW  float64          `json:"max_power_kw"`
	Active      *virtualSchedule `json:"active"`
}

type virtualResources struct {
	Version    int              `json:"version"`
	ObservedAt int64            `json:"observed_at"`
	ESS        *virtualESS      `json:"ess-test-01"`
	Datacenter *virtualSchedule `json:"dc-test-01"`
}

func readResourceState(path string, now time.Time) *virtualResources {
	if path == "" {
		return nil
	}
	file, err := os.Open(path)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			log.Print("virtual resource state unavailable; using replay")
		}
		return nil
	}
	defer file.Close()
	body, err := io.ReadAll(io.LimitReader(file, resourceStateMaxBytes+1))
	var state virtualResources
	if err != nil || len(body) > resourceStateMaxBytes ||
		json.Unmarshal(body, &state) != nil || state.Version != 1 {
		log.Print("invalid virtual resource state; active instructions ignored")
		return &virtualResources{}
	}
	age := now.Unix() - state.ObservedAt
	if age < -1 || age > 5 {
		log.Print("stale virtual resource state; active instructions ignored")
		if state.ESS != nil {
			state.ESS.Active = nil
		}
		state.Datacenter = nil
	}
	return &state
}

func (s *virtualResources) apply(event *pb.Event) error {
	if s == nil {
		return nil
	}
	eventTime := event.EventTimeUnixMs / 1000
	marshal := proto.MarshalOptions{Deterministic: true}
	switch event.RoutingKey {
	case "ess-test-01":
		var reading pb.EssReading
		if err := proto.Unmarshal(event.Payload, &reading); err != nil {
			return err
		}
		reading.PowerKw = 0
		if ess := s.ESS; ess != nil && ess.valid() {
			reading.CapacityKwh = ess.CapacityKWh
			reading.SocPct = ess.SoCPct
			if job := ess.Active; job != nil && job.End > eventTime &&
				math.Abs(job.PowerKW) <= ess.MaxPowerKW &&
				(job.PowerKW > 0 && ess.SoCPct > ess.MinimumSoC ||
					job.PowerKW < 0 && ess.SoCPct < ess.MaximumSoC) {
				reading.PowerKw = job.PowerKW
			}
		}
		payload, err := marshal.Marshal(&reading)
		event.Payload = payload
		return err
	case "dc-test-01":
		job := s.Datacenter
		if job == nil || job.End <= eventTime || !(job.PowerKW > 0 && job.PowerKW <= 60) ||
			job.InstructionID == "" {
			return nil
		}
		var reading pb.DatacenterReading
		if err := proto.Unmarshal(event.Payload, &reading); err != nil {
			return err
		}
		base := reading.PowerKw
		if base+job.PowerKW > 100000 {
			log.Print("virtual datacenter power exceeds meter limit; active instruction ignored")
			return nil
		}
		reading.PowerKw += job.PowerKW
		payload, err := marshal.Marshal(&reading)
		if err != nil {
			return err
		}
		log.Printf("virtual_dc_baseline event_id=%q t_ms=%d instruction_id=%q base_kw=%.17g workload_kw=%.17g",
			event.EventId, event.EventTimeUnixMs, job.InstructionID, base, job.PowerKW)
		event.Payload = payload
	}
	return nil
}

func (e *virtualESS) valid() bool {
	return e.CapacityKWh > 0 && e.CapacityKWh <= 100000 && e.MaxPowerKW > 0 && e.MaxPowerKW <= 100000 &&
		0 <= e.MinimumSoC && e.MinimumSoC <= e.SoCPct && e.SoCPct <= e.MaximumSoC && e.MaximumSoC <= 100
}
