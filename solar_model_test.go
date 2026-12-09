package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	pb "github.com/cloud4-final/jammy-solarsim/pb/jammyv1"
)

func testModelConfig(t *testing.T, args ...string) modelConfig {
	t.Helper()
	var cfg modelConfig
	fs := flag.NewFlagSet("model", flag.ContinueOnError)
	registerModelFlags(fs, &cfg)
	if err := fs.Parse(args); err != nil {
		t.Fatal(err)
	}
	return cfg
}

func testKST() *time.Location { return time.FixedZone("KST", 9*3600) }

func TestModelNight(t *testing.T) {
	cfg := fleetConfig{ids: []string{"a", "b", "c", "d"}, csvPath: "testdata/fleet_test.csv"}
	src, err := newFleetTelemetry(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for _, month := range []time.Month{time.June, time.December} {
		for hour := 0; hour <= 4; hour++ {
			at := time.Date(2026, month, 21, hour, 0, 0, 0, testKST())
			for i, id := range cfg.ids {
				row, err := src.Reading(i, id, 0, at)
				if err != nil || row.powerKw != 0 || row.irradianceWm2 != 0 || row.status != pb.Status_STATUS_OFFLINE {
					t.Fatalf("%s %s: %+v, %v", at, id, row, err)
				}
			}
		}
	}
}

func TestModelRunRejectsInvalidConfig(t *testing.T) {
	for _, tc := range []struct{ flag, value string }{
		{"plant-capacity-kw", "20,20,100"}, {"plant-capacity-kw", "0"},
		{"plant-capacity-kw", "-1"}, {"plant-capacity-kw", "NaN"},
		{"plant-capacity-kw", "+Inf"}, {"plant-capacity-kw", ""},
		{"plant-capacity-kw", "100000.00000000001"},
		{"plant-capacity-kw", "20,100000.00000000001"},
		{"plant-lat", "32.99"}, {"plant-lat", "39.01"}, {"plant-lat", "35,36,37"},
		{"plant-lon", "123.99"}, {"plant-lon", "132.01"}, {"plant-lon", "125,126,127"},
		{"sky", "partly"},
	} {
		t.Run(tc.flag+"/"+tc.value, func(t *testing.T) {
			cfg := fleetConfig{
				ids:         []string{"a", "b"},
				modelConfig: testModelConfig(t, "-"+tc.flag, tc.value),
			}
			err := runFleet(context.Background(), cfg)
			if !errors.Is(err, errModelConfig) || !strings.Contains(err.Error(), "-"+tc.flag) {
				t.Fatalf("runFleet error = %v, want model configuration error", err)
			}
		})
	}
}

func TestModelAcceptsCapacityUpperBound(t *testing.T) {
	cfg := testModelConfig(t, "-plant-capacity-kw", "20,100000")
	src, err := newSolarTelemetry(cfg, 2)
	if err != nil {
		t.Fatal(err)
	}
	if got := src.plants[1].capacityKW; got != 100000 {
		t.Fatalf("capacity = %g kW, want 100000 kW", got)
	}
}

func TestModelPlantListsAndRestart(t *testing.T) {
	ids := []string{"a", "b"}
	cfg := fleetConfig{
		ids: ids,
		modelConfig: testModelConfig(t, "-sky", "mixed", "-weather-seed", "0",
			"-plant-capacity-kw", "20, 100", "-plant-lat", "33,39", "-plant-lon", "124,132"),
	}
	src, err := newSolarTelemetry(cfg.modelConfig, len(ids))
	if err != nil {
		t.Fatal(err)
	}
	if src.seed != 0 {
		t.Fatalf("seed = %d, want explicit 0", src.seed)
	}
	for i, want := range []solarPlant{{20, 33 * math.Pi / 180, 124}, {100, 39 * math.Pi / 180, 132}} {
		got := src.plants[i]
		if got.capacityKW != want.capacityKW || got.longitude != want.longitude || math.Abs(got.latitude-want.latitude) > 1e-12 {
			t.Fatalf("plant %s = %+v, want %+v", ids[i], got, want)
		}
	}
	restarted, err := newFleetTelemetry(cfg)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, time.June, 21, 12, 3, 4, 0, testKST())
	for i, id := range ids {
		want, err := src.Reading(i, id, 100, at)
		if err != nil {
			t.Fatal(err)
		}
		got, err := restarted.Reading(i, id, 1, at.UTC())
		if err != nil || got != want {
			t.Fatalf("restarted %s: %+v, %v, want %+v", id, got, err, want)
		}
	}
	row, _ := src.Reading(0, "a", 0, at)
	otherPlant, _ := src.Reading(0, "b", 0, at)
	src.seed++
	otherSeed, _ := src.Reading(0, "a", 0, at)
	if row.irradianceWm2 == otherPlant.irradianceWm2 || row.irradianceWm2 == otherSeed.irradianceWm2 {
		t.Fatal("plant ID and seed must each affect irradiance")
	}
}

func TestModelMixedDailyWeather(t *testing.T) {
	m, err := newSolarTelemetry(modelConfig{}, 1)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Date(2026, time.January, 1, 0, 0, 0, 0, testKST())
	seen := map[[2]float64]bool{}
	for day := start; day.Year() == start.Year(); day = day.AddDate(0, 0, 1) {
		base, amp := m.weather(day)
		seen[[2]float64{base, amp}] = true
		lastBase, lastAmp := m.weather(day.Add(24*time.Hour - time.Nanosecond))
		if base != lastBase || amp != lastAmp {
			t.Fatalf("weather changed during KST day %s", day)
		}
	}
	if len(seen) != 3 || !seen[[2]float64{0.95, 0.05}] ||
		!seen[[2]float64{0.65, 0.30}] || !seen[[2]float64{0.25, 0.10}] {
		t.Fatalf("yearly weather types: %v", seen)
	}
}

func TestModelFiveSecondContinuity(t *testing.T) {
	for _, tc := range []struct {
		sky      string
		maxDelta float64
	}{{"clear", 0.01}, {"mixed", 0.15}} {
		t.Run(tc.sky, func(t *testing.T) {
			const capacity = 20
			src, err := newFleetTelemetry(fleetConfig{
				ids:         []string{"a"},
				modelConfig: testModelConfig(t, "-sky", tc.sky),
			})
			if err != nil {
				t.Fatal(err)
			}
			for _, month := range []time.Month{time.March, time.June, time.September, time.December} {
				start := time.Date(2026, month, 20, 0, 0, 0, 0, testKST())
				prev, err := src.Reading(0, "a", 0, start)
				if err != nil {
					t.Fatal(err)
				}
				for at := start.Add(5 * time.Second); !at.After(start.AddDate(0, 0, 2)); at = at.Add(5 * time.Second) {
					row, err := src.Reading(0, "a", 0, at)
					if err != nil || math.Abs(row.powerKw-prev.powerKw) > tc.maxDelta*capacity {
						t.Fatalf("%s: power moved from %.4f to %.4f, %v", at, prev.powerKw, row.powerKw, err)
					}
					prev = row
				}
			}
		})
	}
}

func TestModelSolarDay(t *testing.T) {
	src, err := newFleetTelemetry(fleetConfig{
		ids:         []string{"plant"},
		modelConfig: testModelConfig(t, "-sky", "clear", "-plant-capacity-kw", "100"),
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		month     time.Month
		day       int
		rise, set int
		low, high float64
	}{
		{time.March, 20, 6*60 + 44, 18*60 + 40, 0, 0},
		{time.June, 21, 5*60 + 24, 19*60 + 46, 70, 90},
		{time.December, 21, 7*60 + 42, 17*60 + 21, 35, 60},
	} {
		t.Run(tc.month.String(), func(t *testing.T) {
			start := time.Date(2026, tc.month, tc.day, 0, 0, 0, 0, testKST())
			rise, set := -1, -1
			for minute := 0; minute < 24*60; minute++ {
				row, err := src.Reading(0, "plant", 0, start.Add(time.Duration(minute)*time.Minute))
				if err != nil {
					t.Fatal(err)
				}
				if row.status == pb.Status_STATUS_OK && rise == -1 {
					rise = minute
				}
				if row.status == pb.Status_STATUS_OFFLINE && rise != -1 && set == -1 {
					set = minute
				}
				if minute == 12*60 && tc.high > 0 && (row.powerKw < tc.low || row.powerKw > tc.high) {
					t.Fatalf("noon power = %.2f kW, want [%.2f, %.2f]", row.powerKw, tc.low, tc.high)
				}
			}
			if math.Abs(float64(rise-tc.rise)) > 10 || math.Abs(float64(set-tc.set)) > 10 {
				t.Fatalf("sunrise and sunset minutes = %d, %d, want %d, %d (±10)", rise, set, tc.rise, tc.set)
			}
		})
	}
}

func TestModelAnnualBounds(t *testing.T) {
	start := time.Date(2026, time.January, 1, 0, 0, 0, 0, testKST())
	stop := start.AddDate(1, 0, 0)
	for _, sky := range []string{"clear", "mixed", "overcast"} {
		t.Run(sky, func(t *testing.T) {
			const capacity = 100.0
			for seed := 1; seed <= 20; seed++ {
				cfg := fleetConfig{
					ids:         []string{"plant"},
					modelConfig: testModelConfig(t, "-sky", sky, "-weather-seed", fmt.Sprint(seed), "-plant-capacity-kw", "100"),
				}
				src, err := newFleetTelemetry(cfg)
				if err != nil {
					t.Fatal(err)
				}
				for at := start; at.Before(stop); at = at.Add(time.Minute) {
					row, err := src.Reading(0, "plant", 0, at)
					if err != nil || !(0 <= row.powerKw && row.powerKw <= capacity &&
						0 <= row.irradianceWm2 && row.irradianceWm2 <= 1500 &&
						-40 <= row.temperatureC && row.temperatureC <= 90) {
						t.Fatalf("seed %d at %s: %+v, %v", seed, at, row, err)
					}
				}
			}
		})
	}
}
