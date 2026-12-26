package main

import (
	"flag"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	pb "github.com/cloud4-final/jammy-solarsim/pb/jammyv1"
	"google.golang.org/protobuf/proto"
)

var testIDs = []string{"plant-test-01", "plant-test-02", "plant-test-03"}

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func newClock() *clock { return &clock{t: time.Date(2026, 12, 6, 15, 0, 0, 0, time.UTC)} }

func (c *clock) now() time.Time      { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *clock) add(d time.Duration) { c.mu.Lock(); c.t = c.t.Add(d); c.mu.Unlock() }

func post(t *testing.T, f *fleet, body string) (int, string) {
	t.Helper()
	rec := httptest.NewRecorder()
	f.handleCommand(rec, httptest.NewRequest(http.MethodPost, "/v1/commands", strings.NewReader(body)))
	return rec.Code, strings.TrimSpace(rec.Body.String())
}

func cmd(id, asset string, epoch int, kw string, until time.Time) string {
	return cmdInst(id, "i1", asset, epoch, kw, until)
}

func cmdInst(id, inst, asset string, epoch int, kw string, until time.Time) string {
	return `{"command_id":"` + id + `","instruction_id":"` + inst + `","asset_id":"` + asset + `","reduction_kw":"` + kw +
		`","generation":1,"epoch":` + strconv.Itoa(epoch) + `,"valid_until":"` + until.UTC().Format(time.RFC3339) + `"}`
}

func cmdGen(id, inst, asset string, gen, epoch int, kw string, until time.Time) string {
	return `{"command_id":"` + id + `","instruction_id":"` + inst + `","asset_id":"` + asset + `","reduction_kw":"` + kw +
		`","generation":` + strconv.Itoa(gen) + `,"epoch":` + strconv.Itoa(epoch) + `,"valid_until":"` + until.UTC().Format(time.RFC3339) + `"}`
}

const fleetTestCSV = "testdata/fleet_test.csv"

func testReadings(t *testing.T) telemetry {
	t.Helper()
	rows, err := loadReadings(fleetTestCSV)
	if err != nil {
		t.Fatal(err)
	}
	return csvTelemetry(rows)
}

func eventKW(t *testing.T, b *pb.EventBatch, id string) float64 {
	t.Helper()
	for _, e := range b.Events {
		if e.RoutingKey == id {
			var sr pb.SolarReading
			if err := proto.Unmarshal(e.Payload, &sr); err != nil {
				t.Fatal(err)
			}
			return sr.PowerKw
		}
	}
	t.Fatalf("no event for %s", id)
	return 0
}

func TestCommandAckedThenStaleEpoch(t *testing.T) {
	c := newClock()
	f := newFleet(testIDs, c.now)
	until := c.now().Add(10 * time.Minute)
	if code, body := post(t, f, cmd("c1", "plant-test-01", 5, "8.000", until)); code != 200 || body != `{"status":"acked"}` {
		t.Fatalf("first: %d %s", code, body)
	}
	if code, body := post(t, f, cmd("c2", "plant-test-01", 4, "1.000", until)); code != 409 || body != `{"status":"stale_epoch"}` {
		t.Fatalf("lower epoch: %d %s", code, body)
	}
	if code, _ := post(t, f, cmd("c3", "plant-test-01", 5, "1.000", until)); code != 200 {
		t.Fatalf("same epoch must ack, got %d", code)
	}
	if code, _ := post(t, f, cmd("c4", "plant-test-02", 1, "1.000", until)); code != 200 {
		t.Fatalf("epoch is per asset, got %d", code)
	}
}

func TestRepeatedCommandIDReturnsFirstResult(t *testing.T) {
	c := newClock()
	f := newFleet(testIDs, c.now)
	until := c.now().Add(time.Minute)
	post(t, f, cmd("c1", "plant-test-01", 5, "2.000", until))
	post(t, f, cmd("c2", "plant-test-01", 9, "2.000", until))
	if code, body := post(t, f, cmd("c1", "plant-test-01", 5, "2.000", until)); code != 200 || body != `{"status":"acked"}` {
		t.Fatalf("replay of acked c1 after epoch 9: %d %s", code, body)
	}
}

func TestInvalidBodyReturns400(t *testing.T) {
	c := newClock()
	f := newFleet(testIDs, c.now)
	ok := func(kw string) string {
		return `{"command_id":"c","instruction_id":"i","asset_id":"a","reduction_kw":"` + kw + `","generation":1,"epoch":1,"valid_until":"2026-12-06T15:10:00Z"}`
	}
	for name, body := range map[string]string{
		"empty":         ``,
		"missing_epoch": `{"command_id":"c","instruction_id":"i","asset_id":"a","reduction_kw":"1.000","generation":1,"valid_until":"2026-12-06T15:10:00Z"}`,
		"bad_kw":        ok("x"),
		"neg_kw":        ok("-1"),
		"nan_kw":        ok("NaN"),
		"inf_kw":        ok("Inf"),
		"neg_inf_kw":    ok("-Inf"),
		"no_until":      `{"command_id":"c","instruction_id":"i","asset_id":"a","reduction_kw":"1.000","generation":1,"epoch":1}`,
		"trailing":      ok("1.000") + ` {}`,
	} {
		if code, got := post(t, f, body); code != 400 || got != `{"status":"invalid_body"}` {
			t.Errorf("%s: %d %s", name, code, got)
		}
	}
}

func TestCurtailmentReducesTelemetryUntilValidUntil(t *testing.T) {
	c := newClock()
	f := newFleet(testIDs, c.now)
	post(t, f, cmd("c1", "plant-test-01", 1, "12.000", c.now().Add(10*time.Minute)))
	post(t, f, cmd("c2", "plant-test-02", 1, "8.000", c.now().Add(10*time.Minute)))
	rd := testReadings(t)
	b, _ := buildFleetBatch(f, rd, fleetConfig{ids: testIDs, producerID: "solarsim"}, "n", 1, c.now())
	for id, kw := range map[string]float64{"plant-test-01": 0, "plant-test-02": 4, "plant-test-03": 12} {
		if got := eventKW(t, b, id); got != kw {
			t.Errorf("%s during curtailment: %v, want %v", id, got, kw)
		}
	}
	c.add(10*time.Minute + time.Second)
	b, _ = buildFleetBatch(f, rd, fleetConfig{ids: testIDs, producerID: "solarsim"}, "n", 2, c.now())
	for _, id := range testIDs {
		if got := eventKW(t, b, id); got != 12.0 {
			t.Errorf("%s after valid_until: %v, want 12", id, got)
		}
	}
}

func TestTwoCommandsSumAndClampAtZero(t *testing.T) {
	c := newClock()
	f := newFleet(testIDs, c.now)
	until := c.now().Add(time.Hour)
	post(t, f, cmdInst("c1", "i1", "plant-test-01", 1, "3.000", until))
	post(t, f, cmdInst("c2", "i2", "plant-test-01", 2, "4.000", until))
	if got := f.outputKW("plant-test-01", 12, c.now()); got != 5 {
		t.Fatalf("12 - 3 - 4 = %v, want 5", got)
	}
	post(t, f, cmdInst("c3", "i3", "plant-test-01", 3, "50.000", until))
	if got := f.outputKW("plant-test-01", 12, c.now()); got != 0 {
		t.Fatalf("reduction above base must clamp to 0, got %v", got)
	}
	if got := f.outputKW("plant-test-02", 12, c.now()); got != 12 {
		t.Fatalf("other plant unaffected, got %v", got)
	}
}

func TestStaleEpochDoesNotReduceOutput(t *testing.T) {
	c := newClock()
	f := newFleet(testIDs, c.now)
	until := c.now().Add(time.Hour)
	post(t, f, cmd("c1", "plant-test-03", 3, "1.000", until))
	post(t, f, cmd("c2", "plant-test-03", 2, "11.000", until))
	b, _ := buildFleetBatch(f, testReadings(t), fleetConfig{ids: testIDs, producerID: "solarsim"}, "n", 1, c.now())
	if got := eventKW(t, b, "plant-test-03"); got != 11.0 {
		t.Fatalf("stale command applied: %v, want 11", got)
	}
}

func TestMetricsCountResults(t *testing.T) {
	c := newClock()
	f := newFleet(testIDs, c.now)
	until := c.now().Add(time.Minute)
	post(t, f, cmd("c1", "plant-test-01", 2, "1.000", until))
	post(t, f, cmd("c2", "plant-test-01", 1, "1.000", until))
	rec := httptest.NewRecorder()
	f.handleMetrics(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	out := rec.Body.String()
	for _, line := range []string{
		`jammy_plantsim_commands_total{result="acked"} 1`,
		`jammy_plantsim_commands_total{result="stale_epoch"} 1`,
		`jammy_plantsim_commands_total{result="error"} 0`,
	} {
		if !strings.Contains(out, line) {
			t.Errorf("metrics missing %q in:\n%s", line, out)
		}
	}
}

func TestMuxRoutes(t *testing.T) {
	c := newClock()
	f := newFleet(testIDs, c.now)
	do := func(commands bool, method, path, body string) int {
		rec := httptest.NewRecorder()
		newFleetMux(f, commands).ServeHTTP(rec, httptest.NewRequest(method, path, strings.NewReader(body)))
		return rec.Code
	}
	valid := cmd("c1", "plant-test-01", 1, "1.000", c.now().Add(time.Minute))
	if got := do(true, http.MethodPost, "/v1/commands", valid); got != 200 {
		t.Errorf("POST commands: %d, want 200", got)
	}
	if got := do(true, http.MethodGet, "/v1/commands", ""); got != 405 {
		t.Errorf("GET commands: %d, want 405", got)
	}
	big := `{"command_id":"` + strings.Repeat("x", 70<<10) + `"}`
	if got := do(true, http.MethodPost, "/v1/commands", big); got != 400 {
		t.Errorf("body over 64 KiB: %d, want 400", got)
	}
	if got := do(false, http.MethodPost, "/v1/commands", valid); got != 404 {
		t.Errorf("commands=false: %d, want 404", got)
	}
	if got := do(false, http.MethodGet, "/metrics", ""); got != 200 {
		t.Errorf("metrics with commands=false: %d, want 200", got)
	}
}

func TestParseIDs(t *testing.T) {
	if got, err := parseIDs(" a, b ,c"); err != nil || strings.Join(got, "|") != "a|b|c" {
		t.Fatalf("%v %v", got, err)
	}
	for _, bad := range []string{"", "a,,b", "a,a"} {
		if _, err := parseIDs(bad); err == nil {
			t.Errorf("parseIDs(%q) must fail", bad)
		}
	}
}

func TestUnknownAssetReturns404WithoutState(t *testing.T) {
	c := newClock()
	statePath := filepath.Join(t.TempDir(), "state.json")
	f := newFleet(testIDs, c.now)
	f.loadState(statePath)
	until := c.now().Add(time.Minute)

	if code, body := post(t, f, cmd("u1", "unknown-plant", 5, "3.000", until)); code != http.StatusNotFound || body != `{"status":"unknown_asset"}` {
		t.Fatalf("unknown asset: got %d %s, want 404 unknown_asset", code, body)
	}
	if _, err := os.Stat(statePath); !os.IsNotExist(err) {
		t.Fatalf("state file must not be written for unknown asset, stat err=%v", err)
	}
	rec := httptest.NewRecorder()
	f.handleState(rec, httptest.NewRequest(http.MethodGet, "/v1/state", nil))
	if strings.Contains(rec.Body.String(), "unknown-plant") {
		t.Fatalf("/v1/state leaked unknown asset: %s", rec.Body.String())
	}
	mrec := httptest.NewRecorder()
	f.handleMetrics(mrec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(mrec.Body.String(), `jammy_plantsim_commands_total{result="unknown_asset"} 1`) {
		t.Fatalf("metrics missing unknown_asset count:\n%s", mrec.Body.String())
	}
}

func TestCurtailmentRampAndRelease(t *testing.T) {
	c := newClock()
	f := newFleet(testIDs, c.now)
	f.configure(commandConfig{}, nil)
	until := c.now().Add(20 * time.Second)

	if code, _ := post(t, f, cmdInst("c1", "i1", "plant-test-01", 1, "10.000", until)); code != 200 {
		t.Fatalf("post failed: %d", code)
	}
	if got := f.outputKW("plant-test-01", 20, c.now()); got != 20 {
		t.Fatalf("at t+0s: got %v, want 20", got)
	}
	c.add(500 * time.Millisecond)
	if got := f.outputKW("plant-test-01", 20, c.now()); math.Abs(got-19) > 1e-9 {
		t.Fatalf("at t+0.5s: got %v, want 19 (1 kW curtailment)", got)
	}
	c.add(4500 * time.Millisecond)
	if got := f.outputKW("plant-test-01", 20, c.now()); math.Abs(got-10) > 1e-9 {
		t.Fatalf("at t+5s: got %v, want 10 (10 kW curtailment)", got)
	}
	// Output is clamped to [0, availableKW] even when curtailment > availableKW.
	if got := f.outputKW("plant-test-01", 4, c.now()); got != 0 {
		t.Fatalf("clamp to 0: got %v, want 0", got)
	}
	// Release after valid_until at the same 2 kW/s rate.
	c.add(15*time.Second + 500*time.Millisecond) // valid_until + 0.5s
	if got := f.outputKW("plant-test-01", 20, c.now()); math.Abs(got-11) > 1e-9 {
		t.Fatalf("at valid_until+0.5s: got %v, want 11 (9 kW curtailment)", got)
	}
	c.add(4500 * time.Millisecond) // valid_until + 5s
	if got := f.outputKW("plant-test-01", 20, c.now()); math.Abs(got-20) > 1e-9 {
		t.Fatalf("at valid_until+5s: got %v, want 20 (0 kW curtailment)", got)
	}
	srec := httptest.NewRecorder()
	f.handleState(srec, httptest.NewRequest(http.MethodGet, "/v1/state", nil))
	if strings.Contains(srec.Body.String(), `"i1"`) {
		t.Fatalf("released entry still in /v1/state: %s", srec.Body.String())
	}
}

func TestCurtailmentDelayAndImmediateFlag(t *testing.T) {
	c := newClock()
	f := newFleet(testIDs, c.now)
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	var cfg commandConfig
	registerCommandFlags(fs, &cfg)
	if err := fs.Parse([]string{"-curtail-ramp-pct-s", "10", "-curtail-delay", "2s"}); err != nil {
		t.Fatal(err)
	}
	f.configure(cfg, nil)
	until := c.now().Add(30 * time.Second)
	post(t, f, cmdInst("c1", "i1", "plant-test-01", 1, "6.000", until))

	c.add(1500 * time.Millisecond)
	if got := f.outputKW("plant-test-01", 20, c.now()); got != 20 {
		t.Fatalf("during delay: got %v, want 20", got)
	}
	c.add(1500 * time.Millisecond) // 1s after delay -> 2 kW curtailment
	if got := f.outputKW("plant-test-01", 20, c.now()); math.Abs(got-18) > 1e-9 {
		t.Fatalf("1s after delay: got %v, want 18", got)
	}

	// Explicit -curtail-ramp-pct-s 0 means immediate.
	fs2 := flag.NewFlagSet("test2", flag.ContinueOnError)
	var cfg2 commandConfig
	registerCommandFlags(fs2, &cfg2)
	if err := fs2.Parse([]string{"-curtail-ramp-pct-s", "0"}); err != nil {
		t.Fatal(err)
	}
	f.configure(cfg2, nil)
	post(t, f, cmdInst("c2", "i2", "plant-test-02", 1, "6.000", until))
	if got := f.outputKW("plant-test-02", 20, c.now()); got != 14 {
		t.Fatalf("immediate mode: got %v, want 14", got)
	}
}

func TestSameInstructionReplacesAndDifferentSums(t *testing.T) {
	c := newClock()
	f := newFleet(testIDs, c.now)
	f.configure(commandConfig{}, nil) // 10 %/s = 2 kW/s
	until := c.now().Add(time.Minute)

	post(t, f, cmdInst("c1", "i1", "plant-test-01", 1, "5.000", until))
	c.add(5 * time.Second) // i1 at 5 kW
	if got := f.outputKW("plant-test-01", 20, c.now()); math.Abs(got-15) > 1e-9 {
		t.Fatalf("after 5s: got %v, want 15", got)
	}
	// Replace i1 with 8 kW (total becomes 8 kW, not 13 kW).
	post(t, f, cmdInst("c2", "i1", "plant-test-01", 2, "8.000", until))
	if got := f.outputKW("plant-test-01", 20, c.now()); math.Abs(got-15) > 1e-9 {
		t.Fatalf("immediately after replace: got %v, want 15 (from_kw=5)", got)
	}
	c.add(2 * time.Second) // 5 + 2*2 = 9 -> clamped to 8 kW
	if got := f.outputKW("plant-test-01", 20, c.now()); math.Abs(got-12) > 1e-9 {
		t.Fatalf("after replacement ramp: got %v, want 12 (8 kW curtailment)", got)
	}
	// Different instruction i2 adds 5 kW -> 8 + 5 = 13 kW.
	post(t, f, cmdInst("c3", "i2", "plant-test-01", 3, "5.000", until))
	c.add(5 * time.Second)
	if got := f.outputKW("plant-test-01", 20, c.now()); math.Abs(got-7) > 1e-9 {
		t.Fatalf("sum of two instructions: got %v, want 7 (13 kW curtailment)", got)
	}
}

func TestTargetTrackingCompensatesForFallingAvailableOutput(t *testing.T) {
	clock := newClock()
	plant := "plant-test-01"
	fleet := newFleet(testIDs, clock.now)
	config := commandConfig{targetTracking: true, rampPctS: rampPctValue{set: true}}
	fleet.configure(config, nil)
	state := filepath.Join(t.TempDir(), "commands.json")
	fleet.loadState(state)
	fleet.outputKW(plant, 3.340, clock.now())
	command := cmdInst("target-command", "target-instruction", plant, 1, "1.000", clock.now().Add(time.Minute))
	if code, body := post(t, fleet, command); code != http.StatusOK {
		t.Fatalf("command was not accepted: %d %s", code, body)
	}
	clock.add(5 * time.Second)
	for _, frame := range []struct{ available, output, reduction float64 }{
		{3.002, 2.340, 0.662}, // Match the target as sunlight falls.
		{2.200, 2.200, 0},     // Output is already below target without control.
		{3.750, 2.750, 1},     // Rising sunlight cannot authorize another increment.
	} {
		actual := fleet.outputKW(plant, frame.available, clock.now())
		if math.Abs(actual-frame.output) > 1e-9 || math.Abs(fleet.lastMetrics[plant].curtailKW-frame.reduction) > 1e-9 {
			t.Fatalf("available=%v: got output %v, reduction %v", frame.available, actual, fleet.lastMetrics[plant].curtailKW)
		}
	}
	reopened := newFleet(testIDs, clock.now)
	reopened.configure(config, nil)
	reopened.loadState(state)
	if got := reopened.outputKW(plant, 3.002, clock.now()); math.Abs(got-2.340) > 1e-9 {
		t.Fatalf("restart changed the authorized output target: %v", got)
	}
	clock.add(time.Minute)
	if got := reopened.outputKW(plant, 3.002, clock.now()); got != 3.002 {
		t.Fatalf("expired immediate control was retained: %v", got)
	}
}

func TestTargetTrackingWaitsForFreshReferenceAndRefusesOverlap(t *testing.T) {
	clock := newClock()
	plant := "plant-test-01"
	fleet := newFleet(testIDs, clock.now)
	fleet.configure(commandConfig{targetTracking: true, rampPctS: rampPctValue{set: true}}, nil)
	until := clock.now().Add(2 * time.Minute)
	first := cmdInst("c1", "i1", plant, 1, "1.000", until)
	fleet.outputKW(plant, 3.34, clock.now())
	clock.add(curtailReferenceMaxAge + time.Second)
	if code, body := post(t, fleet, first); code != http.StatusServiceUnavailable || !strings.Contains(body, "reference_unavailable") {
		t.Fatalf("stale input was not held: %d %s", code, body)
	}
	fleet.outputKW(plant, 3.34, clock.now())
	if code, body := post(t, fleet, first); code != http.StatusOK {
		t.Fatalf("retry after fresh input failed: %d %s", code, body)
	}
	second := cmdInst("c2", "i2", plant, 1, "1.000", until)
	if code, body := post(t, fleet, second); code != http.StatusServiceUnavailable || !strings.Contains(body, "active_instruction") {
		t.Fatalf("overlapping instruction was not held: %d %s", code, body)
	}
	if code, _ := post(t, fleet, first); code != http.StatusOK {
		t.Fatal("replaying the approved command must return its existing ACK")
	}
	updated := cmdInst("c3", "i1", plant, 1, "0.500", until)
	if code, body := post(t, fleet, updated); code != http.StatusOK {
		t.Fatalf("same instruction revision failed: %d %s", code, body)
	}
	if got := fleet.outputKW(plant, 3.34, clock.now()); math.Abs(got-2.84) > 1e-9 {
		t.Fatalf("latest instruction did not cap the reduction: %v", got)
	}
}

func TestGenerationOrderIgnored(t *testing.T) {
	c := newClock()
	f := newFleet(testIDs, c.now)
	until := c.now().Add(time.Minute)
	for i, gen := range []int{1, 2, 1} {
		code, body := post(t, f, cmdGen("g"+strconv.Itoa(i), "i1", "plant-test-01", gen, i+1, "2.000", until))
		if code != 200 || body != `{"status":"acked"}` {
			t.Fatalf("gen %d: got %d %s, want 200 acked", gen, code, body)
		}
	}
}

func TestMetricsPlantGaugesAndBuildInfo(t *testing.T) {
	c := newClock()
	f := newFleet(testIDs, c.now)
	until := c.now().Add(time.Minute)
	post(t, f, cmd("c1", "plant-test-01", 1, "3.000", until))
	post(t, f, cmd("c2", "unknown", 1, "1.000", until))
	post(t, f, `{bad`)
	f.outputKW("plant-test-01", 12, c.now())

	rec := httptest.NewRecorder()
	f.handleMetrics(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	out := rec.Body.String()
	for _, want := range []string{
		`jammy_plantsim_commands_total{result="acked"} 1`,
		`jammy_plantsim_commands_total{result="unknown_asset"} 1`,
		`jammy_plantsim_commands_total{result="invalid"} 1`,
		`jammy_solarsim_plant_available_kw{asset_id="plant-test-01"} 12`,
		`jammy_solarsim_plant_output_kw{asset_id="plant-test-01"} 9`,
		`jammy_solarsim_plant_curtailment_kw{asset_id="plant-test-01"} 3`,
		`jammy_solarsim_build_info{version="`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("metrics missing %q in:\n%s", want, out)
		}
	}
}

func TestCurtailmentPerPlantCapacityRampAndRelease(t *testing.T) {
	c := newClock()
	f := newFleet(testIDs, c.now)
	f.configure(commandConfig{}, []solarPlant{
		{capacityKW: 20},
		{capacityKW: 20},
		{capacityKW: 100},
	})
	until := c.now().Add(20 * time.Second)
	if code, _ := post(t, f, cmdInst("c1", "i1", testIDs[0], 1, "10.000", until)); code != 200 {
		t.Fatalf("post 20kW plant failed: %d", code)
	}
	if code, _ := post(t, f, cmdInst("c2", "i1", testIDs[2], 1, "50.000", until)); code != 200 {
		t.Fatalf("post 100kW plant failed: %d", code)
	}

	c.add(1 * time.Second) // 20kW: 2 kW/s -> 2 kW; 100kW: 10 kW/s -> 10 kW
	if got := f.outputKW(testIDs[0], 20, c.now()); math.Abs(got-18) > 1e-9 {
		t.Fatalf("20kW plant at +1s: got %v, want 18", got)
	}
	if got := f.outputKW(testIDs[2], 100, c.now()); math.Abs(got-90) > 1e-9 {
		t.Fatalf("100kW plant at +1s: got %v, want 90", got)
	}

	c.add(2 * time.Second) // +3s: 6 kW / 30 kW
	if got := f.outputKW(testIDs[0], 20, c.now()); math.Abs(got-14) > 1e-9 {
		t.Fatalf("20kW plant at +3s: got %v, want 14", got)
	}
	if got := f.outputKW(testIDs[2], 100, c.now()); math.Abs(got-70) > 1e-9 {
		t.Fatalf("100kW plant at +3s: got %v, want 70", got)
	}

	c.add(18 * time.Second) // valid_until + 1s: 8 kW / 40 kW
	if got := f.outputKW(testIDs[0], 20, c.now()); math.Abs(got-12) > 1e-9 {
		t.Fatalf("20kW plant at valid_until+1s: got %v, want 12", got)
	}
	if got := f.outputKW(testIDs[2], 100, c.now()); math.Abs(got-60) > 1e-9 {
		t.Fatalf("100kW plant at valid_until+1s: got %v, want 60", got)
	}

	c.add(4 * time.Second) // valid_until + 5s: fully released
	if got := f.outputKW(testIDs[0], 20, c.now()); math.Abs(got-20) > 1e-9 {
		t.Fatalf("20kW plant at valid_until+5s: got %v, want 20", got)
	}
	if got := f.outputKW(testIDs[2], 100, c.now()); math.Abs(got-100) > 1e-9 {
		t.Fatalf("100kW plant at valid_until+5s: got %v, want 100", got)
	}
}

func TestCurtailmentEntryDeletedAfterRelease(t *testing.T) {
	c := newClock()
	f := newFleet(testIDs, c.now)
	f.configure(commandConfig{}, nil)
	until := c.now().Add(10 * time.Second)
	if code, _ := post(t, f, cmdInst("c1", "i1", testIDs[0], 1, "10.000", until)); code != 200 {
		t.Fatalf("post failed: %d", code)
	}
	c.add(15 * time.Second) // valid_until + 5s: released to 0
	if got := f.outputKW(testIDs[0], 20, c.now()); math.Abs(got-20) > 1e-9 {
		t.Fatalf("after release: got %v, want 20", got)
	}
	f.mu.Lock()
	_, exists := f.curtail[testIDs[0]]
	f.mu.Unlock()
	if exists {
		t.Fatalf("released curtailment entry still present in memory")
	}
}
