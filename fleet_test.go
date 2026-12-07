package main

import (
	"bytes"
	"context"
	"flag"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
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
	return `{"command_id":"` + id + `","instruction_id":"i1","asset_id":"` + asset + `","reduction_kw":"` + kw +
		`","generation":1,"epoch":` + strconv.Itoa(epoch) + `,"valid_until":"` + until.UTC().Format(time.RFC3339) + `"}`
}

func testReadings(t *testing.T) []reading {
	t.Helper()
	r, err := loadReadings("testdata/fleet_test.csv")
	if err != nil {
		t.Fatal(err)
	}
	return r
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

func TestTelemetryUsesCurrentTimeAndPlantIDs(t *testing.T) {
	c := newClock()
	c.add(7 * time.Second)
	f := newFleet(testIDs, c.now)
	b, err := buildFleetBatch(f, testReadings(t), testIDs, "n", 1)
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
	b2, _ := buildFleetBatch(f, testReadings(t), testIDs, "n", 2)
	if b2.Events[0].EventTimeUnixMs != c.now().UnixMilli() {
		t.Fatal("event time must follow the clock, not the CSV")
	}
}

func TestCurtailmentReducesTelemetryUntilValidUntil(t *testing.T) {
	c := newClock()
	f := newFleet(testIDs, c.now)
	post(t, f, cmd("c1", "plant-test-01", 1, "12.000", c.now().Add(10*time.Minute)))
	post(t, f, cmd("c2", "plant-test-02", 1, "8.000", c.now().Add(10*time.Minute)))
	rd := testReadings(t)
	b, _ := buildFleetBatch(f, rd, testIDs, "n", 1)
	for id, kw := range map[string]float64{"plant-test-01": 0, "plant-test-02": 4, "plant-test-03": 12} {
		if got := eventKW(t, b, id); got != kw {
			t.Errorf("%s during curtailment: %v, want %v", id, got, kw)
		}
	}
	c.add(10*time.Minute + time.Second)
	b, _ = buildFleetBatch(f, rd, testIDs, "n", 2)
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
	post(t, f, cmd("c1", "plant-test-01", 1, "3.000", until))
	post(t, f, cmd("c2", "plant-test-01", 2, "4.000", until))
	if got := f.powerKW("plant-test-01", 12); got != 5 {
		t.Fatalf("12 - 3 - 4 = %v, want 5", got)
	}
	post(t, f, cmd("c3", "plant-test-01", 3, "50.000", until))
	if got := f.powerKW("plant-test-01", 12); got != 0 {
		t.Fatalf("reduction above base must clamp to 0, got %v", got)
	}
	if got := f.powerKW("plant-test-02", 12); got != 12 {
		t.Fatalf("other plant unaffected, got %v", got)
	}
}

func TestStaleEpochDoesNotReduceOutput(t *testing.T) {
	c := newClock()
	f := newFleet(testIDs, c.now)
	until := c.now().Add(time.Hour)
	post(t, f, cmd("c1", "plant-test-03", 3, "1.000", until))
	post(t, f, cmd("c2", "plant-test-03", 2, "11.000", until))
	b, _ := buildFleetBatch(f, testReadings(t), testIDs, "n", 1)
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

func TestFleetCLIProcess(t *testing.T) {
	if os.Getenv("SOLARSIM_TEST_CLI_PROCESS") == "1" {
		for i, arg := range os.Args {
			if arg == "--" {
				os.Args = append(os.Args[:1], os.Args[i+1:]...)
				break
			}
		}
		flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
		main()
	}
}

func TestLegacyCLIIgnoresFleetEnvironment(t *testing.T) {
	for _, mode := range []string{"rate", "plant"} {
		t.Run(mode, func(t *testing.T) {
			t.Setenv("SOLARSIM_TEST_CLI_PROCESS", "1")
			t.Setenv("SOLARSIM_MODE", "fleet")
			t.Setenv("SOLARSIM_SEND_TIMEOUT", "invalid")
			process := exec.Command(os.Args[0], "-test.run=^TestFleetCLIProcess$", "--",
				"-mode", mode, "-dry-run", "-dry-run-batches", "1",
				"-csv", "testdata/fleet_test.csv")
			if output, err := process.CombinedOutput(); err != nil {
				t.Fatalf("%s dry-run failed: %v\n%s", mode, err, output)
			}
		})
	}
}

func TestFleetCLIEmitsAndCurtailsFourthPlant(t *testing.T) {
	batches := make(chan *pb.EventBatch, 16)
	ingest := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		batch := new(pb.EventBatch)
		if err != nil || proto.Unmarshal(raw, batch) != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusAccepted)
		select {
		case batches <- batch:
		default:
		}
	}))
	defer ingest.Close()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := ln.Addr().String()
	ln.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	process := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestFleetCLIProcess$", "--",
		"-mode", "fleet", "-csv", "testdata/fleet_test.csv",
		"-plant-ids", "plant-test-01,plant-test-02,plant-test-03,pv-smoke-01",
		"-targets", ingest.URL, "-listen", address, "-interval", "30ms", "-commands=true")
	process.Env = append(os.Environ(), "SOLARSIM_TEST_CLI_PROCESS=1")
	var output bytes.Buffer
	process.Stdout, process.Stderr = &output, &output
	if err := process.Start(); err != nil {
		t.Fatal(err)
	}
	// Publish completion after Wait so subprocess output is safe to read.
	done := make(chan struct{})
	go func() {
		_ = process.Wait()
		close(done)
	}()
	defer func() { cancel(); <-done }()
	nextBatch := func() *pb.EventBatch {
		t.Helper()
		select {
		case batch := <-batches:
			return batch
		case <-done:
			t.Fatalf("fleet process exited: %s", output.String())
		case <-ctx.Done():
			t.Fatal("timed out waiting for fleet telemetry")
		}
		return nil
	}
	first := nextBatch()
	if len(first.Events) != 4 || eventKW(t, first, "pv-smoke-01") != 60 {
		t.Fatalf("unexpected fourth plant in %v", first)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+address+"/v1/commands",
		strings.NewReader(cmd("fourth", "pv-smoke-01", 1, "7", time.Now().Add(time.Minute))))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("command status: %d", resp.StatusCode)
	}
	for {
		batch := nextBatch()
		if got := eventKW(t, batch, "pv-smoke-01"); got == 53 {
			if len(batch.Events) != 4 || eventKW(t, batch, testIDs[0]) != 12 {
				t.Fatalf("unexpected batch after curtailment: %v", batch)
			}
			break
		} else if got != 60 {
			t.Fatalf("unexpected fourth plant power: %v", got)
		}
	}
}
