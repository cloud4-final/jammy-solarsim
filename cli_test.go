package main

import (
	"bytes"
	"context"
	"flag"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	pb "github.com/cloud4-final/jammy-solarsim/pb/jammyv1"
	"google.golang.org/protobuf/proto"
)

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

func TestCLIRejectsModeFlags(t *testing.T) {
	groups := []struct {
		allowed string
		flags   string
	}{
		{"rate", "wire-mb-s raw-mb-s events-s assets"},
		{"plant", "plants"},
		{"plant fleet", "interval"},
		{"rate plant", "profile asset-prefix events-per-batch csv duration warmup grace max-in-flight dry-run dry-run-batches synth-blob-bytes batch-attempts-jsonl"},
		{"fleet", "resources-file resources-only resources-failover resources-state-file plant-ids plant-capacity-kw plant-lat plant-lon weather-seed sky listen commands state-file fallback-targets send-timeout failover-after probe-interval retry-buffer retry-max-age retry-backoff-max curtail-ramp-pct-s curtail-delay curtail-target-tracking"},
	}
	for _, mode := range []string{"rate", "plant", "fleet"} {
		for _, group := range groups {
			if strings.Contains(group.allowed, mode) {
				continue
			}
			for _, name := range strings.Fields(group.flags) {
				for _, source := range []string{"CLI", "env"} {
					t.Run(mode+"/"+name+"/"+source, func(t *testing.T) {
						args := []string{"-mode", mode}
						if source == "CLI" {
							args = append(args, "-"+name+"=invalid")
						} else {
							t.Setenv(flagEnv(name), "invalid")
						}
						assertCLIExit2(t, "flag -"+name+" is not used by -mode "+mode, args...)
					})
				}
			}
		}
	}
}

func TestResourceFleetRejectsFallbackAndCommandOptions(t *testing.T) {
	base := []string{"-mode=fleet", "-targets=http://127.0.0.1:19990", "-resources-only",
		"-producer-id=resources-a", "-resources-file=profile.json"}
	assertCLIExit2(t, "does not permit fallback", append(base, "-fallback-targets=http://127.0.0.1:19991")...)
	assertCLIExit2(t, "requires resource-only mode, fallback targets and a durable retry spool",
		append(base, "-fallback-targets=http://127.0.0.1:19991", "-resources-failover")...)
	assertCLIExit2(t, "no solar or command options", append(base, "-listen=127.0.0.1:19992")...)
}

func TestResourceFleetSendsOnlyResourceMetering(t *testing.T) {
	batches := make(chan *pb.EventBatch, 1)
	ingest := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		batch := new(pb.EventBatch)
		if err != nil || proto.Unmarshal(raw, batch) != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusAccepted)
		batches <- batch
	}))
	defer ingest.Close()

	power, soc := 12.0, 40.0
	cfg := fleetConfig{
		targets: []string{ingest.URL}, interval: time.Hour, producerID: "resources-a", resourcesOnly: true,
		deliveryConfig: deliveryConfig{sendTimeout: time.Second},
		resources: []resource{
			{ID: "ess", Type: "ess", CapacityKWh: 100, PowerKW: []*float64{&power}, SoCPct: []*float64{&soc}},
			{ID: "dc", Type: "datacenter", PowerKW: []*float64{&power}},
		},
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	finished := make(chan error, 1)
	go func() { finished <- runFleet(ctx, cfg) }()
	select {
	case batch := <-batches:
		if batch.ProducerId != cfg.producerID || len(batch.Events) != 2 ||
			batch.Events[0].Profile != "ess" || batch.Events[1].Profile != "datacenter" {
			t.Fatalf("unexpected metering batch: %v", batch)
		}
	case err := <-finished:
		t.Fatalf("fleet exited before emitting: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("fleet did not emit")
	}
	cancel()
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
}

func TestResourceFleetRetainsBatchOnFallback(t *testing.T) {
	readBatches := func(status int) (*httptest.Server, <-chan *pb.EventBatch) {
		batches := make(chan *pb.EventBatch, 10)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			raw, err := io.ReadAll(r.Body)
			batch := new(pb.EventBatch)
			if err != nil || proto.Unmarshal(raw, batch) != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			batches <- batch
			w.WriteHeader(status)
		}))
		t.Cleanup(server.Close)
		return server, batches
	}
	primary, primaryBatches := readBatches(http.StatusServiceUnavailable)
	fallback, fallbackBatches := readBatches(http.StatusAccepted)
	power, soc := 12.0, 40.0
	cfg := fleetConfig{
		targets: []string{primary.URL}, interval: time.Hour, producerID: "resources-a",
		resourcesOnly: true, resourcesFailover: true,
		deliveryConfig: deliveryConfig{
			fallbackCSV: fallback.URL, failoverAfter: 1, sendTimeout: 100 * time.Millisecond,
			confirmFailover: true, probeInterval: time.Hour, retryBuffer: 10,
			retryMaxAge: time.Hour, retryBackoffMax: time.Second,
			retrySpoolDir: filepath.Join(t.TempDir(), "spool"), retrySpoolBytes: 1 << 20,
		},
		resources: []resource{
			{ID: "ess", Type: "ess", CapacityKWh: 100, PowerKW: []*float64{&power}, SoCPct: []*float64{&soc}},
			{ID: "dc", Type: "datacenter", PowerKW: []*float64{&power}},
		},
	}
	if err := parseFleetFlags(&cfg, ""); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	finished := make(chan error, 1)
	go func() { finished <- runFleet(ctx, cfg) }()
	select {
	case batch := <-fallbackBatches:
		var original *pb.EventBatch
		select {
		case original = <-primaryBatches:
		default:
			t.Fatal("fallback attempted before the primary")
		}
		if !proto.Equal(original, batch) || len(batch.Events) != 2 ||
			batch.Events[0].Profile != "ess" || batch.Events[1].Profile != "datacenter" {
			t.Fatalf("fallback changed the resource metering batch: %v -> %v", original, batch)
		}
	case err := <-finished:
		t.Fatalf("fleet exited before fallback: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("fleet did not send to fallback")
	}
	cancel()
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
}

func assertCLIExit2(t *testing.T, want string, args ...string) {
	t.Helper()
	process := exec.Command(os.Args[0], append([]string{"-test.run=^TestFleetCLIProcess$", "--"}, args...)...)
	process.Env = append(os.Environ(), "SOLARSIM_TEST_CLI_PROCESS=1")
	out, err := process.CombinedOutput()
	if exit, ok := err.(*exec.ExitError); !ok || exit.ExitCode() != 2 || !strings.Contains(string(out), want) {
		t.Fatalf("wanted exit 2 with %q, got %v: %s", want, err, out)
	}
}

func TestCLIVolumeAndVersion(t *testing.T) {
	for _, flags := range [][]string{nil, {"-wire-mb-s=0.05", "-events-s=20"}} {
		assertCLIExit2(t, "exactly one", append([]string{"-dry-run"}, flags...)...)
	}
	process := exec.Command(os.Args[0], "-test.run=^TestFleetCLIProcess$", "--", "-version")
	process.Env = append(os.Environ(), "SOLARSIM_TEST_CLI_PROCESS=1")
	out, err := process.CombinedOutput()
	if err != nil || !strings.Contains(string(out), "version=") || !strings.Contains(string(out), "revision=") || !strings.Contains(string(out), "modified=") {
		t.Fatalf("wanted version, revision and modified fields, got %v: %s", err, out)
	}
}

func TestCLISynthBlobRange(t *testing.T) {
	assertCLIExit2(t, "requires -profile synth-large", "-mode=plant", "-synth-blob-bytes=256")
	for _, size := range []string{"0", "65537"} {
		assertCLIExit2(t, "must be in 1..65536", "-mode=plant", "-profile=synth-large", "-synth-blob-bytes="+size)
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
	ids := []string{"plant-test-01", "plant-test-02", "plant-test-03", "pv-smoke-01"}
	src, err := newFleetTelemetry(fleetConfig{ids: ids})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	process := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestFleetCLIProcess$", "--",
		"-mode", "fleet", "-plant-ids", strings.Join(ids, ","),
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
	available := func(batch *pb.EventBatch, plant int) float64 {
		t.Helper()
		if len(batch.Events) != len(ids) {
			t.Fatalf("expected %d events, got %d", len(ids), len(batch.Events))
		}
		ev := batch.Events[plant]
		if ev.RoutingKey != ids[plant] {
			t.Fatalf("event %d routing key = %q", plant, ev.RoutingKey)
		}
		seq, err := strconv.ParseUint(batch.BatchId[strings.LastIndexByte(batch.BatchId, '-')+1:], 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		// The model can vary with sub-millisecond time, which the envelope
		// does not retain. Test the power with a small numerical tolerance.
		row, err := src.Reading(plant, ids[plant], seq, time.UnixMilli(ev.EventTimeUnixMs))
		if err != nil {
			t.Fatal(err)
		}
		return row.powerKw
	}
	const tolerance = 0.01
	first := nextBatch()
	if got, want := eventKW(t, first, ids[3]), available(first, 3); math.Abs(got-want) > tolerance {
		t.Fatalf("fourth plant power = %f, want %f", got, want)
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
	sawRampMid := false
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		val := scrapeMetric(t, "http://"+address+"/metrics", "jammy_solarsim_plant_curtailment_kw", ids[3])
		if val > 0.01 && val < 6.99 {
			sawRampMid = true
			break
		}
		if val >= 6.99 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !sawRampMid {
		t.Fatalf("never observed intermediate ramp value in plant_curtailment_kw for %s", ids[3])
	}
	for {
		batch := nextBatch()
		if got, want := eventKW(t, batch, ids[0]), available(batch, 0); math.Abs(got-want) > tolerance {
			t.Fatalf("first plant power = %f, want %f", got, want)
		}
		got, baseline := eventKW(t, batch, ids[3]), available(batch, 3)
		want := max(0, baseline-7)
		if got < want-tolerance || got > baseline+tolerance {
			t.Fatalf("fourth plant power = %f, want bounds [%f, %f]", got, want, baseline)
		}
		if math.Abs(got-want) <= tolerance {
			return
		}
	}
}

func scrapeMetric(t *testing.T, url, name, assetID string) float64 {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		return 0
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	prefix := name + `{asset_id="` + assetID + `"} `
	for _, line := range strings.Split(string(body), "\n") {
		if strings.HasPrefix(line, prefix) {
			val, err := strconv.ParseFloat(strings.TrimSpace(strings.TrimPrefix(line, prefix)), 64)
			if err != nil {
				t.Fatalf("parse metric %q: %v", line, err)
			}
			return val
		}
	}
	return 0
}

func startFleetCLIProcess(t *testing.T, extraArgs ...string) (address string, cleanup func()) {
	t.Helper()
	ingest := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	}))
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		ingest.Close()
		t.Fatal(err)
	}
	address = ln.Addr().String()
	ln.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	args := append([]string{
		"-test.run=^TestFleetCLIProcess$", "--",
		"-mode", "fleet",
		"-plant-ids", "plant-test-01,plant-test-02,plant-test-03,pv-smoke-01",
		"-plant-capacity-kw", "20,20,20,100",
		"-targets", ingest.URL,
		"-listen", address,
		"-interval", "25ms",
		"-commands=true",
	}, extraArgs...)
	process := exec.CommandContext(ctx, os.Args[0], args...)
	process.Env = append(os.Environ(), "SOLARSIM_TEST_CLI_PROCESS=1")
	var output bytes.Buffer
	process.Stdout, process.Stderr = &output, &output
	if err := process.Start(); err != nil {
		cancel()
		ingest.Close()
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		_ = process.Wait()
		close(done)
	}()
	readyDeadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(readyDeadline) {
		resp, err := http.Get("http://" + address + "/livez")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return address, func() {
					cancel()
					<-done
					ingest.Close()
				}
			}
		}
		select {
		case <-done:
			cancel()
			ingest.Close()
			t.Fatalf("fleet process exited early: %s", output.String())
		default:
			time.Sleep(20 * time.Millisecond)
		}
	}
	cancel()
	<-done
	ingest.Close()
	t.Fatalf("fleet process did not become ready: %s", output.String())
	return "", nil
}

func TestFleetCLICurtailmentRampModes(t *testing.T) {
	t.Run("default_10pct_ramp", func(t *testing.T) {
		addr, cleanup := startFleetCLIProcess(t)
		defer cleanup()
		resp, err := http.Post("http://"+addr+"/v1/commands", "application/json",
			strings.NewReader(cmd("ramp-def", "pv-smoke-01", 1, "20", time.Now().Add(time.Minute))))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("command status: %d", resp.StatusCode)
		}
		sawMid, sawFull := false, false
		deadline := time.Now().Add(4 * time.Second)
		for time.Now().Before(deadline) {
			val := scrapeMetric(t, "http://"+addr+"/metrics", "jammy_solarsim_plant_curtailment_kw", "pv-smoke-01")
			if val > 0.1 && val < 19.9 {
				sawMid = true
			}
			if math.Abs(val-20) < 0.01 {
				sawFull = true
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
		if !sawMid || !sawFull {
			t.Fatalf("expected intermediate ramp and 20 kW target, got sawMid=%v sawFull=%v", sawMid, sawFull)
		}
	})

	t.Run("immediate_zero_ramp", func(t *testing.T) {
		addr, cleanup := startFleetCLIProcess(t, "-curtail-ramp-pct-s", "0")
		defer cleanup()
		resp, err := http.Post("http://"+addr+"/v1/commands", "application/json",
			strings.NewReader(cmd("ramp-zero", "pv-smoke-01", 1, "20", time.Now().Add(time.Minute))))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("command status: %d", resp.StatusCode)
		}
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			val := scrapeMetric(t, "http://"+addr+"/metrics", "jammy_solarsim_plant_curtailment_kw", "pv-smoke-01")
			if val > 0 {
				if math.Abs(val-20) > 0.01 {
					t.Fatalf("immediate mode observed intermediate value %v, want 20", val)
				}
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatalf("immediate mode never reached 20 kW")
	})

	t.Run("curtail_delay", func(t *testing.T) {
		addr, cleanup := startFleetCLIProcess(t, "-curtail-delay", "300ms")
		defer cleanup()
		sentAt := time.Now()
		resp, err := http.Post("http://"+addr+"/v1/commands", "application/json",
			strings.NewReader(cmd("ramp-delay", "pv-smoke-01", 1, "20", time.Now().Add(time.Minute))))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("command status: %d", resp.StatusCode)
		}
		for time.Since(sentAt) < 150*time.Millisecond {
			val := scrapeMetric(t, "http://"+addr+"/metrics", "jammy_solarsim_plant_curtailment_kw", "pv-smoke-01")
			if val > 0 {
				t.Fatalf("curtailment started before delay elapsed: %v at %v", val, time.Since(sentAt))
			}
			time.Sleep(20 * time.Millisecond)
		}
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			val := scrapeMetric(t, "http://"+addr+"/metrics", "jammy_solarsim_plant_curtailment_kw", "pv-smoke-01")
			if val > 0.5 {
				return
			}
			time.Sleep(25 * time.Millisecond)
		}
		t.Fatalf("curtailment did not start after delay")
	})
}
