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
		{"rate plant", "profile asset-prefix events-per-batch csv duration warmup grace max-in-flight dry-run dry-run-batches synth-blob-bytes"},
		{"fleet", "plant-ids plant-capacity-kw plant-lat plant-lon weather-seed sky listen commands state-file fallback-targets send-timeout failover-after probe-interval retry-buffer retry-max-age retry-backoff-max curtail-ramp-pct-s curtail-delay"},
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
