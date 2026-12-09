package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	pb "github.com/cloud4-final/jammy-solarsim/pb/jammyv1"
	"github.com/klauspost/compress/zstd"
	"google.golang.org/protobuf/proto"
)

func bulkCLI(ctx context.Context, args ...string) *exec.Cmd {
	process := exec.CommandContext(ctx, os.Args[0], append([]string{"-test.run=^TestFleetCLIProcess$", "--"}, args...)...)
	process.Env = append(os.Environ(), "SOLARSIM_TEST_CLI_PROCESS=1", "GORACE=atexit_sleep_ms=0")
	return process
}

func TestBulkRateAcceptance(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name, flag, value, compression string
		want                           float64
		duration                       time.Duration
	}{
		{"raw", "-raw-mb-s", "5", "none", 5, 20 * time.Second},
		{"wire-zstd", "-wire-mb-s", "1", "zstd", 1, 20 * time.Second},
		{"events", "-events-s", "20000", "none", 20000, 20 * time.Second},
		{"low-wire", "-wire-mb-s", "0.05", "none", 0.05, 8 * time.Second},
	} {
		t.Run(tt.name, func(t *testing.T) {
			decoder, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1))
			if err != nil {
				t.Fatal(err)
			}
			defer decoder.Close()
			var mu sync.Mutex
			var events, rawBytes, wireBytes, delayMS int64
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				wire, err := io.ReadAll(r.Body)
				received := time.Now().UnixMilli()
				if err != nil {
					http.Error(w, "read", http.StatusBadRequest)
					return
				}
				raw := wire
				if r.Header.Get("Content-Encoding") == "zstd" {
					raw, err = decoder.DecodeAll(wire, nil)
				}
				batch := new(pb.EventBatch)
				if err != nil || proto.Unmarshal(raw, batch) != nil || batch.ProducerId != "solarsim-bulk" ||
					!strings.HasPrefix(batch.BatchId, "solarsim-bulk-") || len(batch.Events) == 0 {
					http.Error(w, "invalid batch", http.StatusBadRequest)
					return
				}
				var delay int64
				for _, ev := range batch.Events {
					if ev.Profile != "synth-small" || !strings.HasPrefix(ev.RoutingKey, "bulk-") ||
						ev.EventTimeUnixMs != batch.Events[0].EventTimeUnixMs || ev.EventTimeUnixMs > received {
						http.Error(w, "invalid event", http.StatusBadRequest)
						return
					}
					delay += received - ev.EventTimeUnixMs
				}
				mu.Lock()
				events += int64(len(batch.Events))
				rawBytes += int64(len(raw))
				wireBytes += int64(len(wire))
				delayMS += delay
				mu.Unlock()
				w.WriteHeader(http.StatusAccepted)
				fmt.Fprintf(w, `{"batch_id":%q,"accepted":%d}`, batch.BatchId, len(batch.Events))
			}))
			defer server.Close()
			ctx, cancel := context.WithTimeout(context.Background(), tt.duration+10*time.Second)
			defer cancel()
			args := []string{"-mode", "rate", "-warmup", "0s", "-duration", tt.duration.String(), "-targets", server.URL,
				"-compress", tt.compression, tt.flag, tt.value}
			if tt.name == "low-wire" {
				args = append(args, "-events-per-batch", "100")
			}
			p := bulkCLI(ctx, args...)
			out, err := p.CombinedOutput()
			if err != nil {
				t.Fatalf("bulk failed: %v: %s", err, out)
			}
			var sum summary
			if err := json.NewDecoder(bytes.NewReader(out)).Decode(&sum); err != nil {
				t.Fatalf("summary: %v: %s", err, out)
			}
			mu.Lock()
			defer mu.Unlock()
			if events == 0 || sum.AcceptedEvents != events || sum.Statuses[202] != sum.RequestsSent {
				t.Fatalf("events=%d, summary=%+v", events, sum)
			}
			elapsed := tt.duration.Seconds()
			got := float64(wireBytes) / elapsed / 1e6
			if tt.flag == "-raw-mb-s" {
				got = float64(rawBytes) / elapsed / 1e6
			} else if tt.flag == "-events-s" {
				got = float64(events) / elapsed
			}
			meanDelay := float64(delayMS) / float64(events)
			t.Logf("target=%g actual=%.3f mean_receive_delay_ms=%.3f events=%d not_sent=%d", tt.want, got, meanDelay, events, sum.NotSent)
			if math.Abs(got-tt.want) > tt.want*.05 || meanDelay >= 100 {
				t.Fatalf("rate or latency outside acceptance range")
			}
		})
	}
}

func TestBulkPayloadsAndWorkerCursors(t *testing.T) {
	readings := []reading{
		{inverterIdx: 0, powerKw: 1}, {inverterIdx: 1, powerKw: 2},
		{inverterIdx: 0, powerKw: 3}, {inverterIdx: 1, powerKw: 4},
	}
	for _, profile := range []string{"synth-small", "synth-large"} {
		cfg := config{mode: "rate", profile: profile, producerID: "test-producer", assetPrefix: "bulk", assets: 2, synthBlobBytes: 65536, maxInFlight: 2}
		src, err := newBulkSource(readings, cfg)
		if err != nil {
			t.Fatal(err)
		}
		for worker, want := range []float64{1, 3} {
			enc, err := newBatchEncoder(src, "nonce", 0, worker, cfg)
			if err != nil {
				t.Fatal(err)
			}
			now := time.Now()
			_, _, wire, err := enc.nextBatch(bulkTicket{events: 1}, now)
			var batch pb.EventBatch
			if err != nil || proto.Unmarshal(wire, &batch) != nil || len(batch.Events) != 1 {
				t.Fatalf("invalid batch: %v", err)
			}
			ev := batch.Events[0]
			if !strings.HasPrefix(batch.BatchId, "test-producer-nonce-") || batch.ProducerId != "test-producer" || ev.EventTimeUnixMs != now.UnixMilli() {
				t.Fatalf("invalid metadata: %s / %v", batch.BatchId, ev)
			}
			switch profile {
			case "synth-small":
				var small pb.SynthSmall
				var solar pb.SolarReading
				if proto.Unmarshal(ev.Payload, &small) != nil || small.Value != want || len(small.Pad) > 256 ||
					proto.Unmarshal(small.Pad, &solar) != nil || solar.PowerKw != want || solar.AssetId != ev.RoutingKey {
					t.Fatalf("invalid synth-small payload for worker %d", worker)
				}
			case "synth-large":
				var large pb.SynthLarge
				series := src.all
				begin := series.offsets[worker*2]
				if proto.Unmarshal(ev.Payload, &large) != nil || large.Value != want || len(large.Blob) != 65536 ||
					!strings.HasPrefix(string(large.Blob), string(series.encoded[begin:])) {
					t.Fatalf("invalid synth-large payload for worker %d", worker)
				}
			}
			enc.Close()
		}
	}
}

func TestBulkPlantAssets(t *testing.T) {
	var mu sync.Mutex
	assets := make(map[string]string)
	var bad string
	servers := make([]*httptest.Server, 2)
	for i := range servers {
		servers[i] = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			raw, err := io.ReadAll(r.Body)
			var batch pb.EventBatch
			if err != nil || proto.Unmarshal(raw, &batch) != nil {
				http.Error(w, "bad batch", http.StatusBadRequest)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			target := fmt.Sprint(i)
			for _, event := range batch.Events {
				old, seen := assets[event.RoutingKey]
				if seen && old != target {
					bad = event.RoutingKey
				}
				assets[event.RoutingKey] = target
			}
			w.WriteHeader(http.StatusAccepted)
		}))
		defer servers[i].Close()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	p := bulkCLI(ctx, "-mode", "plant", "-plants", "11", "-events-per-batch", "4", "-interval", "100ms",
		"-warmup", "0s", "-duration", "350ms", "-targets", servers[0].URL+","+servers[1].URL)
	if out, err := p.CombinedOutput(); err != nil {
		t.Fatalf("bulk failed: %v: %s", err, out)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(assets) != 11 || bad != "" {
		t.Fatalf("plant assets=%v, shared asset=%q", assets, bad)
	}
	for i := 1; i <= 11; i++ {
		if _, found := assets[fmt.Sprintf("bulk-%d", i)]; !found {
			t.Fatalf("missing plant %d", i)
		}
	}
}

func TestBulkLatencyHistogram(t *testing.T) {
	stats := &bulkStats{
		totals:  summary{Statuses: make(map[int]int64)},
		perWire: make(map[string]int64),
	}
	for i := range int64(100_000) {
		delay := 2.0
		if i%10 == 0 {
			delay = 10.0
		}
		stats.record("local", sample{status: 202, durationMS: delay, accepted: 1}, 1)
	}
	sum := stats.snapshot(time.Minute)
	if sum.RequestsSent != 100_000 || sum.P50MS != 2 || sum.P95MS != 10 || sum.P99MS != 10 || sum.MaxMS != 10 {
		t.Fatalf("unexpected latency summary: %+v", sum)
	}
}

func TestBulkDurationZeroSIGTERM(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 75*time.Second)
	defer cancel()
	process := bulkCLI(ctx, "-mode", "rate", "-events-s", "20", "-events-per-batch", "10", "-warmup", "0s",
		"-duration", "0", "-targets", server.URL)
	stdout, err := process.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	process.Stderr = os.Stderr
	if err := process.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { cancel(); _ = process.Wait() }()
	dec := json.NewDecoder(stdout)
	var progress, final summary
	if err := dec.Decode(&progress); err != nil || progress.Mode != "rate-progress" ||
		progress.ElapsedS < 59 || progress.ElapsedS > 62 || progress.RequestsSent < 100 {
		t.Fatalf("60s progress: %+v, err=%v", progress, err)
	}
	if err := process.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err := dec.Decode(&final); err != nil || final.Mode != "rate" ||
		final.RequestsSent < progress.RequestsSent || final.ElapsedS < progress.ElapsedS {
		t.Fatalf("final summary: %+v, err=%v", final, err)
	}
	if err := process.Wait(); err != nil {
		t.Fatal(err)
	}
	t.Logf("progress %.2fs/%d requests, SIGTERM summary %.2fs/%d requests",
		progress.ElapsedS, progress.RequestsSent, final.ElapsedS, final.RequestsSent)
}
