package main

import (
	"context"
	"encoding/json"
	"flag"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	pb "github.com/cloud4-final/jammy-solarsim/pb/jammyv1"
	"github.com/klauspost/compress/zstd"
	"google.golang.org/protobuf/proto"
)

func TestEmbeddedCSVAndZstdCompression(t *testing.T) {
	readings, err := loadReadings("")
	if err != nil {
		t.Fatal(err)
	}
	if len(readings) != 68778 {
		t.Fatalf("got %d rows, want 68778", len(readings))
	}
	cfg := config{mode: "rate", compress: "zstd", eventsPerBatch: 1000, assets: 22, assetPrefix: "solar", producerID: "solarsim-bulk", profile: "solar", dryRunBatches: 10, maxInFlight: 32}
	sum, err := runDry(readings, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if sum.WireBytes <= 0 || sum.WireBytes >= sum.RawBytes {
		t.Fatalf("expected wire < raw, got raw=%d wire=%d", sum.RawBytes, sum.WireBytes)
	}
	t.Logf("10 batches (10k solar events): raw=%dB wire=%dB zstd_savings=%.2f%%",
		sum.RawBytes, sum.WireBytes, sum.CompressionPct)

	src, err := newBulkSource(readings, cfg)
	if err != nil {
		t.Fatal(err)
	}
	enc, err := newBatchEncoder(src, "test", 0, 0, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer enc.Close()
	bid, _, wire, err := enc.nextBatch(bulkTicket{events: 50}, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	zr, err := zstd.NewReader(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer zr.Close()
	raw, err := zr.DecodeAll(wire, nil)
	if err != nil {
		t.Fatal(err)
	}
	var batch pb.EventBatch
	if err := proto.Unmarshal(raw, &batch); err != nil {
		t.Fatal(err)
	}
	if batch.BatchId != bid || len(batch.Events) != 50 {
		t.Fatalf("unexpected batch id/events: %s %d", batch.BatchId, len(batch.Events))
	}
	for _, ev := range batch.Events {
		if ev.Profile != "solar" || ev.SchemaVersion != 1 {
			t.Fatalf("bad event profile/version: %+v", ev)
		}
		var sr pb.SolarReading
		if err := proto.Unmarshal(ev.Payload, &sr); err != nil {
			t.Fatal(err)
		}
		if sr.AssetId != ev.RoutingKey || sr.PowerKw < 0 || sr.PowerKw > 100000 ||
			sr.IrradianceWm2 < 0 || sr.IrradianceWm2 > 1500 ||
			sr.TemperatureC < -40 || sr.TemperatureC > 90 ||
			sr.Status < pb.Status_STATUS_OK || sr.Status > pb.Status_STATUS_OFFLINE {
			t.Fatalf("reading out of gate bounds: %+v", &sr)
		}
	}
}

func TestRunLivePlantCompression(t *testing.T) {
	readings, err := loadReadings("")
	if err != nil {
		t.Fatal(err)
	}
	zr, err := zstd.NewReader(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer zr.Close()

	for _, comp := range []string{"none", "zstd"} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/v1/batches" || r.Header.Get("Content-Type") != "application/x-protobuf" {
				http.Error(w, "bad request", http.StatusBadRequest)
				return
			}
			body, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			raw := body
			if comp == "zstd" {
				if r.Header.Get("Content-Encoding") != "zstd" {
					http.Error(w, "missing zstd", http.StatusBadRequest)
					return
				}
				raw, err = zr.DecodeAll(body, nil)
				if err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
			} else if r.Header.Get("Content-Encoding") != "" {
				http.Error(w, "unexpected Content-Encoding", http.StatusBadRequest)
				return
			}
			var batch pb.EventBatch
			if err := proto.Unmarshal(raw, &batch); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"batch_id": batch.BatchId, "accepted": len(batch.Events), "rejected": 0, "duplicate": false,
			})
		}))
		cfg := config{
			mode: "plant", compress: comp, targets: []string{srv.URL}, plants: 400, interval: 100 * time.Millisecond,
			warmup: 50 * time.Millisecond, duration: 350 * time.Millisecond, grace: time.Second,
			eventsPerBatch: 200, assetPrefix: "bulk", maxInFlight: 8, profile: "synth-small", producerID: "solarsim-bulk",
		}
		sum, err := runLive(context.Background(), readings, cfg)
		srv.Close()
		if err != nil {
			t.Fatal(err)
		}
		if sum.Statuses[202] < 2 || sum.AcceptedEvents < 400 || sum.RejectedEvents != 0 {
			t.Fatalf("comp=%s unexpected summary: %+v", comp, sum)
		}
	}
}

func TestEnvironmentFlagsExplicitValueWins(t *testing.T) {
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	fs.String("mode", "rate", "")
	interval := fs.Duration("interval", time.Second, "")
	listen := fs.String("listen", ":8080", "")
	t.Setenv("SOLARSIM_MODE", "fleet")
	t.Setenv("SOLARSIM_INTERVAL", "3s")
	t.Setenv("SOLARSIM_LISTEN", "127.0.0.1:0,127.0.0.1:1")
	if err := parseEnvFlags(fs, []string{"-listen=:9090"}); err != nil {
		t.Fatal(err)
	}
	if *interval != 3*time.Second || *listen != ":9090" {
		t.Fatalf("%v %s", *interval, *listen)
	}
}

func TestFleetEnvironmentValidatesTimeout(t *testing.T) {
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	fs.String("mode", "rate", "")
	fs.Duration("send-timeout", 3*time.Second, "")
	t.Setenv("SOLARSIM_MODE", "fleet")
	t.Setenv("SOLARSIM_SEND_TIMEOUT", "invalid")
	if err := parseEnvFlags(fs, nil); err == nil || err.Error() != "invalid value for SOLARSIM_SEND_TIMEOUT" {
		t.Fatalf("expected invalid fleet timeout error, got %v", err)
	}
}

func TestFleetModelConfigExits2(t *testing.T) {
	for _, args := range [][]string{
		{"-mode", "fleet", "-targets", "http://127.0.0.1:1", "-plant-capacity-kw", "-1"},
		{"-mode", "fleet", "-targets", "http://127.0.0.1:1", "-plant-capacity-kw", "100001"},
		{"-mode", "fleet", "-targets", "http://127.0.0.1:1", "-sky", "storm"},
	} {
		assertCLIExit2(t, "invalid solar model configuration", args...)
	}
}
