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
	if len(first.Events) != 4 || !matchesModelPower(t, first, "pv-smoke-01", 0) {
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
		if matchesModelPower(t, batch, "pv-smoke-01", 7) {
			if len(batch.Events) != 4 || !matchesModelPower(t, batch, testIDs[0], 0) {
				t.Fatalf("unexpected batch after curtailment: %v", batch)
			}
			break
		} else if !matchesModelPower(t, batch, "pv-smoke-01", 0) {
			t.Fatalf("unexpected fourth plant power: %v", eventKW(t, batch, "pv-smoke-01"))
		}
	}
}
