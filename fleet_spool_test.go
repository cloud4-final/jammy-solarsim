package main

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestFleetSpoolResumesOnlyUnfinishedLaneWithOriginalWire(t *testing.T) {
	var acceptedA, acceptedB atomic.Int32
	var bHealthy atomic.Bool
	wire := []byte{0, 1, 2, 255, 3}
	var bBodies [][]byte
	var bMu sync.Mutex
	a := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got, _ := io.ReadAll(r.Body); !bytes.Equal(got, wire) {
			t.Error("primary lane body changed")
		}
		acceptedA.Add(1)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer a.Close()
	b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !bHealthy.Load() {
			w.Header().Set("Retry-After", "60")
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		got, _ := io.ReadAll(r.Body)
		bMu.Lock()
		bBodies = append(bBodies, got)
		bMu.Unlock()
		acceptedB.Add(1)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer b.Close()
	cfg := alternateConfig([]string{a.URL, b.URL}, nil, time.Hour)
	cfg.fallback = nil
	cfg.retrySpoolDir, cfg.retrySpoolBytes = filepath.Join(t.TempDir(), "queue"), 4096
	cfg.retryMaxAge = time.Nanosecond
	client := &http.Client{}
	send := func(ctx context.Context, target string, payload []byte) sendResult {
		return sendFleetBatch(ctx, client, target, "none", payload)
	}
	start := func() (*fleetSender, *fleetSpool) {
		t.Helper()
		spool, records, err := openFleetSpool(cfg)
		if err != nil {
			t.Fatal(err)
		}
		s := newFleetSender(cfg, time.Now)
		s.attachSpool(spool, records, send)
		return s, spool
	}
	s, before := start()
	ctx, cancel := context.WithCancel(context.Background())
	if stored, err := s.stagePending(ctx, "original-batch", wire, send); !stored || err != nil {
		t.Fatalf("stage: stored=%v err=%v", stored, err)
	}
	waitForLanesIdle(t, s)
	s.shutdown(0, cancel)
	if records := before.batches[1]; records == nil || records.BatchID != "original-batch" ||
		len(records.Pending) != 1 || records.Pending[0] != 1 {
		t.Fatalf("unexpected saved record: %+v", records)
	}
	if err := before.lock.Close(); err != nil {
		t.Fatal(err)
	}
	bHealthy.Store(true)
	restarted, after := start()
	defer after.lock.Close()
	ctx, cancel = context.WithCancel(context.Background())
	defer restarted.shutdown(0, cancel)
	restarted.resumePending(ctx)
	waitFor(t, "saved lane delivery", func() bool { return acceptedB.Load() == 1 && queuedCount(restarted, 1) == 0 })
	bMu.Lock()
	defer bMu.Unlock()
	if acceptedA.Load() != 1 || len(bBodies) != 1 || !bytes.Equal(bBodies[0], wire) {
		t.Fatalf("unexpected replay: lane A=%d, lane B=%v", acceptedA.Load(), bBodies)
	}
	if pending, err := filepath.Glob(filepath.Join(cfg.retrySpoolDir, "*.json")); err != nil || len(pending) != 0 {
		t.Fatalf("completed batches remain: %v, %v", pending, err)
	}
}

func TestFleetSpoolRetainsSavedBatchesOnCapacityAndRejectsWrongOwner(t *testing.T) {
	cfg := alternateConfig([]string{"http://primary"}, nil, time.Hour)
	cfg.retrySpoolDir, cfg.retrySpoolBytes = filepath.Join(t.TempDir(), "queue"), 512
	spool, _, err := openFleetSpool(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if other, _, err := openFleetSpool(cfg); err == nil {
		other.lock.Close()
		t.Fatal("second owner opened spool")
	}
	if _, err := spool.stage("first", []byte("original"), time.Now(), 1); err != nil {
		t.Fatal(err)
	}
	if _, err := spool.stage("too-large", make([]byte, 700), time.Now(), 1); err == nil {
		t.Fatal("capacity exceeded")
	}
	if err := spool.saveActive("fallback"); err != nil {
		t.Fatal(err)
	}
	if err := spool.lock.Close(); err != nil {
		t.Fatal(err)
	}
	changed := cfg
	changed.targets = []string{"http://unexpected"}
	if other, _, err := openFleetSpool(changed); err == nil {
		other.lock.Close()
		t.Fatal("changed destination was allowed")
	}
	reloaded, records, err := openFleetSpool(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer reloaded.lock.Close()
	if reloaded.active != "fallback" {
		t.Fatalf("failed to restore fallback set: %s", reloaded.active)
	}
	if len(records) != 1 || records[0].BatchID != "first" || string(records[0].Wire) != "original" {
		t.Fatalf("original record missing: %+v", records)
	}
	file := filepath.Join(cfg.retrySpoolDir, spoolName(records[0].sequence))
	info, err := os.Stat(file)
	if err != nil || info.Mode().Perm() != 0600 || info.Size() != reloaded.used {
		t.Fatalf("unexpected persisted bytes or mode, want size %s", strconv.FormatInt(reloaded.used, 10))
	}
}
