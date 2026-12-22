package main

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	pb "github.com/cloud4-final/jammy-solarsim/pb/jammyv1"
)

// Restart on B with a full disk queue: only the queued batch may probe A.
func TestFleetProbeUsesOnlyQueuedBatchWhenSpoolIsFull(t *testing.T) {
	var mu sync.Mutex
	seen := map[string]int{}
	accept := make(chan struct{}, 256)
	a := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var b pb.EventBatch
		if len(body) == 0 || proto.Unmarshal(body, &b) != nil {
			w.WriteHeader(400)
			return
		}
		mu.Lock()
		seen[b.BatchId]++
		mu.Unlock()
		w.WriteHeader(202)
		accept <- struct{}{}
	}))
	defer a.Close()
	b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(503) }))
	defer b.Close()
	cfg := fleetConfig{deliveryConfig: deliveryConfig{fallback: []string{b.URL}, probeInterval: 300 * time.Millisecond, sendTimeout: time.Second, failoverAfter: 1, retryBuffer: 1, retryBackoffMax: time.Minute}, ids: testIDs, producerID: "solarsim", targets: []string{a.URL}, listen: "127.0.0.1:0", interval: 40 * time.Millisecond, compress: "none"}
	cfg.retrySpoolDir, cfg.retrySpoolBytes = filepath.Join(t.TempDir(), "queue"), 1<<20
	spool, _, err := openFleetSpool(cfg)
	if err != nil {
		t.Fatal(err)
	}
	wire, _ := proto.Marshal(&pb.EventBatch{BatchId: "queued"})
	if _, err := spool.stage("queued", wire, time.Now(), 1); err != nil {
		t.Fatal(err)
	}
	if err := spool.saveActive("fallback"); err != nil {
		t.Fatal(err)
	}
	spool.lock.Close()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runFleet(ctx, cfg) }()
	select {
	case <-accept:
	case err := <-done:
		t.Fatal(err)
	case <-time.After(3 * time.Second):
		t.Error("A never accepted a probe: stuck on B")
	}
	mu.Lock()
	for id := range seen {
		if id != "queued" {
			t.Errorf("A received unqueued batch %s", id)
		}
	}
	mu.Unlock()
	cancel()
	<-done
}
