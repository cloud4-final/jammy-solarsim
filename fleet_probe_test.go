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

func TestFleetProbeReusesIssuedBatch(t *testing.T) {
	var mu sync.Mutex
	fallback := map[string]string{}
	var primary []string
	bodies := map[string]string{}
	hits := make(chan struct{}, 64)
	record := func(r *http.Request) string {
		body, _ := io.ReadAll(r.Body)
		var b pb.EventBatch
		if err := proto.Unmarshal(body, &b); err != nil {
			t.Error(err)
		}
		if old, ok := bodies[b.BatchId]; ok && old != string(body) {
			t.Errorf("batch %s changed body", b.BatchId)
		}
		bodies[b.BatchId] = string(body)
		return b.BatchId
	}
	n := 0
	p := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		id := record(r)
		n++
		if n < 5 {
			w.WriteHeader(503)
			return
		}
		primary = append(primary, id)
		w.WriteHeader(202)
		hits <- struct{}{}
	}))
	defer p.Close()
	b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		fallback[record(r)] = ""
		w.WriteHeader(202)
	}))
	defer b.Close()
	cfg := fleetConfig{deliveryConfig: deliveryConfig{fallback: []string{b.URL}, probeInterval: 60 * time.Millisecond, sendTimeout: time.Second, failoverAfter: 1}, ids: testIDs, producerID: "solarsim", targets: []string{p.URL}, listen: "127.0.0.1:0", interval: 100 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runFleet(ctx, cfg) }()
	for range 2 {
		select {
		case <-hits:
		case <-time.After(3 * time.Second):
			t.Fatal("no accepted probe")
		}
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if _, ok := fallback[primary[0]]; !ok {
		t.Fatalf("probe batch %s was never delivered to fallback", primary[0])
	}
}

func TestFleetProbeDoesNotSendSampleRejectedByFullSpool(t *testing.T) {
	primaryBodies := make(chan string, 30)
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		primaryBodies <- string(body)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer primary.Close()
	fallbackTried := make(chan struct{}, 1)
	fallback := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case fallbackTried <- struct{}{}:
		default:
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer fallback.Close()
	cfg := fleetConfig{
		deliveryConfig: deliveryConfig{
			fallback: []string{fallback.URL}, failoverAfter: 1,
			probeInterval: 400 * time.Millisecond, sendTimeout: time.Second,
			retryBuffer: 1, retrySpoolDir: filepath.Join(t.TempDir(), "queue"), retrySpoolBytes: 16 * 1024,
		},
		ids: testIDs, producerID: "solarsim", targets: []string{primary.URL},
		listen: "127.0.0.1:0", interval: 30 * time.Millisecond,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- runFleet(ctx, cfg) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	var first string
	select {
	case first = <-primaryBodies:
	case <-ctx.Done():
		t.Fatal("no normal delivery attempt")
	}
	select {
	case <-fallbackTried:
	case <-ctx.Done():
		t.Fatal("no fallback delivery attempt")
	}
	select {
	case probe := <-primaryBodies:
		if probe != first {
			t.Fatal("probe changed the queued payload after the spool rejected newer samples")
		}
	case <-ctx.Done():
		t.Fatal("no primary probe")
	}
}
