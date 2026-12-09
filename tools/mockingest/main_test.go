package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	pb "github.com/cloud4-final/jammy-solarsim/pb/jammyv1"
	"github.com/klauspost/compress/zstd"
	"google.golang.org/protobuf/proto"
)

type batchReceipt struct {
	Status   string `json:"status"`
	BatchID  string `json:"batch_id"`
	Accepted int    `json:"accepted"`
}

func TestMockIngestBatchesFaultAndStats(t *testing.T) {
	m, err := newMockIngest()
	if err != nil {
		t.Fatal(err)
	}
	defer m.zr.Close()
	srv := httptest.NewServer(m.handler())
	defer srv.Close()

	// Configure 503 fault for 2 requests with Retry-After: 2.
	resp, err := http.Post(srv.URL+"/fault", "application/json", strings.NewReader(`{"code":503,"count":2,"retry_after":2}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("fault status=%d", resp.StatusCode)
	}

	batch := &pb.EventBatch{
		BatchId: "b-1",
		Events: []*pb.Event{
			{EventId: "e-1"},
			{EventId: "e-2"},
		},
	}
	raw, err := proto.Marshal(batch)
	if err != nil {
		t.Fatal(err)
	}

	for range 2 {
		r, err := http.Post(srv.URL+"/v1/batches", "application/x-protobuf", bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		r.Body.Close()
		if r.StatusCode != http.StatusServiceUnavailable || r.Header.Get("Retry-After") != "2" {
			t.Fatalf("got status=%d retry-after=%q", r.StatusCode, r.Header.Get("Retry-After"))
		}
	}

	// Send raw batch (same batch_id twice) and zstd batch.
	for range 2 {
		r, err := http.Post(srv.URL+"/v1/batches", "application/x-protobuf", bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		var receipt batchReceipt
		if err := json.NewDecoder(r.Body).Decode(&receipt); err != nil {
			r.Body.Close()
			t.Fatal(err)
		}
		r.Body.Close()
		if r.StatusCode != http.StatusAccepted {
			t.Fatalf("status=%d", r.StatusCode)
		}
		if receipt.Status != "accepted" || receipt.BatchID != "b-1" || receipt.Accepted != 2 {
			t.Fatalf("unexpected receipt: %+v", receipt)
		}
	}

	zw, err := zstd.NewWriter(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer zw.Close()
	batch2 := &pb.EventBatch{
		BatchId: "b-2",
		Events:  []*pb.Event{{EventId: "e-3"}},
	}
	raw2, err := proto.Marshal(batch2)
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequest(http.MethodPost, srv.URL+"/v1/batches", bytes.NewReader(zw.EncodeAll(raw2, nil)))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("Content-Encoding", "zstd")
	r, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	var receipt batchReceipt
	if err := json.NewDecoder(r.Body).Decode(&receipt); err != nil {
		r.Body.Close()
		t.Fatal(err)
	}
	r.Body.Close()
	if r.StatusCode != http.StatusAccepted {
		t.Fatalf("zstd status=%d", r.StatusCode)
	}
	if receipt.Status != "accepted" || receipt.BatchID != "b-2" || receipt.Accepted != 1 {
		t.Fatalf("unexpected zstd receipt: %+v", receipt)
	}

	// Verify delay fault.
	resp, err = http.Post(srv.URL+"/fault", "application/json", strings.NewReader(`{"delay":"50ms"}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	start := time.Now()
	r, err = http.Post(srv.URL+"/v1/batches", "application/x-protobuf", bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	r.Body.Close()
	if time.Since(start) < 40*time.Millisecond {
		t.Fatal("expected delay fault to sleep")
	}

	statsResp, err := http.Get(srv.URL + "/stats")
	if err != nil {
		t.Fatal(err)
	}
	defer statsResp.Body.Close()
	var stats statsResponse
	if err := json.NewDecoder(statsResp.Body).Decode(&stats); err != nil {
		t.Fatal(err)
	}
	if stats.Requests != 6 || stats.Faulted != 2 || stats.Accepted != 4 || stats.UniqueBatches != 2 || stats.UniqueEvents != 3 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
}
