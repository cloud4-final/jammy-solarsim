package main

import (
	"encoding/json"
	"flag"
	"io"
	"log"
	"net/http"
	"strconv"
	"sync"
	"time"

	pb "github.com/cloud4-final/jammy-solarsim/pb/jammyv1"
	"github.com/klauspost/compress/zstd"
	"google.golang.org/protobuf/proto"
)

type faultRequest struct {
	Code       int    `json:"code"`
	Count      int    `json:"count"`
	RetryAfter int    `json:"retry_after"`
	Delay      string `json:"delay"`
}

type statsResponse struct {
	Requests      int64 `json:"requests"`
	Accepted      int64 `json:"accepted"`
	Faulted       int64 `json:"faulted"`
	Rejected      int64 `json:"rejected"`
	UniqueBatches int   `json:"unique_batches"`
	UniqueEvents  int   `json:"unique_events"`
	TotalEvents   int64 `json:"total_events"`
	WireBytes     int64 `json:"wire_bytes"`
	RawBytes      int64 `json:"raw_bytes"`
}

type mockIngest struct {
	mu            sync.Mutex
	zr            *zstd.Decoder
	faultCode     int
	faultCount    int
	retryAfter    int
	delay         time.Duration
	requests      int64
	accepted      int64
	faulted       int64
	rejected      int64
	uniqueBatches map[string]struct{}
	uniqueEvents  map[string]struct{}
	totalEvents   int64
	wireBytes     int64
	rawBytes      int64
}

func newMockIngest() (*mockIngest, error) {
	zr, err := zstd.NewReader(nil)
	if err != nil {
		return nil, err
	}
	return &mockIngest{
		zr:            zr,
		uniqueBatches: map[string]struct{}{},
		uniqueEvents:  map[string]struct{}{},
	}, nil
}

func (m *mockIngest) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/batches", m.handleBatches)
	mux.HandleFunc("POST /fault", m.handleFault)
	mux.HandleFunc("GET /stats", m.handleStats)
	return mux
}

func (m *mockIngest) handleBatches(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	m.requests++
	delay := m.delay
	var faultCode, retryAfter int
	if m.faultCount > 0 && m.faultCode > 0 {
		faultCode = m.faultCode
		retryAfter = m.retryAfter
		m.faultCount--
		m.faulted++
	}
	m.mu.Unlock()

	if delay > 0 {
		t := time.NewTimer(delay)
		select {
		case <-t.C:
		case <-r.Context().Done():
			t.Stop()
			return
		}
	}

	if faultCode > 0 {
		if retryAfter > 0 {
			w.Header().Set("Retry-After", strconv.Itoa(retryAfter))
		}
		w.WriteHeader(faultCode)
		return
	}

	wire, err := io.ReadAll(r.Body)
	if err != nil {
		m.mu.Lock()
		m.rejected++
		m.mu.Unlock()
		http.Error(w, "read body failed", http.StatusBadRequest)
		return
	}

	raw := wire
	if r.Header.Get("Content-Encoding") == "zstd" {
		raw, err = m.zr.DecodeAll(wire, nil)
		if err != nil {
			m.mu.Lock()
			m.rejected++
			m.mu.Unlock()
			http.Error(w, "invalid zstd", http.StatusBadRequest)
			return
		}
	}

	var batch pb.EventBatch
	if err := proto.Unmarshal(raw, &batch); err != nil {
		m.mu.Lock()
		m.rejected++
		m.mu.Unlock()
		http.Error(w, "invalid protobuf", http.StatusBadRequest)
		return
	}

	m.mu.Lock()
	m.accepted++
	if batch.BatchId != "" {
		m.uniqueBatches[batch.BatchId] = struct{}{}
	}
	for _, ev := range batch.Events {
		if ev.EventId != "" {
			m.uniqueEvents[ev.EventId] = struct{}{}
		}
	}
	m.totalEvents += int64(len(batch.Events))
	m.wireBytes += int64(len(wire))
	m.rawBytes += int64(len(raw))
	m.mu.Unlock()

	resp := struct {
		Status   string `json:"status"`
		BatchID  string `json:"batch_id"`
		Accepted int    `json:"accepted"`
	}{
		Status:   "accepted",
		BatchID:  batch.BatchId,
		Accepted: len(batch.Events),
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(resp)
}

func (m *mockIngest) handleFault(w http.ResponseWriter, r *http.Request) {
	var req faultRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}
	var delay time.Duration
	if req.Delay != "" {
		var err error
		delay, err = time.ParseDuration(req.Delay)
		if err != nil || delay < 0 {
			http.Error(w, "invalid delay", http.StatusBadRequest)
			return
		}
	}
	m.mu.Lock()
	m.faultCode = req.Code
	m.faultCount = req.Count
	m.retryAfter = req.RetryAfter
	m.delay = delay
	m.mu.Unlock()
	w.WriteHeader(http.StatusOK)
}

func (m *mockIngest) handleStats(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	resp := statsResponse{
		Requests:      m.requests,
		Accepted:      m.accepted,
		Faulted:       m.faulted,
		Rejected:      m.rejected,
		UniqueBatches: len(m.uniqueBatches),
		UniqueEvents:  len(m.uniqueEvents),
		TotalEvents:   m.totalEvents,
		WireBytes:     m.wireBytes,
		RawBytes:      m.rawBytes,
	}
	m.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

func main() {
	listen := flag.String("listen", "127.0.0.1:18081", "listen address")
	flag.Parse()

	m, err := newMockIngest()
	if err != nil {
		log.Fatal(err)
	}
	defer m.zr.Close()

	srv := &http.Server{
		Addr:              *listen,
		Handler:           m.handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	log.Printf("mockingest listening on %s", *listen)
	log.Fatal(srv.ListenAndServe())
}
