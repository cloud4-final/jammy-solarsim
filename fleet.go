package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

type commandRequest struct {
	CommandID     string    `json:"command_id"`
	InstructionID string    `json:"instruction_id"`
	AssetID       string    `json:"asset_id"`
	ReductionKW   string    `json:"reduction_kw"`
	Generation    *int64    `json:"generation"`
	Epoch         *int64    `json:"epoch"`
	ValidUntil    time.Time `json:"valid_until"`
}

type cmdResult struct {
	Code   int    `json:"code"`
	Status string `json:"status"`
}

type curtailment struct {
	KW    float64   `json:"reduction_kw"`
	Until time.Time `json:"valid_until"`
}

type fleet struct {
	mu                sync.Mutex
	now               func() time.Time
	ids               []string
	maxEpoch          map[string]int64
	results           map[string]storedResult
	curtail           map[string][]curtailment
	counts            map[string]int64
	sender            *fleetSender
	stateFile         string
	syncStateDir      func(string) error
	pendingState      *pendingCommandState
	resultLimitWarned bool
	resultOrder       []string
}

type commandConfig struct {
	commands  bool
	stateFile string
}

func registerCommandFlags(fs *flag.FlagSet, c *commandConfig) {
	fs.BoolVar(&c.commands, "commands", true, "serve POST /v1/commands (fleet mode)")
	fs.StringVar(&c.stateFile, "state-file", "", "persistent command state path (fleet mode)")
}

var resultNames = []string{"acked", "stale_epoch", "error"}

func newFleet(ids []string, now func() time.Time) *fleet {
	f := &fleet{
		now: now, ids: ids, syncStateDir: syncCommandStateDir,
		maxEpoch: map[string]int64{}, results: map[string]storedResult{},
		curtail: map[string][]curtailment{}, counts: map[string]int64{},
	}
	for _, n := range resultNames {
		f.counts[n] = 0
	}
	return f
}

func writeStatus(w http.ResponseWriter, code int, status string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"status": status})
}

func (f *fleet) handleCommand(w http.ResponseWriter, r *http.Request) {
	var c commandRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10))
	if err := dec.Decode(&c); err != nil || dec.Decode(new(any)) != io.EOF ||
		c.CommandID == "" || c.InstructionID == "" || c.AssetID == "" || c.ReductionKW == "" ||
		c.Generation == nil || c.Epoch == nil || *c.Epoch < 0 || c.ValidUntil.IsZero() {
		writeStatus(w, http.StatusBadRequest, "invalid_body")
		return
	}
	kw, err := strconv.ParseFloat(c.ReductionKW, 64)
	if err != nil || math.IsNaN(kw) || math.IsInf(kw, 0) || kw < 0 {
		writeStatus(w, http.StatusBadRequest, "invalid_body")
		return
	}
	f.mu.Lock()
	confirmed, err := f.confirmPendingState()
	if err != nil {
		log.Printf("fleet state directory sync failed: %v", err)
		f.counts["error"]++
		f.mu.Unlock()
		writeStatus(w, http.StatusInternalServerError, "error")
		return
	}
	cached := f.results[c.CommandID]
	if confirmed.ID == c.CommandID {
		cached = confirmed
	}
	res := cached.cmdResult
	if !cached.ReplayUntil.After(f.now()) {
		if *c.Epoch < f.maxEpoch[c.AssetID] {
			res = cmdResult{http.StatusConflict, "stale_epoch"}
		} else {
			res = cmdResult{http.StatusOK, "acked"}
		}
		switch err := f.recordCommand(c, kw, res); err {
		case nil:
			f.counts[res.Status]++
		case errCommandCapacity:
			f.counts["error"]++
			res = cmdResult{http.StatusInternalServerError, "capacity"}
		default:
			log.Printf("fleet state save failed: %v", err)
			f.counts["error"]++
			res = cmdResult{http.StatusInternalServerError, "error"}
		}
	}
	f.mu.Unlock()
	writeStatus(w, res.Code, res.Status)
}

func (f *fleet) handleMetrics(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var b strings.Builder
	b.WriteString("# TYPE jammy_plantsim_commands_total counter\n")
	for _, n := range resultNames {
		fmt.Fprintf(&b, "jammy_plantsim_commands_total{result=%q} %d\n", n, f.counts[n])
	}
	if f.sender != nil {
		f.sender.writeMetrics(&b)
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	_, _ = io.WriteString(w, b.String())
}

// outputKW sums active reductions and clamps at 0.
func (f *fleet) outputKW(id string, availableKW float64, t time.Time) float64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	var sum float64
	for _, c := range f.curtail[id] {
		if c.Until.After(t) {
			sum += c.KW
		}
	}
	return math.Max(availableKW-sum, 0)
}

func newFleetMux(f *fleet, commands bool) *http.ServeMux {
	mux := http.NewServeMux()
	if commands {
		mux.HandleFunc("POST /v1/commands", f.handleCommand)
	}
	mux.HandleFunc("GET /metrics", f.handleMetrics)
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if f.sender == nil || !f.sender.ready() {
			http.Error(w, "no recent ingest acceptance", http.StatusServiceUnavailable)
			return
		}
		_, _ = io.WriteString(w, "ok\n")
	})
	mux.HandleFunc("GET /v1/state", f.handleState)
	mux.HandleFunc("GET /livez", func(w http.ResponseWriter, r *http.Request) { _, _ = io.WriteString(w, "ok\n") })
	return mux
}
