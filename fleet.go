package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"time"
)

const defaultPlantCapacityKW = 20.0
const curtailReferenceMaxAge = 30 * time.Second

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
	InstructionID string    `json:"instruction_id"`
	FromKW        float64   `json:"from_kw"`
	ToKW          float64   `json:"to_kw"`
	Start         time.Time `json:"start"`
	ValidUntil    time.Time `json:"valid_until"`
	ReferenceKW   *float64  `json:"reference_kw,omitempty"`
}

func (c curtailment) appliedKW(t time.Time, rampKWs float64, delay time.Duration) float64 {
	if rampKWs <= 0 {
		if !t.Before(c.ValidUntil) {
			return 0
		}
		if t.Before(c.Start.Add(delay)) {
			return c.FromKW
		}
		return c.ToKW
	}
	rampStart := c.Start.Add(delay)
	valueAt := func(at time.Time) float64 {
		if !at.After(rampStart) {
			return c.FromKW
		}
		elapsed := at.Sub(rampStart).Seconds()
		if c.ToKW >= c.FromKW {
			return math.Min(c.ToKW, c.FromKW+rampKWs*elapsed)
		}
		return math.Max(c.ToKW, c.FromKW-rampKWs*elapsed)
	}
	if t.Before(c.ValidUntil) {
		return valueAt(t)
	}
	atExpiry := valueAt(c.ValidUntil)
	return math.Max(0, atExpiry-rampKWs*t.Sub(c.ValidUntil).Seconds())
}

func (c curtailment) active(t time.Time, rampKWs float64, delay time.Duration) bool {
	return t.Before(c.ValidUntil) || c.appliedKW(t, rampKWs, delay) > 0
}

type plantMetrics struct {
	availableKW float64
	outputKW    float64
	curtailKW   float64
	sampledAt   time.Time
	targetKW    *float64
}

type fleet struct {
	mu                sync.Mutex
	now               func() time.Time
	ids               []string
	knownIDs          map[string]bool
	capacityKW        map[string]float64
	maxEpoch          map[string]int64
	results           map[string]storedResult
	curtail           map[string][]curtailment
	counts            map[string]int64
	lastMetrics       map[string]plantMetrics
	rampPctS          float64
	curtailDelay      time.Duration
	targetTracking    bool
	sender            *fleetSender
	stateFile         string
	syncStateDir      func(string) error
	pendingState      *pendingCommandState
	resultLimitWarned bool
	resultOrder       []string
}

type rampPctValue struct {
	val float64
	set bool
}

func (r *rampPctValue) String() string {
	if !r.set {
		return "10"
	}
	return strconv.FormatFloat(r.val, 'g', -1, 64)
}

func (r *rampPctValue) Set(s string) error {
	v, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
		return fmt.Errorf("invalid -curtail-ramp-pct-s %q: must be >= 0", s)
	}
	r.val = v
	r.set = true
	return nil
}

type commandConfig struct {
	commands       bool
	stateFile      string
	rampPctS       rampPctValue
	curtailDelay   time.Duration
	targetTracking bool
}

func registerCommandFlags(fs *flag.FlagSet, c *commandConfig) {
	fs.BoolVar(&c.commands, "commands", true, "serve POST /v1/commands (fleet mode)")
	fs.StringVar(&c.stateFile, "state-file", "", "persistent command state path (fleet mode)")
	fs.Var(&c.rampPctS, "curtail-ramp-pct-s", "curtailment ramp rate in % of capacity per second, 0 for immediate (fleet mode)")
	fs.DurationVar(&c.curtailDelay, "curtail-delay", 0, "delay before curtailment ramp starts (fleet mode)")
	fs.BoolVar(&c.targetTracking, "curtail-target-tracking", false, "track the solar output target without exceeding the authorized reduction (fleet mode)")
}

var resultNames = []string{"acked", "stale_epoch", "unknown_asset", "invalid", "error", "target_tracking_wait"}

func newFleet(ids []string, now func() time.Time) *fleet {
	known := make(map[string]bool, len(ids))
	for _, id := range ids {
		known[id] = true
	}
	f := &fleet{
		now: now, ids: ids, knownIDs: known, syncStateDir: syncCommandStateDir,
		maxEpoch: map[string]int64{}, results: map[string]storedResult{},
		curtail: map[string][]curtailment{}, counts: map[string]int64{},
		lastMetrics: map[string]plantMetrics{},
	}
	for _, n := range resultNames {
		f.counts[n] = 0
	}
	return f
}

func (f *fleet) configure(c commandConfig, plants []solarPlant) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.targetTracking = c.targetTracking
	if c.rampPctS.set {
		f.rampPctS = c.rampPctS.val
	} else {
		f.rampPctS = 10
	}
	if c.curtailDelay > 0 {
		f.curtailDelay = c.curtailDelay
	} else {
		f.curtailDelay = 0
	}
	if len(plants) > 0 {
		if f.capacityKW == nil {
			f.capacityKW = make(map[string]float64, len(f.ids))
		}
		for i, id := range f.ids {
			if i < len(plants) && plants[i].capacityKW > 0 {
				f.capacityKW[id] = plants[i].capacityKW
			}
		}
	}
}

func (f *fleet) rampKWsLocked(id string) float64 {
	capKW := f.capacityKW[id]
	if capKW <= 0 {
		capKW = defaultPlantCapacityKW
	}
	return f.rampPctS / 100.0 * capKW
}

func writeStatus(w http.ResponseWriter, code int, status string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"status": status})
}

// targetReference is called while holding the fleet lock. A revision of an
// active instruction keeps its original reference, and different instructions
// wait until the active instruction has released its control of the asset.
func (f *fleet) targetReference(c commandRequest, kw float64, now time.Time) (*float64, string) {
	var reference *float64
	for _, item := range f.curtail[c.AssetID] {
		if !item.active(now, f.rampKWsLocked(c.AssetID), f.curtailDelay) {
			continue
		}
		if item.InstructionID != c.InstructionID || item.ReferenceKW == nil {
			return nil, "active_instruction"
		}
		reference = item.ReferenceKW
	}
	if reference != nil {
		if kw > *reference {
			return nil, "reference_unavailable"
		}
		return reference, ""
	}
	sample := f.lastMetrics[c.AssetID]
	age := now.Sub(sample.sampledAt)
	if sample.sampledAt.IsZero() || age < 0 || age > curtailReferenceMaxAge ||
		math.IsNaN(sample.availableKW) || math.IsInf(sample.availableKW, 0) || sample.availableKW < kw {
		return nil, "reference_unavailable"
	}
	return &sample.availableKW, ""
}

func (f *fleet) handleCommand(w http.ResponseWriter, r *http.Request) {
	var c commandRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10))
	if err := dec.Decode(&c); err != nil || dec.Decode(new(any)) != io.EOF ||
		c.CommandID == "" || c.InstructionID == "" || c.AssetID == "" || c.ReductionKW == "" ||
		c.Generation == nil || c.Epoch == nil || *c.Epoch < 0 || c.ValidUntil.IsZero() {
		f.mu.Lock()
		f.counts["invalid"]++
		f.mu.Unlock()
		writeStatus(w, http.StatusBadRequest, "invalid_body")
		return
	}
	kw, err := strconv.ParseFloat(c.ReductionKW, 64)
	if err != nil || math.IsNaN(kw) || math.IsInf(kw, 0) || kw < 0 {
		f.mu.Lock()
		f.counts["invalid"]++
		f.mu.Unlock()
		writeStatus(w, http.StatusBadRequest, "invalid_body")
		return
	}
	if !f.knownIDs[c.AssetID] {
		f.mu.Lock()
		f.counts["unknown_asset"]++
		f.mu.Unlock()
		writeStatus(w, http.StatusNotFound, "unknown_asset")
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
		var reference *float64
		if *c.Epoch < f.maxEpoch[c.AssetID] {
			res = cmdResult{http.StatusConflict, "stale_epoch"}
		} else {
			if f.targetTracking {
				if !c.ValidUntil.After(f.now()) {
					f.mu.Unlock()
					writeStatus(w, http.StatusGone, "expired")
					return
				}
				var reason string
				reference, reason = f.targetReference(c, kw, f.now())
				if reason != "" {
					f.counts["target_tracking_wait"]++
					f.mu.Unlock()
					writeStatus(w, http.StatusServiceUnavailable, reason)
					return
				}
			}
			res = cmdResult{http.StatusOK, "acked"}
		}
		switch err := f.recordCommand(c, kw, reference, res); err {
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

func buildRevision() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "unknown"
	}
	for _, s := range info.Settings {
		if s.Key == "vcs.revision" && s.Value != "" {
			return s.Value
		}
	}
	return "unknown"
}

func (f *fleet) handleMetrics(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var b strings.Builder
	b.WriteString("# TYPE jammy_plantsim_commands_total counter\n")
	for _, n := range resultNames {
		fmt.Fprintf(&b, "jammy_plantsim_commands_total{result=%q} %d\n", n, f.counts[n])
	}
	b.WriteString("# TYPE jammy_solarsim_plant_available_kw gauge\n")
	for _, id := range f.ids {
		fmt.Fprintf(&b, "jammy_solarsim_plant_available_kw{asset_id=%q} %g\n", id, f.lastMetrics[id].availableKW)
	}
	b.WriteString("# TYPE jammy_solarsim_plant_output_kw gauge\n")
	for _, id := range f.ids {
		fmt.Fprintf(&b, "jammy_solarsim_plant_output_kw{asset_id=%q} %g\n", id, f.lastMetrics[id].outputKW)
	}
	b.WriteString("# TYPE jammy_solarsim_plant_curtailment_kw gauge\n")
	for _, id := range f.ids {
		fmt.Fprintf(&b, "jammy_solarsim_plant_curtailment_kw{asset_id=%q} %g\n", id, f.lastMetrics[id].curtailKW)
	}
	b.WriteString("# TYPE jammy_solarsim_plant_target_output_kw gauge\n")
	for _, id := range f.ids {
		if target := f.lastMetrics[id].targetKW; target != nil {
			fmt.Fprintf(&b, "jammy_solarsim_plant_target_output_kw{asset_id=%q} %g\n", id, *target)
		}
	}
	b.WriteString("# TYPE jammy_solarsim_build_info gauge\n")
	fmt.Fprintf(&b, "jammy_solarsim_build_info{version=%q,revision=%q} 1\n", version, buildRevision())
	if f.sender != nil {
		f.sender.writeMetrics(&b)
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	_, _ = io.WriteString(w, b.String())
}

// outputKW sums active reductions, clamps output to [0, availableKW], and records plant metrics.
func (f *fleet) outputKW(id string, availableKW float64, t time.Time) float64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	rampKWs := f.rampKWsLocked(id)
	var sum float64
	var targetKW *float64
	items := f.curtail[id]
	kept := items[:0]
	for _, c := range items {
		applied := c.appliedKW(t, rampKWs, f.curtailDelay)
		reduction := applied
		if c.ReferenceKW != nil {
			target := math.Max(0, *c.ReferenceKW-c.ToKW)
			reduction = math.Min(math.Min(applied, c.ToKW), math.Max(0, availableKW-target))
			if t.Before(c.ValidUntil) {
				targetKW = &target
			}
		}
		sum += reduction
		if t.Before(c.ValidUntil) || applied > 0 {
			kept = append(kept, c)
		}
	}
	if len(kept) > 0 {
		clear(items[len(kept):])
		f.curtail[id] = kept
	} else {
		delete(f.curtail, id)
	}
	out := math.Max(availableKW-sum, 0)
	if availableKW >= 0 {
		out = math.Min(out, availableKW)
	}
	f.lastMetrics[id] = plantMetrics{availableKW: availableKW, outputKW: out, curtailKW: sum, sampledAt: t, targetKW: targetKW}
	return out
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
