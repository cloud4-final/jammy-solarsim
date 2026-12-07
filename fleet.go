package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	pb "github.com/cloud4-final/jammy-solarsim/pb/jammyv1"
	"google.golang.org/protobuf/proto"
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

type fleetConfig struct {
	ids           []string
	targets       []string
	listen        string
	interval      time.Duration
	commands      bool
	fallback      []string
	sendTimeout   time.Duration
	failoverAfter int
	probeInterval time.Duration
	stateFile     string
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
	if confirmed.ID != c.CommandID && !cached.ReplayUntil.After(f.now()) {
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

// powerKW sums active reductions and clamps at 0.
func (f *fleet) powerKW(id string, baseKW float64) float64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	now := f.now()
	var sum float64
	for _, c := range f.curtail[id] {
		if c.Until.After(now) {
			sum += c.KW
		}
	}
	return math.Max(baseKW-sum, 0)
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

func parseIDs(raw string) ([]string, error) {
	var out []string
	seen := map[string]bool{}
	for _, item := range strings.Split(raw, ",") {
		id := strings.TrimSpace(item)
		if id == "" || seen[id] {
			return nil, fmt.Errorf("invalid -plant-ids %q: empty or duplicate id", raw)
		}
		seen[id] = true
		out = append(out, id)
	}
	return out, nil
}

func buildFleetBatch(f *fleet, readings []reading, ids []string, nonce string, seq uint64) (*pb.EventBatch, error) {
	batchID := fmt.Sprintf("solarsim-%s-fleet-%06d", nonce, seq)
	nowMs := f.now().UTC().UnixMilli()
	eb := &pb.EventBatch{BatchId: batchID, ProducerId: "solarsim", Events: make([]*pb.Event, 0, len(ids))}
	for i, id := range ids {
		var rows []reading
		for _, r := range readings {
			if r.inverterIdx == i {
				rows = append(rows, r)
			}
		}
		if len(rows) == 0 {
			return nil, fmt.Errorf("no CSV rows for inverter_idx %d (plant %s)", i, id)
		}
		row := rows[int(seq)%len(rows)]
		payload, err := proto.MarshalOptions{Deterministic: true}.Marshal(&pb.SolarReading{
			AssetId: id, PowerKw: f.powerKW(id, row.powerKw), IrradianceWm2: row.irradianceWm2,
			TemperatureC: row.temperatureC, Status: row.status,
		})
		if err != nil {
			return nil, err
		}
		eb.Events = append(eb.Events, &pb.Event{
			EventId: fmt.Sprintf("%s-%05d", batchID, i+1), RoutingKey: id, Profile: "solar",
			SchemaVersion: 1, EventTimeUnixMs: nowMs, Payload: payload,
		})
	}
	return eb, nil
}

func listenFleet(raw string) ([]net.Listener, error) {
	var listeners []net.Listener
	for _, address := range strings.Split(raw, ",") {
		address = strings.TrimSpace(address)
		var ln net.Listener
		var err error
		if address == "" {
			err = fmt.Errorf("empty -listen address")
		} else {
			ln, err = net.Listen("tcp", address)
		}
		if err != nil {
			for _, opened := range listeners {
				_ = opened.Close()
			}
			return nil, err
		}
		listeners = append(listeners, ln)
	}
	return listeners, nil
}

func runFleet(ctx context.Context, cfg fleetConfig, readings []reading) error {
	if err := validateFleetTargets(cfg); err != nil {
		return err
	}
	f := newFleet(cfg.ids, time.Now)
	f.loadState(cfg.stateFile)
	f.sender = newFleetSender(cfg, f.now)
	listeners, err := listenFleet(cfg.listen)
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: newFleetMux(f, cfg.commands), ReadHeaderTimeout: 5 * time.Second}
	serveErr := make(chan error, len(listeners))
	for _, ln := range listeners {
		go func() { serveErr <- srv.Serve(ln) }()
	}
	defer func() {
		for _, ln := range listeners {
			_ = ln.Close()
		}
	}()
	defer func() {
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(sctx)
	}()
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	sendCtx, cancelSends := context.WithCancel(ctx)
	defer func() {
		cancelSends()
		f.sender.work.Wait()
		client.CloseIdleConnections()
	}()
	nonce := randHex(4)
	var seq uint64
	tick := time.NewTicker(cfg.interval)
	defer tick.Stop()
	var probes <-chan time.Time
	if len(cfg.fallback) > 0 {
		probeTicker := time.NewTicker(cfg.probeInterval)
		defer probeTicker.Stop()
		probes = probeTicker.C
	}
	emit := func(dispatch func(context.Context, func(context.Context, string) int)) error {
		seq++
		batch, err := buildFleetBatch(f, readings, cfg.ids, nonce, seq)
		if err != nil {
			return err
		}
		raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(batch)
		if err != nil {
			return err
		}
		dispatch(sendCtx, func(ctx context.Context, target string) int {
			return sendBatch(ctx, client, target, batch.BatchId, "none", len(raw), raw).status
		})
		return nil
	}
	if err := emit(f.sender.tick); err != nil {
		return err
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case err := <-serveErr:
			return err
		case <-tick.C:
			if err := emit(f.sender.tick); err != nil {
				return err
			}
		case <-probes:
			if f.sender.activeSet() == "fallback" {
				if err := emit(f.sender.probe); err != nil {
					return err
				}
			}
		}
	}
}
