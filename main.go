// Command solarsim streams real solar plant EventBatch telemetry (Profile="solar", zstd+protobuf)
// to JAMMY ingest endpoints for realistic load and compression testing.
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	_ "embed"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	pb "github.com/cloud4-final/jammy-solarsim/pb/jammyv1"
	"github.com/klauspost/compress/zstd"
	"google.golang.org/protobuf/proto"
)

//go:embed data/plant1_solar.csv
var embeddedCSV []byte

type reading struct {
	inverterIdx   int
	powerKw       float64
	irradianceWm2 float64
	temperatureC  float64
	status        pb.Status
}

type config struct {
	mode           string
	compress       string
	targets        []string
	csvPath        string
	wireMBs        float64
	plants         int
	interval       time.Duration
	duration       time.Duration
	warmup         time.Duration
	grace          time.Duration
	eventsPerBatch int
	assets         int
	assetPrefix    string
	maxInFlight    int
	dryRun         bool
	dryRunBatches  int
}

type sample struct {
	durationMS float64
	status     int
	rawBytes   int
	wireBytes  int
	accepted   int
	rejected   int
	duplicate  bool
}

type summary struct {
	Mode              string             `json:"mode"`
	DatasetRows       int                `json:"dataset_rows"`
	Targets           []string           `json:"targets"`
	RequestsSent      int64              `json:"requests_sent"`
	Statuses          map[int]int64      `json:"requests_by_status"`
	AcceptedEvents    int64              `json:"accepted_events"`
	RejectedEvents    int64              `json:"rejected_events"`
	RawBytes          int64              `json:"raw_bytes"`
	WireBytes         int64              `json:"wire_bytes"`
	CompressionPct    float64            `json:"zstd_savings_pct"`
	AchievedWireMBs   float64            `json:"achieved_wire_mb_s"`
	AchievedRawMBs    float64            `json:"achieved_raw_mb_s"`
	P50MS             float64            `json:"p50_ms"`
	P95MS             float64            `json:"p95_ms"`
	P99MS             float64            `json:"p99_ms"`
	MaxMS             float64            `json:"max_ms"`
	NotSent           int64              `json:"not_sent"`
	ElapsedS          float64            `json:"elapsed_s"`
	PerTargetAchieved map[string]float64 `json:"per_target_wire_mb_s,omitempty"`
}

func loadReadings(csvPath string) ([]reading, error) {
	var r io.Reader
	if csvPath == "" {
		r = bytes.NewReader(embeddedCSV)
	} else {
		f, err := os.Open(csvPath)
		if err != nil {
			return nil, err
		}
		defer f.Close()
		r = f
	}
	cr := csv.NewReader(r)
	header, err := cr.Read()
	if err != nil {
		return nil, fmt.Errorf("read csv header: %w", err)
	}
	if len(header) < 5 {
		return nil, fmt.Errorf("expected >= 5 columns, got %d", len(header))
	}
	out := make([]reading, 0, 70000)
	for {
		rec, err := cr.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("read csv row: %w", err)
		}
		idx, err := strconv.Atoi(strings.TrimSpace(rec[0]))
		if err != nil {
			return nil, err
		}
		pwr, err := strconv.ParseFloat(strings.TrimSpace(rec[1]), 64)
		if err != nil {
			return nil, err
		}
		irr, err := strconv.ParseFloat(strings.TrimSpace(rec[2]), 64)
		if err != nil {
			return nil, err
		}
		temp, err := strconv.ParseFloat(strings.TrimSpace(rec[3]), 64)
		if err != nil {
			return nil, err
		}
		stNum, err := strconv.Atoi(strings.TrimSpace(rec[4]))
		if err != nil {
			return nil, err
		}
		st := pb.Status(stNum)
		if st == pb.Status_STATUS_UNSPECIFIED {
			if pwr == 0 && irr == 0 {
				st = pb.Status_STATUS_OFFLINE
			} else {
				st = pb.Status_STATUS_OK
			}
		} else if st < pb.Status_STATUS_OK || st > pb.Status_STATUS_OFFLINE {
			st = pb.Status_STATUS_DEGRADED
		}
		out = append(out, reading{
			inverterIdx:   idx,
			powerKw:       clamp(pwr, 0, 100000),
			irradianceWm2: clamp(irr, 0, 1500),
			temperatureC:  clamp(temp, -40, 90),
			status:        st,
		})
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("empty solar dataset")
	}
	return out, nil
}

func clamp(v, lo, hi float64) float64 {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

type batchEncoder struct {
	readings    []reading
	cursor      int
	nonce       string
	targetID    int
	seq         uint64
	assets      int
	assetPrefix string
	compress    string
	marshal     proto.MarshalOptions
	zw          *zstd.Encoder
	rawScratch  []byte
}

func newBatchEncoder(readings []reading, nonce string, targetID int, cfg config) (*batchEncoder, error) {
	var zw *zstd.Encoder
	if cfg.compress == "zstd" {
		var err error
		zw, err = zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
		if err != nil {
			return nil, err
		}
	}
	return &batchEncoder{
		readings:    readings,
		cursor:      (targetID * 1009) % len(readings),
		nonce:       nonce,
		targetID:    targetID,
		assets:      cfg.assets,
		assetPrefix: cfg.assetPrefix,
		compress:    cfg.compress,
		marshal:     proto.MarshalOptions{Deterministic: true},
		zw:          zw,
	}, nil
}

func (e *batchEncoder) Close() error {
	if e.zw != nil {
		return e.zw.Close()
	}
	return nil
}

func (e *batchEncoder) nextBatch(events int, now time.Time) (batchID string, rawBytes int, wire []byte, err error) {
	e.seq++
	batchID = fmt.Sprintf("solarsim-%s-t%d-%06d", e.nonce, e.targetID, e.seq)
	eb := &pb.EventBatch{
		BatchId:    batchID,
		ProducerId: "solarsim",
		Events:     make([]*pb.Event, 0, events),
	}
	nowMs := now.UTC().UnixMilli()
	for j := range events {
		row := e.readings[e.cursor]
		e.cursor = (e.cursor + 1) % len(e.readings)
		assetNum := (row.inverterIdx*7+j)%e.assets + 1
		asset := fmt.Sprintf("%s-%06d", e.assetPrefix, assetNum)
		sr := &pb.SolarReading{
			AssetId:       asset,
			PowerKw:       row.powerKw,
			IrradianceWm2: row.irradianceWm2,
			TemperatureC:  row.temperatureC,
			Status:        row.status,
		}
		payload, err := e.marshal.Marshal(sr)
		if err != nil {
			return "", 0, nil, err
		}
		eb.Events = append(eb.Events, &pb.Event{
			EventId:         fmt.Sprintf("%s-%05d", batchID, j+1),
			RoutingKey:      asset,
			Profile:         "solar",
			SchemaVersion:   1,
			EventTimeUnixMs: nowMs - int64(j%1000),
			Payload:         payload,
		})
	}
	raw, err := e.marshal.MarshalAppend(e.rawScratch[:0], eb)
	if err != nil {
		return "", 0, nil, err
	}
	e.rawScratch = raw
	if e.zw != nil {
		wire = e.zw.EncodeAll(raw, nil)
	} else {
		wire = append([]byte(nil), raw...)
	}
	return batchID, len(raw), wire, nil
}

func newBatchRequest(ctx context.Context, baseURL, compress string, wire []byte) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/v1/batches", bytes.NewReader(wire))
	if err != nil {
		return nil, err
	}
	req.GetBody = nil
	req.Header.Set("Content-Type", "application/x-protobuf")
	if compress == "zstd" {
		req.Header.Set("Content-Encoding", "zstd")
	}
	return req, nil
}

func sendBatch(ctx context.Context, client *http.Client, baseURL, batchID, compress string, rawLen int, wire []byte) sample {
	started := time.Now()
	s := sample{rawBytes: rawLen, wireBytes: len(wire)}
	req, err := newBatchRequest(ctx, baseURL, compress, wire)
	if err != nil {
		s.durationMS = float64(time.Since(started)) / float64(time.Millisecond)
		return s
	}
	resp, err := client.Do(req)
	s.durationMS = float64(time.Since(started)) / float64(time.Millisecond)
	if err != nil {
		return s
	}
	defer resp.Body.Close()
	s.status = resp.StatusCode
	if resp.StatusCode == http.StatusAccepted {
		var receipt struct {
			BatchID   string `json:"batch_id"`
			Accepted  int    `json:"accepted"`
			Rejected  int    `json:"rejected"`
			Duplicate bool   `json:"duplicate"`
		}
		if json.NewDecoder(resp.Body).Decode(&receipt) == nil && receipt.BatchID == batchID {
			s.accepted = receipt.Accepted
			s.rejected = receipt.Rejected
			s.duplicate = receipt.Duplicate
		}
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	return s
}

func runDry(readings []reading, cfg config) (*summary, error) {
	nonce := randHex(4)
	enc, err := newBatchEncoder(readings, nonce, 0, cfg)
	if err != nil {
		return nil, err
	}
	defer enc.Close()
	var totalRaw, totalWire int64
	now := time.Now()
	for range cfg.dryRunBatches {
		_, rawLen, wire, err := enc.nextBatch(cfg.eventsPerBatch, now)
		if err != nil {
			return nil, err
		}
		totalRaw += int64(rawLen)
		totalWire += int64(len(wire))
	}
	pct := 0.0
	if totalRaw > 0 {
		pct = 100.0 * (1.0 - float64(totalWire)/float64(totalRaw))
	}
	return &summary{
		Mode:           cfg.mode + "-dry-run",
		DatasetRows:    len(readings),
		RequestsSent:   int64(cfg.dryRunBatches),
		AcceptedEvents: int64(cfg.dryRunBatches) * int64(cfg.eventsPerBatch),
		RawBytes:       totalRaw,
		WireBytes:      totalWire,
		CompressionPct: math.Round(pct*100) / 100,
	}, nil
}

type encodedBatch struct {
	batchID string
	rawLen  int
	wire    []byte
}

func startProducerPool(ctx context.Context, readings []reading, nonce string, targetID, evPerBatch int, cfg config) (<-chan encodedBatch, func()) {
	ch := make(chan encodedBatch, 128)
	prodCtx, cancel := context.WithCancel(ctx)
	var pwg sync.WaitGroup
	nWorkers := max(2, runtime.GOMAXPROCS(0))
	for w := range nWorkers {
		pwg.Add(1)
		go func(workerID int) {
			defer pwg.Done()
			enc, err := newBatchEncoder(readings, fmt.Sprintf("%s-w%d", nonce, workerID), targetID, cfg)
			if err != nil {
				return
			}
			defer enc.Close()
			for prodCtx.Err() == nil {
				bid, rLen, wBytes, err := enc.nextBatch(evPerBatch, time.Now())
				if err != nil {
					return
				}
				select {
				case ch <- encodedBatch{bid, rLen, wBytes}:
				case <-prodCtx.Done():
					return
				}
			}
		}(w)
	}
	stop := func() {
		cancel()
		pwg.Wait()
	}
	return ch, stop
}

func runLive(ctx context.Context, readings []reading, cfg config) (*summary, error) {
	nonce := randHex(4)
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConnsPerHost = cfg.maxInFlight
	tr.MaxIdleConns = cfg.maxInFlight * len(cfg.targets)
	defer tr.CloseIdleConnections()
	client := &http.Client{
		Transport: tr,
		Timeout:   30 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	var mu sync.Mutex
	samples := make([]sample, 0, 4096)
	statuses := make(map[int]int64)
	perTargetWire := make(map[string]int64)
	var rawTotal, wireTotal, accTotal, rejTotal, notSent atomic.Int64

	type targetPlan struct {
		url      string
		step     time.Duration
		ch       <-chan encodedBatch
		stopProd func()
	}
	var plans []targetPlan
	for ti, tgt := range cfg.targets {
		enc, err := newBatchEncoder(readings, nonce+"p", ti, cfg)
		if err != nil {
			return nil, err
		}
		_, _, probeWire, err := enc.nextBatch(cfg.eventsPerBatch, time.Now())
		enc.Close()
		if err != nil {
			return nil, err
		}
		var step time.Duration
		batchSize := cfg.eventsPerBatch
		if cfg.mode == "rate" {
			step = time.Duration(float64(len(probeWire)) / (cfg.wireMBs * 1e6) * float64(time.Second))
		} else {
			batchesPerTick := max(1, (cfg.plants+len(cfg.targets)-1)/len(cfg.targets))
			if batchesPerTick > cfg.eventsPerBatch {
				nCalls := max(1, (batchesPerTick+cfg.eventsPerBatch-1)/cfg.eventsPerBatch)
				step = cfg.interval / time.Duration(nCalls)
			} else {
				batchSize = batchesPerTick
				step = cfg.interval
			}
		}
		if step < 100*time.Microsecond {
			step = 100 * time.Microsecond
		}
		ch, stopProd := startProducerPool(ctx, readings, nonce, ti, batchSize, cfg)
		plans = append(plans, targetPlan{url: tgt, step: step, ch: ch, stopProd: stopProd})
	}
	defer func() {
		for _, p := range plans {
			p.stopProd()
		}
	}()

	// Pre-warm encoder queues before starting the measurement clock.
	for _, p := range plans {
		for len(p.ch) < 16 {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			time.Sleep(5 * time.Millisecond)
		}
	}

	startAt := time.Now()
	measureStart := startAt.Add(cfg.warmup)
	endAt := measureStart.Add(cfg.duration)

	var wg sync.WaitGroup
	for _, plan := range plans {
		wg.Add(1)
		go func(p targetPlan) {
			defer wg.Done()
			defer p.stopProd()
			slots := make(chan struct{}, cfg.maxInFlight)
			var reqWG sync.WaitGroup
			reqCtx, cancelReq := context.WithDeadline(ctx, endAt.Add(cfg.grace))
			defer cancelReq()

			timer := time.NewTimer(0)
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			defer timer.Stop()

			for at := startAt; at.Before(endAt); at = at.Add(p.step) {
				if wait := time.Until(at); wait > 0 {
					timer.Reset(wait)
					select {
					case <-ctx.Done():
						reqWG.Wait()
						return
					case <-timer.C:
					}
				}
				now := time.Now()
				if !now.Before(endAt) {
					break
				}
				var item encodedBatch
				select {
				case item = <-p.ch:
				default:
					if !now.Before(measureStart) {
						notSent.Add(1)
					}
					continue
				}
				select {
				case slots <- struct{}{}:
					recordStats := !now.Before(measureStart)
					reqWG.Add(1)
					go func(it encodedBatch) {
						defer func() {
							<-slots
							reqWG.Done()
						}()
						s := sendBatch(reqCtx, client, p.url, it.batchID, cfg.compress, it.rawLen, it.wire)
						if !recordStats {
							return
						}
						rawTotal.Add(int64(s.rawBytes))
						wireTotal.Add(int64(s.wireBytes))
						accTotal.Add(int64(s.accepted))
						rejTotal.Add(int64(s.rejected))
						mu.Lock()
						samples = append(samples, s)
						statuses[s.status]++
						perTargetWire[p.url] += int64(s.wireBytes)
						mu.Unlock()
					}(item)
				default:
					if !now.Before(measureStart) {
						notSent.Add(1)
					}
				}
			}
			reqWG.Wait()
		}(plan)
	}
	wg.Wait()

	durS := cfg.duration.Seconds()
	lats := make([]float64, len(samples))
	for i, s := range samples {
		lats[i] = s.durationMS
	}
	slices.Sort(lats)
	pctAt := func(p float64) float64 {
		if len(lats) == 0 {
			return 0
		}
		idx := min(len(lats)-1, int(math.Ceil(float64(len(lats))*p))-1)
		if idx < 0 {
			idx = 0
		}
		return math.Round(lats[idx]*100) / 100
	}
	maxL := 0.0
	if len(lats) > 0 {
		maxL = math.Round(lats[len(lats)-1]*100) / 100
	}
	rawSum, wireSum := rawTotal.Load(), wireTotal.Load()
	compPct := 0.0
	if rawSum > 0 {
		compPct = math.Round(100.0*(1.0-float64(wireSum)/float64(rawSum))*100) / 100
	}
	perT := make(map[string]float64, len(perTargetWire))
	for k, v := range perTargetWire {
		perT[k] = math.Round(float64(v)/durS/1e6*1000) / 1000
	}
	return &summary{
		Mode:              cfg.mode,
		DatasetRows:       len(readings),
		Targets:           cfg.targets,
		RequestsSent:      int64(len(samples)),
		Statuses:          statuses,
		AcceptedEvents:    accTotal.Load(),
		RejectedEvents:    rejTotal.Load(),
		RawBytes:          rawSum,
		WireBytes:         wireSum,
		CompressionPct:    compPct,
		AchievedWireMBs:   math.Round(float64(wireSum)/durS/1e6*1000) / 1000,
		AchievedRawMBs:    math.Round(float64(rawSum)/durS/1e6*1000) / 1000,
		P50MS:             pctAt(0.50),
		P95MS:             pctAt(0.95),
		P99MS:             pctAt(0.99),
		MaxMS:             maxL,
		NotSent:           notSent.Load(),
		ElapsedS:          math.Round(durS*100) / 100,
		PerTargetAchieved: perT,
	}, nil
}

func randHex(nBytes int) string {
	b := make([]byte, nBytes)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func parseTargets(raw string) ([]string, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	var out []string
	seen := make(map[string]bool)
	for item := range strings.SplitSeq(raw, ",") {
		addr := strings.TrimRight(strings.TrimSpace(item), "/")
		u, err := url.Parse(addr)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || seen[addr] {
			return nil, fmt.Errorf("invalid or duplicate target URL at position %d", len(out)+1)
		}
		seen[addr] = true
		out = append(out, addr)
	}
	return out, nil
}

func parseEnvFlags(fs *flag.FlagSet, args []string) error {
	if err := fs.Parse(args); err != nil {
		return err
	}
	explicit := map[string]bool{}
	fs.Visit(func(fl *flag.Flag) { explicit[fl.Name] = true })
	setFromEnv := func(name string) error {
		if explicit[name] {
			return nil
		}
		key := "SOLARSIM_" + strings.ToUpper(strings.ReplaceAll(name, "-", "_"))
		if value, ok := os.LookupEnv(key); ok {
			if err := fs.Set(name, value); err != nil {
				return fmt.Errorf("invalid value for %s", key)
			}
		}
		return nil
	}

	fleetMode := false
	if mode := fs.Lookup("mode"); mode != nil {
		if err := setFromEnv(mode.Name); err != nil {
			return err
		}
		fleetMode = mode.Value.String() == "fleet"
	}
	var envErr error
	fs.VisitAll(func(fl *flag.Flag) {
		if fl.Name == "mode" || envErr != nil {
			return
		}
		if !fleetMode {
			switch fl.Name {
			case "plant-ids", "listen", "commands", "fallback-targets",
				"send-timeout", "failover-after", "probe-interval", "state-file":
				return
			}
		}
		envErr = setFromEnv(fl.Name)
	})
	return envErr
}

func main() {
	var cfg config
	var targetCSV string
	flag.StringVar(&cfg.mode, "mode", "rate", "simulation mode: rate or plant")
	flag.StringVar(&cfg.compress, "compress", "none", "HTTP body encoding: none (raw protobuf) or zstd")
	flag.StringVar(&targetCSV, "targets", "", "comma-separated ingest base URLs (required unless -dry-run)")
	flag.StringVar(&cfg.csvPath, "csv", "", "optional external solar CSV path (default: embedded real Plant_1 dataset)")
	flag.Float64Var(&cfg.wireMBs, "wire-mb-s", 10.0, "target compressed MB/s per target (rate mode)")
	flag.IntVar(&cfg.plants, "plants", 5000, "simulated solar inverters per interval (plant mode)")
	flag.DurationVar(&cfg.interval, "interval", time.Second, "telemetry emission interval (plant mode)")
	flag.DurationVar(&cfg.warmup, "warmup", 5*time.Second, "warmup duration")
	flag.DurationVar(&cfg.duration, "duration", 30*time.Second, "measurement duration")
	flag.DurationVar(&cfg.grace, "grace", 15*time.Second, "grace period for in-flight HTTP requests")
	flag.IntVar(&cfg.eventsPerBatch, "events-per-batch", 1000, "events per EventBatch (1..10000)")
	flag.IntVar(&cfg.assets, "assets", 22, "number of distinct asset IDs")
	flag.StringVar(&cfg.assetPrefix, "asset-prefix", "solar", "routing_key/asset_id prefix (<prefix>-000001..)")
	flag.IntVar(&cfg.maxInFlight, "max-in-flight", 64, "max concurrent requests per target")
	flag.BoolVar(&cfg.dryRun, "dry-run", false, "generate batches locally and print zstd compression stats without HTTP")
	flag.IntVar(&cfg.dryRunBatches, "dry-run-batches", 50, "number of batches for -dry-run")
	var plantIDsRaw, fallbackCSV string
	var fleetCfg fleetConfig
	flag.StringVar(&plantIDsRaw, "plant-ids", "plant-test-01,plant-test-02,plant-test-03", "comma-separated plant IDs (fleet mode)")
	flag.StringVar(&fleetCfg.listen, "listen", ":8080", "comma-separated command/metrics listen addresses (fleet mode)")
	flag.BoolVar(&fleetCfg.commands, "commands", true, "serve POST /v1/commands (fleet mode)")
	flag.StringVar(&fallbackCSV, "fallback-targets", "", "comma-separated fallback ingest base URLs (fleet mode)")
	flag.DurationVar(&fleetCfg.sendTimeout, "send-timeout", 3*time.Second, "per-target request timeout (fleet mode)")
	flag.IntVar(&fleetCfg.failoverAfter, "failover-after", 3, "consecutive failed sends required for every primary URL before failover")
	flag.DurationVar(&fleetCfg.probeInterval, "probe-interval", 15*time.Second, "primary probe interval while on fallback")
	flag.StringVar(&fleetCfg.stateFile, "state-file", "", "persistent command state path (fleet mode)")
	if err := parseEnvFlags(flag.CommandLine, os.Args[1:]); err != nil {
		log.Fatal(err)
	}
	intervalSet := false
	flag.Visit(func(fl *flag.Flag) {
		if fl.Name == "interval" {
			intervalSet = true
		}
	})

	if cfg.mode != "rate" && cfg.mode != "plant" && cfg.mode != "fleet" {
		log.Fatalf("invalid -mode %q: want rate, plant or fleet", cfg.mode)
	}
	if cfg.mode == "fleet" && cfg.dryRun {
		fmt.Fprintln(os.Stderr, "-dry-run is not supported with -mode fleet")
		os.Exit(2)
	}
	if cfg.compress != "none" && cfg.compress != "zstd" {
		log.Fatalf("invalid -compress %q: want none or zstd", cfg.compress)
	}
	if cfg.eventsPerBatch < 1 || cfg.eventsPerBatch > 10000 || cfg.assets < 1 {
		log.Fatal("-events-per-batch must be in 1..10000 and -assets >= 1")
	}
	tgts, err := parseTargets(targetCSV)
	if err != nil {
		log.Fatal(err)
	}
	if !cfg.dryRun && len(tgts) == 0 {
		log.Fatal("-targets is required unless -dry-run is set")
	}
	cfg.targets = tgts

	readings, err := loadReadings(cfg.csvPath)
	if err != nil {
		log.Fatal(err)
	}
	if cfg.mode == "fleet" {
		ids, err := parseIDs(plantIDsRaw)
		if err != nil {
			log.Fatal(err)
		}
		if !intervalSet {
			cfg.interval = 5 * time.Second
		}
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		fleetCfg.fallback, err = parseTargets(fallbackCSV)
		if err != nil {
			log.Fatal(err)
		}
		if cfg.interval <= 0 || cfg.interval > time.Duration(math.MaxInt64/3) || fleetCfg.sendTimeout <= 0 || fleetCfg.failoverAfter < 1 || fleetCfg.probeInterval <= 0 {
			log.Fatal("fleet requires positive -interval, -send-timeout, -failover-after and -probe-interval")
		}
		fleetCfg.ids, fleetCfg.targets, fleetCfg.interval = ids, cfg.targets, cfg.interval
		err = runFleet(ctx, fleetCfg, readings)
		stop()
		if err != nil {
			log.Fatal(err)
		}
		return
	}
	var sum *summary
	if cfg.dryRun {
		sum, err = runDry(readings, cfg)
	} else {
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		sum, err = runLive(ctx, readings, cfg)
	}
	if err != nil {
		log.Fatal(err)
	}
	out, err := json.MarshalIndent(sum, "", "  ")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(string(out))
}
