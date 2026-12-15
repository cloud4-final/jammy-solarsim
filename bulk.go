package main

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	pb "github.com/cloud4-final/jammy-solarsim/pb/jammyv1"
	"github.com/klauspost/compress/zstd"
	"google.golang.org/protobuf/proto"
)

const (
	embeddedDatasetRowCapacity     = 70000
	maxReadingPowerKW              = 100000
	maxSynthBlobBytes              = 65536
	maxEventsPerBatch              = 10000
	synthLargeBatchBudgetBytes     = 15 << 20
	synthLargeEventOverheadBytes   = 256
	maxSynthSmallSolarPaddingBytes = 256
	maxIngestRawBatchBytes         = 64 << 20
	maxIngestWireBatchBytes        = 16 << 20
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
	rawMBs         float64
	eventsS        float64
	profile        string
	producerID     string
	synthBlobBytes int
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

	batchAttemptsJSONL string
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
	AchievedEventsS   float64            `json:"achieved_events_s"`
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
	out := make([]reading, 0, embeddedDatasetRowCapacity)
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
			powerKw:       clamp(pwr, 0, maxReadingPowerKW),
			irradianceWm2: clamp(irr, 0, maxIrradianceWm2),
			temperatureC:  clamp(temp, minTemperatureC, maxTemperatureC),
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

func validateBulk(cfg *config, set map[string]bool) error {
	if cfg.mode == "rate" {
		n := 0
		for _, name := range []string{"wire-mb-s", "raw-mb-s", "events-s"} {
			if set[name] {
				n++
			}
		}
		if n != 1 {
			return fmt.Errorf("rate mode requires exactly one of -wire-mb-s, -raw-mb-s or -events-s")
		}
		rate := cfg.volumeRate()
		if rate <= 0 || math.IsNaN(rate) || math.IsInf(rate, 0) {
			return fmt.Errorf("volume rate must be finite and positive")
		}
	}
	switch cfg.profile {
	case "solar", "synth-small", "synth-large":
	default:
		return fmt.Errorf("invalid -profile %q: want solar, synth-small or synth-large", cfg.profile)
	}
	if set["synth-blob-bytes"] && cfg.profile != "synth-large" {
		return fmt.Errorf("-synth-blob-bytes requires -profile synth-large")
	}
	if cfg.synthBlobBytes < 1 || cfg.synthBlobBytes > maxSynthBlobBytes {
		return fmt.Errorf("-synth-blob-bytes must be in 1..%d", maxSynthBlobBytes)
	}
	if cfg.eventsPerBatch < 1 || cfg.eventsPerBatch > maxEventsPerBatch || cfg.assets < 1 || cfg.plants < 1 ||
		cfg.maxInFlight < 1 || cfg.dryRunBatches < 1 || cfg.interval <= 0 ||
		cfg.duration < 0 || cfg.warmup < 0 || cfg.grace < 0 || strings.TrimSpace(cfg.assetPrefix) == "" {
		return fmt.Errorf("bulk requires 1..%d events per batch, positive counts and interval, nonnegative durations and a nonempty asset prefix", maxEventsPerBatch)
	}
	return nil
}

func (cfg config) volumeRate() float64 {
	switch {
	case cfg.wireMBs != 0:
		return cfg.wireMBs * 1e6
	case cfg.rawMBs != 0:
		return cfg.rawMBs * 1e6
	default:
		return cfg.eventsS
	}
}

func (cfg config) batchSize() int {
	if cfg.profile == "synth-large" {
		// Leave space for the envelope and zstd overhead inside the 16 MiB wire limit.
		return max(1, min(cfg.eventsPerBatch, synthLargeBatchBudgetBytes/(cfg.synthBlobBytes+len(cfg.assetPrefix)+len(cfg.producerID)+synthLargeEventOverheadBytes)))
	}
	return cfg.eventsPerBatch
}

func (r reading) solar(asset string) *pb.SolarReading {
	return &pb.SolarReading{
		AssetId: asset, PowerKw: r.powerKw, IrradianceWm2: r.irradianceWm2,
		TemperatureC: r.temperatureC, Status: r.status,
	}
}

type readingSeries struct {
	rows    []reading
	encoded []byte
	offsets []int
}

type bulkSource struct {
	all    readingSeries
	plants []readingSeries
}

func newBulkSource(rows []reading, cfg config) (bulkSource, error) {
	src := bulkSource{all: readingSeries{rows: rows}}
	if cfg.mode == "plant" {
		inverters := make(map[int]int)
		for _, row := range rows {
			idx, found := inverters[row.inverterIdx]
			if !found {
				idx = len(src.plants)
				inverters[row.inverterIdx] = idx
				src.plants = append(src.plants, readingSeries{})
			}
			src.plants[idx].rows = append(src.plants[idx].rows, row)
		}
	}
	if cfg.profile != "synth-large" {
		return src, nil
	}
	marshal := func(series *readingSeries) error {
		for _, row := range series.rows {
			series.offsets = append(series.offsets, len(series.encoded))
			var err error
			series.encoded, err = proto.MarshalOptions{}.MarshalAppend(series.encoded, row.solar("inverter-"+strconv.Itoa(row.inverterIdx)))
			if err != nil {
				return err
			}
		}
		return nil
	}
	if cfg.mode == "plant" {
		for i := range src.plants {
			if err := marshal(&src.plants[i]); err != nil {
				return src, err
			}
		}
		return src, nil
	}
	err := marshal(&src.all)
	return src, err
}

type bulkTicket struct {
	events     int
	firstPlant int
	plantTick  int
	measure    bool
	estimated  time.Duration
}

type batchEncoder struct {
	source      bulkSource
	cfg         config
	cursor      int
	idPrefix    string
	seq         uint64
	zw          *zstd.Encoder
	rawScratch  []byte
	wireScratch []byte
}

func newBatchEncoder(src bulkSource, nonce string, targetID, workerID int, cfg config) (*batchEncoder, error) {
	var zw *zstd.Encoder
	if cfg.compress == "zstd" {
		var err error
		zw, err = zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithEncoderLevel(zstd.SpeedFastest))
		if err != nil {
			return nil, err
		}
	}
	n := len(src.all.rows)
	return &batchEncoder{
		source: src, cfg: cfg, zw: zw,
		cursor:   (targetID*1009 + workerID*n/cfg.maxInFlight) % n,
		idPrefix: fmt.Sprintf("%s-%s-t%d-w%d", cfg.producerID, nonce, targetID, workerID),
	}, nil
}

func (e *batchEncoder) Close() error {
	if e.zw != nil {
		return e.zw.Close()
	}
	return nil
}

func (e *batchEncoder) nextBatch(ticket bulkTicket, now time.Time) (batchID string, rawBytes int, wire []byte, err error) {
	e.seq++
	batchID = fmt.Sprintf("%s-%06d", e.idPrefix, e.seq)
	eb := &pb.EventBatch{
		BatchId: batchID, ProducerId: e.cfg.producerID,
		Events: make([]*pb.Event, 0, ticket.events),
	}
	nowMs := now.UnixMilli()
	for j := range ticket.events {
		var series readingSeries
		var rowIndex int
		var asset string
		if e.cfg.mode == "plant" {
			plant := ticket.firstPlant + j
			series = e.source.plants[plant%len(e.source.plants)]
			rowIndex = (plant + ticket.plantTick) % len(series.rows)
			asset = e.cfg.assetPrefix + "-" + strconv.Itoa(plant+1)
		} else {
			series = e.source.all
			rowIndex = e.cursor
			e.cursor = (e.cursor + 1) % len(series.rows)
			assetNum := (series.rows[rowIndex].inverterIdx*7 + j) % e.cfg.assets
			if assetNum < 0 {
				assetNum += e.cfg.assets
			}
			asset = e.cfg.assetPrefix + "-" + paddedNumber(assetNum+1, 6)
		}
		payload, err := e.payload(series, rowIndex, asset)
		if err != nil {
			return "", 0, nil, err
		}
		eb.Events = append(eb.Events, &pb.Event{
			EventId: batchID + "-" + paddedNumber(j+1, 5), RoutingKey: asset,
			Profile: e.cfg.profile, SchemaVersion: 1, EventTimeUnixMs: nowMs, Payload: payload,
		})
	}
	raw, err := proto.MarshalOptions{}.MarshalAppend(e.rawScratch[:0], eb)
	if err != nil {
		return "", 0, nil, err
	}
	e.rawScratch = raw
	wire = raw
	if e.zw != nil {
		e.wireScratch = e.zw.EncodeAll(raw, e.wireScratch[:0])
		wire = e.wireScratch
	}
	if len(raw) > maxIngestRawBatchBytes || len(wire) > maxIngestWireBatchBytes {
		return "", 0, nil, fmt.Errorf("batch exceeds ingest size limits, reduce -events-per-batch")
	}
	return batchID, len(raw), wire, nil
}

func paddedNumber(n, width int) string {
	digits := strconv.Itoa(n)
	return "000000"[:max(0, width-len(digits))] + digits
}

func (e *batchEncoder) payload(series readingSeries, rowIndex int, asset string) ([]byte, error) {
	row := series.rows[rowIndex]
	if e.cfg.profile == "synth-large" {
		blob := make([]byte, 0, e.cfg.synthBlobBytes)
		start := series.offsets[rowIndex]
		for len(blob) < cap(blob) {
			n := min(cap(blob)-len(blob), len(series.encoded)-start)
			blob = append(blob, series.encoded[start:start+n]...)
			start = 0
		}
		return proto.Marshal(&pb.SynthLarge{Value: row.powerKw, Blob: blob})
	}
	solar, err := proto.Marshal(row.solar(asset))
	if err != nil || e.cfg.profile == "solar" {
		return solar, err
	}
	if len(solar) > maxSynthSmallSolarPaddingBytes {
		return nil, fmt.Errorf("solar row exceeds %d bytes, reduce -asset-prefix length", maxSynthSmallSolarPaddingBytes)
	}
	return proto.Marshal(&pb.SynthSmall{Value: row.powerKw, Pad: solar})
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

func sendBatch(ctx context.Context, client *http.Client, baseURL, batchID, compress string, rawLen int, wire []byte, attempt *batchAttempt) sample {
	started := time.Now()
	s := sample{rawBytes: rawLen, wireBytes: len(wire)}
	req, err := newBatchRequest(ctx, baseURL, compress, wire)
	if err != nil {
		s.durationMS = float64(time.Since(started)) / float64(time.Millisecond)
		if attempt != nil {
			attempt.SendStartedAt = started.UTC()
			attempt.TransportFailure = "request_error"
		}
		return s
	}
	if attempt != nil {
		attempt.SendStartedAt = time.Now().UTC()
	}
	resp, err := client.Do(req)
	s.durationMS = float64(time.Since(started)) / float64(time.Millisecond)
	if err != nil {
		if attempt != nil {
			attempt.recordTransportFailure(err)
		}
		return s
	}
	defer resp.Body.Close()
	s.status = resp.StatusCode
	body := io.Reader(resp.Body)
	var tracked *attemptResponseBody
	if attempt != nil {
		attempt.HTTPStatus = resp.StatusCode
		tracked = &attemptResponseBody{Reader: body}
		body = tracked
	}
	if resp.StatusCode == http.StatusAccepted {
		var receipt batchReceipt
		if json.NewDecoder(body).Decode(&receipt) == nil && receipt.BatchID == batchID {
			s.accepted = receipt.Accepted
			s.rejected = receipt.Rejected
			s.duplicate = receipt.Duplicate
			if attempt != nil {
				attempt.Receipt = &receipt
			}
		}
	}
	_, _ = io.Copy(io.Discard, body)
	if tracked != nil && tracked.err != nil {
		attempt.recordTransportFailure(tracked.err)
	}
	return s
}

func runDry(readings []reading, cfg config) (*summary, error) {
	nonce := randHex(4)
	src, err := newBulkSource(readings, cfg)
	if err != nil {
		return nil, err
	}
	enc, err := newBatchEncoder(src, nonce, 0, 0, cfg)
	if err != nil {
		return nil, err
	}
	defer enc.Close()
	var totalRaw, totalWire int64
	var events int64
	now := time.Now()
	plan := targetPlan{plants: cfg.plants}
	for range cfg.dryRunBatches {
		ticket, _ := plan.next(cfg)
		_, rawLen, wire, err := enc.nextBatch(ticket, now)
		if err != nil {
			return nil, err
		}
		totalRaw += int64(rawLen)
		totalWire += int64(len(wire))
		events += int64(ticket.events)
	}
	pct := 0.0
	if totalRaw > 0 {
		pct = 100.0 * (1.0 - float64(totalWire)/float64(totalRaw))
	}
	return &summary{
		Mode:           cfg.mode + "-dry-run",
		DatasetRows:    len(readings),
		RequestsSent:   int64(cfg.dryRunBatches),
		AcceptedEvents: events,
		RawBytes:       totalRaw,
		WireBytes:      totalWire,
		CompressionPct: math.Round(pct*100) / 100,
	}, nil
}

type targetPlan struct {
	url        string
	firstPlant int
	plants     int
	plantSent  int
	plantTick  int
}

func (p *targetPlan) next(cfg config) (bulkTicket, time.Duration) {
	size := cfg.batchSize()
	if cfg.mode == "rate" {
		return bulkTicket{events: size}, 0
	}
	ticket := bulkTicket{
		events: min(size, p.plants-p.plantSent), firstPlant: p.firstPlant + p.plantSent, plantTick: p.plantTick,
	}
	elapsed := func(n int) time.Duration {
		return time.Duration(float64(cfg.interval) * (float64(n) / float64(p.plants)))
	}
	step := elapsed(p.plantSent+ticket.events) - elapsed(p.plantSent)
	p.plantSent += ticket.events
	if p.plantSent == p.plants {
		p.plantSent = 0
		p.plantTick++
	}
	return ticket, max(time.Nanosecond, step)
}

type batchCost struct {
	raw, wire int
	ticket    bulkTicket
}

func (cfg config) rateStep(cost batchCost, events int) time.Duration {
	units := events
	switch {
	case cfg.wireMBs > 0:
		units = cost.wire
	case cfg.rawMBs > 0:
		units = cost.raw
	}
	ns := float64(units) * float64(time.Second) / cfg.volumeRate()
	return time.Duration(min(float64(math.MaxInt64/2), max(1, ns)))
}

type bulkStats struct {
	mu      sync.Mutex
	totals  summary
	perWire map[string]int64
	events  int64
	latency [len(latencyBounds) + 1]int64
}

var latencyBounds = [...]float64{0.1, 0.25, 0.5, 1, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1000, 2000, 5000, 10000, 30000}

func (b *bulkStats) record(target string, s sample, events int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.totals.RequestsSent++
	b.totals.Statuses[s.status]++
	b.totals.AcceptedEvents += int64(s.accepted)
	b.totals.RejectedEvents += int64(s.rejected)
	b.totals.RawBytes += int64(s.rawBytes)
	b.totals.WireBytes += int64(s.wireBytes)
	b.totals.MaxMS = max(b.totals.MaxMS, s.durationMS)
	b.perWire[target] += int64(s.wireBytes)
	b.events += int64(events)
	bucket, _ := slices.BinarySearch(latencyBounds[:], s.durationMS)
	b.latency[bucket]++
}

func (b *bulkStats) skip() {
	b.mu.Lock()
	b.totals.NotSent++
	b.mu.Unlock()
}

func (b *bulkStats) snapshot(elapsed time.Duration) summary {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := b.totals
	out.Statuses = make(map[int]int64, len(b.totals.Statuses))
	for status, count := range b.totals.Statuses {
		out.Statuses[status] = count
	}
	secs := elapsed.Seconds()
	out.ElapsedS = secs
	if secs > 0 {
		out.AchievedRawMBs = float64(out.RawBytes) / secs / 1e6
		out.AchievedWireMBs = float64(out.WireBytes) / secs / 1e6
		out.AchievedEventsS = float64(b.events) / secs
		out.PerTargetAchieved = make(map[string]float64, len(b.perWire))
		for target, n := range b.perWire {
			out.PerTargetAchieved[target] = float64(n) / secs / 1e6
		}
	}
	if out.RawBytes > 0 {
		out.CompressionPct = math.Round(10000*(1-float64(out.WireBytes)/float64(out.RawBytes))) / 100
	}
	pct := func(q float64) float64 {
		if out.RequestsSent == 0 {
			return 0
		}
		rank := int64(math.Ceil(float64(out.RequestsSent) * q))
		for i, bound := range latencyBounds {
			rank -= b.latency[i]
			if rank <= 0 {
				return min(bound, out.MaxMS)
			}
		}
		return out.MaxMS
	}
	out.P50MS, out.P95MS, out.P99MS = pct(.50), pct(.95), pct(.99)
	return out
}

func runLive(ctx context.Context, readings []reading, cfg config) (result *summary, runErr error) {
	src, err := newBulkSource(readings, cfg)
	if err != nil {
		return nil, err
	}
	var attempts *batchAttemptLog
	if cfg.batchAttemptsJSONL != "" {
		attempts, err = openBatchAttemptLog(cfg.batchAttemptsJSONL)
		if err != nil {
			return nil, err
		}
		defer func() {
			if err := attempts.close(); err != nil {
				result = nil
				runErr = errors.Join(runErr, err)
			}
		}()
	}
	nonce := randHex(4)
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConnsPerHost = cfg.maxInFlight
	tr.MaxIdleConns = cfg.maxInFlight * len(cfg.targets)
	defer tr.CloseIdleConnections()
	client := &http.Client{
		Transport: tr, Timeout: 30 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	stats := &bulkStats{
		totals:  summary{Mode: cfg.mode, DatasetRows: len(readings), Targets: cfg.targets, Statuses: make(map[int]int64)},
		perWire: make(map[string]int64, len(cfg.targets)),
	}

	// Stop issuing tickets on deadline or signal. In-flight sends have a
	// separate context so they can complete within the grace period.
	scheduleCtx, stopScheduling := context.WithCancel(ctx)
	defer stopScheduling()
	reqCtx, cancelRequests := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelRequests()
	var schedules, workers sync.WaitGroup
	var firstError error
	var failOnce sync.Once
	fail := func(err error) {
		failOnce.Do(func() {
			firstError = err
			stopScheduling()
		})
	}
	startAt := time.Now()
	measureStart := startAt.Add(cfg.warmup)
	var endAt time.Time
	if cfg.duration > 0 {
		endAt = measureStart.Add(cfg.duration)
	}
	firstPlant := 0
	for i, target := range cfg.targets {
		plan := targetPlan{url: target, firstPlant: firstPlant}
		if cfg.mode == "plant" {
			plan.plants = cfg.plants / len(cfg.targets)
			if i < cfg.plants%len(cfg.targets) {
				plan.plants++
			}
			if plan.plants == 0 {
				continue
			}
			firstPlant += plan.plants
		}

		ready := make(chan chan bulkTicket, cfg.maxInFlight)
		costs := make(chan batchCost, cfg.maxInFlight)
		for worker := range cfg.maxInFlight {
			enc, err := newBatchEncoder(src, nonce, i, worker, cfg)
			if err != nil {
				stopScheduling()
				cancelRequests()
				schedules.Wait()
				workers.Wait()
				return nil, err
			}
			tickets := make(chan bulkTicket, 1)
			ready <- tickets
			workers.Go(func() {
				defer enc.Close()
				for {
					select {
					case <-scheduleCtx.Done():
						return
					case ticket := <-tickets:
						bid, raw, wire, err := enc.nextBatch(ticket, time.Now())
						if err != nil {
							fail(err)
							return
						}
						if cfg.mode == "rate" {
							select {
							case costs <- batchCost{raw: raw, wire: len(wire), ticket: ticket}:
							case <-scheduleCtx.Done():
							}
						}
						var attempt *batchAttempt
						if attempts != nil {
							attempt = &batchAttempt{BatchID: bid, TargetIndex: i + 1, Measured: ticket.measure}
						}
						s := sendBatch(reqCtx, client, plan.url, bid, cfg.compress, raw, wire, attempt)
						if attempt != nil {
							if err := attempts.write(*attempt); err != nil {
								fail(err)
								cancelRequests()
								return
							}
						}
						if ticket.measure {
							stats.record(plan.url, s, ticket.events)
						}
						ready <- tickets
					}
				}
			})
		}
		schedules.Go(func() {
			scheduleBulk(scheduleCtx, cfg, plan, startAt, measureStart, endAt, ready, costs, stats)
		})
	}

	scheduled := make(chan struct{})
	go func() {
		schedules.Wait()
		close(scheduled)
	}()
	var progress <-chan time.Time
	if cfg.duration == 0 {
		ticker := time.NewTicker(60 * time.Second)
		defer ticker.Stop()
		progress = ticker.C
	}

	var elapsed time.Duration
scheduling:
	for {
		select {
		case <-scheduled:
			elapsed = time.Since(measureStart)
			if !endAt.IsZero() {
				elapsed = min(elapsed, cfg.duration)
			}
			break scheduling
		case at := <-progress:
			out := stats.snapshot(max(0, at.Sub(measureStart)))
			out.Mode += "-progress"
			if err := json.NewEncoder(os.Stdout).Encode(out); err != nil {
				fail(err)
			}
		}
	}
	stopScheduling()
	grace := time.AfterFunc(cfg.grace, cancelRequests)
	defer grace.Stop()
	workers.Wait()
	if firstError != nil {
		return nil, firstError
	}
	out := stats.snapshot(max(0, elapsed))
	return &out, nil
}

func scheduleBulk(ctx context.Context, cfg config, plan targetPlan, startAt, measureStart, endAt time.Time, ready <-chan chan bulkTicket, costs <-chan batchCost, stats *bulkStats) {
	timer := time.NewTimer(0)
	timer.Stop()
	defer timer.Stop()
	at := startAt
	var lastStep time.Duration
	recordCost := func(cost batchCost) {
		lastStep = cfg.rateStep(cost, cost.ticket.events)
		// Replace the reservation with the actual cost. This allows other
		// workers to encode while the scheduler accounts for every batch.
		at = at.Add(lastStep - cost.ticket.estimated)
	}
	for {
		wakeAt := at
		if !endAt.IsZero() && endAt.Before(wakeAt) {
			wakeAt = endAt
		}
		timer.Reset(max(0, time.Until(wakeAt)))
		select {
		case <-ctx.Done():
			return
		case cost := <-costs:
			timer.Stop()
			recordCost(cost)
			continue
		case <-timer.C:
		}
		now := time.Now()
		if ctx.Err() != nil || (!endAt.IsZero() && !now.Before(endAt)) {
			return
		}
		ticket, step := plan.next(cfg)
		ticket.measure = !now.Before(measureStart)
		if cfg.mode == "rate" {
			step = lastStep
		}
		ticket.estimated = step
		select {
		case worker := <-ready:
			worker <- ticket
			if step == 0 {
				// The first batch calibrates the estimate for this target.
				select {
				case cost := <-costs:
					recordCost(cost)
				case <-ctx.Done():
					return
				}
			}
		default:
			if ticket.measure {
				stats.skip()
			}
		}
		at = at.Add(step)
	}
}
