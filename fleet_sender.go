package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	defaultSendTimeout         = 5 * time.Second
	defaultRetryBufferBatches  = 720
	defaultRetryMaxAge         = time.Hour
	defaultRetryBackoffMax     = 30 * time.Second
	sendLogSuppressionInterval = 60 * time.Second
)

type deliveryConfig struct {
	fallback        []string
	sendTimeout     time.Duration
	failoverAfter   int
	probeInterval   time.Duration
	fallbackCSV     string
	retryBuffer     int
	retryMaxAge     time.Duration
	retryBackoffMax time.Duration
	retrySpoolDir   string
	retrySpoolBytes int64
}

func registerDeliveryFlags(fs *flag.FlagSet, c *deliveryConfig) {
	fs.StringVar(&c.fallbackCSV, "fallback-targets", "", "comma-separated fallback ingest base URLs (fleet mode)")
	fs.DurationVar(&c.sendTimeout, "send-timeout", defaultSendTimeout, "per-target request timeout (fleet mode)")
	fs.IntVar(&c.failoverAfter, "failover-after", 3, "consecutive failed sends required for every primary URL before failover")
	fs.DurationVar(&c.probeInterval, "probe-interval", 15*time.Second, "primary probe interval while on fallback")
	fs.IntVar(&c.retryBuffer, "retry-buffer", defaultRetryBufferBatches, "per-lane retry queue capacity in batches (fleet mode)")
	fs.DurationVar(&c.retryMaxAge, "retry-max-age", defaultRetryMaxAge, "maximum age of queued batches before dropping (fleet mode)")
	fs.StringVar(&c.retrySpoolDir, "retry-spool-dir", "", "private directory for opt-in durable fleet retry queue")
	fs.Int64Var(&c.retrySpoolBytes, "retry-spool-bytes", defaultRetrySpoolBytes, "maximum bytes of pending durable retry records")
	fs.DurationVar(&c.retryBackoffMax, "retry-backoff-max", defaultRetryBackoffMax, "maximum retry backoff duration (fleet mode)")
}

type sendResult struct {
	status     int
	retryAfter time.Duration
	timeout    bool
	responded  bool
}

func isTimeoutError(ctx context.Context, err error) bool {
	if errors.Is(err, context.DeadlineExceeded) || os.IsTimeout(err) {
		return true
	}
	return ctx != nil && errors.Is(ctx.Err(), context.DeadlineExceeded)
}

func sendFleetBatch(ctx context.Context, client *http.Client, target, compress string, wire []byte) sendResult {
	req, err := newBatchRequest(ctx, target, compress, wire)
	if err != nil {
		return sendResult{}
	}
	resp, err := client.Do(req)
	if err != nil {
		return sendResult{timeout: isTimeoutError(ctx, err)}
	}
	defer resp.Body.Close()
	if _, err := io.Copy(io.Discard, resp.Body); err != nil || ctx.Err() != nil {
		return sendResult{timeout: isTimeoutError(ctx, err), responded: true}
	}
	result := sendResult{status: resp.StatusCode}
	if seconds, err := strconv.ParseInt(resp.Header.Get("Retry-After"), 10, 64); err == nil && seconds > 0 && seconds <= math.MaxInt64/int64(time.Second) {
		result.retryAfter = time.Duration(seconds) * time.Second
	}
	return result
}

type attemptKey struct {
	result string
	code   string
}

var attemptKeys = []attemptKey{
	{"accepted", "202"},
	{"retry", "408"},
	{"retry", "429"},
	{"retry", "503"},
	{"retry", "5xx"},
	{"retry", "timeout"},
	{"retry", "network"},
	{"rejected", "4xx"},
}

var dropReasons = []string{"buffer_full", "max_age", "rejected", "shutdown"}

type targetStats struct {
	set         string
	attempts    map[attemptKey]int
	delivered   int
	dropped     map[string]int
	lastSuccess time.Time
}

type queuedBatch struct {
	spoolSequence uint64
	batchID       string
	send          func(context.Context, string) sendResult
	createdAt     time.Time
	attempts      int
	nextAt        time.Time
}

type deliveryLane struct {
	index      int
	primary    string
	addrs      []string
	addrIdx    int
	retryFirst time.Time
	probeSeq   int
	queue      []*queuedBatch
	inflight   bool
	retryTimer *time.Timer
	hadFailure bool
	failedAt   time.Time
}

type logKey struct {
	target string
	label  string
}

type failLogEntry struct {
	lastLogged time.Time
	suppressed int
}

type dropLogEntry struct {
	lastLogged time.Time
	pending    int
}

type probeCycle struct {
	pending  int
	accepted bool
}

type fleetSender struct {
	mu                  sync.Mutex
	work                sync.WaitGroup
	cfg                 fleetConfig
	now                 func() time.Time
	active              string
	generation          uint64
	consecutiveFailures map[string]int
	probeSuccesses      int
	probes              []*probeCycle
	probeInflight       map[string]bool
	lanes               []*deliveryLane
	hosts               map[string]string
	stats               map[string]*targetStats
	batchesGenerated    int64
	bytesRaw            int64
	bytesWire           int64
	failLogs            map[logKey]*failLogEntry
	dropLogs            map[logKey]*dropLogEntry
	drainNotify         chan struct{}
	spool               *fleetSpool
	spoolErrors         chan error
	spoolFailure        error
	spoolBlocked        int64
	lastSpoolWarning    time.Time
	closed              bool
}

func newFleetSender(cfg fleetConfig, now func() time.Time) *fleetSender {
	if cfg.sendTimeout <= 0 {
		cfg.sendTimeout = defaultSendTimeout
	}
	if cfg.retryBuffer <= 0 {
		cfg.retryBuffer = defaultRetryBufferBatches
	}
	if cfg.retryMaxAge <= 0 {
		cfg.retryMaxAge = defaultRetryMaxAge
	}
	if cfg.retryBackoffMax <= 0 {
		cfg.retryBackoffMax = defaultRetryBackoffMax
	}
	s := &fleetSender{
		cfg: cfg, now: now, active: "primary",
		consecutiveFailures: map[string]int{},
		probeInflight:       map[string]bool{},
		hosts:               map[string]string{},
		stats:               map[string]*targetStats{},
		failLogs:            map[logKey]*failLogEntry{},
		dropLogs:            map[logKey]*dropLogEntry{},
	}
	for i := range cfg.targets {
		for _, target := range cfg.addrsFor(i) {
			u, _ := url.Parse(target) // Targets are validated during configuration.
			s.hosts[target] = u.Host
			s.stats[u.Host] = &targetStats{
				set:      "primary",
				attempts: map[attemptKey]int{},
				dropped:  map[string]int{},
			}
		}
	}
	for _, target := range cfg.fallback {
		u, _ := url.Parse(target)
		s.hosts[target] = u.Host
		s.stats[u.Host] = &targetStats{
			set:      "fallback",
			attempts: map[attemptKey]int{},
			dropped:  map[string]int{},
		}
	}
	for i, target := range cfg.targets {
		s.lanes = append(s.lanes, &deliveryLane{index: i, primary: target, addrs: cfg.addrsFor(i)})
	}
	return s
}

func (s *fleetSender) activeSet() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.active
}

func (s *fleetSender) recordBytes(rawLen, wireLen int) {
	s.mu.Lock()
	s.bytesRaw += int64(rawLen)
	s.bytesWire += int64(wireLen)
	s.mu.Unlock()
}

func (s *fleetSender) laneTargetLocked(lane *deliveryLane) string {
	if s.active == "fallback" && len(s.cfg.fallback) > 0 {
		return s.cfg.fallback[lane.index%len(s.cfg.fallback)]
	}
	return lane.addrs[lane.addrIdx]
}

func (s *fleetSender) attemptTargetsLocked(lane *deliveryLane, now time.Time) []string {
	if s.active == "fallback" && len(s.cfg.fallback) > 0 {
		return []string{s.laneTargetLocked(lane)}
	}
	start := lane.addrIdx
	if start != 0 && !now.Before(lane.retryFirst) {
		start = 0
	}
	return slices.Concat(lane.addrs[start:], lane.addrs[:start])
}

func (s *fleetSender) tick(ctx context.Context, batchID string, send func(context.Context, string) sendResult) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	s.batchesGenerated++
	now := s.now()
	for _, lane := range s.lanes {
		target := s.laneTargetLocked(lane)
		host := s.hosts[target]
		s.pruneMaxAgeLocked(lane, host, now)
		if len(lane.queue) >= s.cfg.retryBuffer {
			// Never evict an item currently in flight; evict the oldest waiting item instead.
			dropIdx := 0
			if lane.inflight && len(lane.queue) > 1 {
				dropIdx = 1
			}
			if !lane.inflight || dropIdx > 0 {
				lane.queue = append(lane.queue[:dropIdx], lane.queue[dropIdx+1:]...)
				s.recordDropLocked(host, "buffer_full", 1, now, false)
			}
		}
		lane.queue = append(lane.queue, &queuedBatch{
			batchID:   batchID,
			send:      send,
			createdAt: now,
		})
		s.kickLaneLocked(ctx, lane, now)
	}
}

func (s *fleetSender) pruneMaxAgeLocked(lane *deliveryLane, host string, now time.Time) {
	if s.spool != nil {
		return
	}
	start := 0
	if lane.inflight {
		start = 1
	}
	dropped := 0
	for start < len(lane.queue) && now.Sub(lane.queue[start].createdAt) > s.cfg.retryMaxAge {
		lane.queue = append(lane.queue[:start], lane.queue[start+1:]...)
		dropped++
	}
	if dropped > 0 {
		s.recordDropLocked(host, "max_age", dropped, now, false)
	}
}

func (s *fleetSender) kickLaneLocked(ctx context.Context, lane *deliveryLane, now time.Time) {
	if s.closed || s.spoolFailure != nil || ctx.Err() != nil || lane.inflight {
		return
	}
	target := s.laneTargetLocked(lane)
	host := s.hosts[target]
	s.pruneMaxAgeLocked(lane, host, now)
	if len(lane.queue) == 0 {
		s.notifyDrainLocked()
		return
	}
	head := lane.queue[0]
	if head.nextAt.After(now) {
		s.scheduleRetryLocked(ctx, lane, head.nextAt.Sub(now))
		return
	}
	s.stopLaneTimerLocked(lane)
	lane.inflight = true
	s.work.Add(1)
	go s.sendLaneAttempt(ctx, lane, head, s.attemptTargetsLocked(lane, now))
}

func (s *fleetSender) scheduleRetryLocked(ctx context.Context, lane *deliveryLane, delay time.Duration) {
	s.stopLaneTimerLocked(lane)
	s.work.Add(1)
	var timer *time.Timer
	timer = time.AfterFunc(delay, func() {
		defer s.work.Done()
		s.mu.Lock()
		defer s.mu.Unlock()
		if lane.retryTimer != timer {
			return
		}
		lane.retryTimer = nil
		s.kickLaneLocked(ctx, lane, s.now())
	})
	lane.retryTimer = timer
}

func (s *fleetSender) stopLaneTimerLocked(lane *deliveryLane) {
	if lane.retryTimer != nil {
		if lane.retryTimer.Stop() {
			s.work.Done()
		}
		lane.retryTimer = nil
	}
}

func (s *fleetSender) sendLaneAttempt(ctx context.Context, lane *deliveryLane, item *queuedBatch, targets []string) {
	defer s.work.Done()
	var target string
	var res sendResult
	var timedOut, reached bool
	for i := range targets {
		target = targets[i]
		reqCtx, cancel := context.WithTimeout(ctx, s.cfg.sendTimeout)
		res = item.send(reqCtx, target)
		timedOut = res.status == 0 && (res.timeout || errors.Is(reqCtx.Err(), context.DeadlineExceeded))
		cancel()
		reached = res.status != 0 || res.responded
		if reached || i == len(targets)-1 || ctx.Err() != nil {
			break
		}
		s.mu.Lock()
		s.stats[s.hosts[target]].attempts[attemptKey{"retry", retryCode(res.status, timedOut)}]++
		s.mu.Unlock()
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	lane.inflight = false
	now := s.now()
	host := s.hosts[target]
	metrics := s.stats[host]
	genBefore := s.generation
	if idx := slices.Index(lane.addrs, target); idx >= 0 {
		if slices.Contains(targets[:slices.Index(targets, target)+1], lane.primary) {
			lane.retryFirst = now.Add(s.cfg.probeInterval)
		}
		if reached {
			lane.addrIdx = idx
		}
	}

	switch {
	case res.status == http.StatusAccepted:
		if !s.completePendingLocked(lane, item) {
			return
		}
		metrics.attempts[attemptKey{"accepted", "202"}]++
		metrics.delivered++
		metrics.lastSuccess = now
		s.popQueueItemLocked(lane, item)
		if lane.hadFailure {
			log.Printf("solarsim send recovered target=%s after=%s drained=%d",
				host, now.Sub(lane.failedAt).Round(time.Millisecond), len(lane.queue))
			lane.hadFailure = false
		}
		if s.active == "primary" && len(s.cfg.fallback) > 0 && genBefore == s.generation {
			s.recordPrimaryResult(lane.primary, res.status)
		}
		s.kickLaneLocked(ctx, lane, now)
	case isRetryableStatus(res.status):
		code := retryCode(res.status, timedOut)
		metrics.attempts[attemptKey{"retry", code}]++
		item.attempts++
		backoff := s.nextBackoff(item.attempts, res.retryAfter)
		item.nextAt = now.Add(backoff)
		if !lane.hadFailure {
			lane.hadFailure = true
			lane.failedAt = now
		}
		s.recordFailLogLocked(host, code, item.batchID, backoff, len(lane.queue), now)
		if s.active == "primary" && len(s.cfg.fallback) > 0 && genBefore == s.generation {
			s.recordPrimaryResult(lane.primary, res.status)
		}
		s.kickLaneLocked(ctx, lane, now)
	default:
		// 400, 413, and other 4xx (or unexpected non-202) are permanent failures.
		if !s.completePendingLocked(lane, item) {
			return
		}
		if s.spool != nil {
			log.Printf("solarsim spool rejected target=%s batch=%s status=%d", host, item.batchID, res.status)
		}
		metrics.attempts[attemptKey{"rejected", "4xx"}]++
		s.popQueueItemLocked(lane, item)
		s.recordDropLocked(host, "rejected", 1, now, false)
		if s.active == "primary" && len(s.cfg.fallback) > 0 && genBefore == s.generation {
			s.recordPrimaryResult(lane.primary, res.status)
		}
		s.kickLaneLocked(ctx, lane, now)
	}
}

func (s *fleetSender) popQueueItemLocked(lane *deliveryLane, item *queuedBatch) {
	if len(lane.queue) > 0 && lane.queue[0] == item {
		lane.queue = lane.queue[1:]
		return
	}
	for i, q := range lane.queue {
		if q == item {
			lane.queue = append(lane.queue[:i], lane.queue[i+1:]...)
			return
		}
	}
}

func isRetryableStatus(status int) bool {
	return status == 0 || status == http.StatusRequestTimeout || status == http.StatusTooManyRequests || status >= 500
}

func retryCode(status int, timedOut bool) string {
	switch status {
	case 0:
		if timedOut {
			return "timeout"
		}
		return "network"
	case http.StatusRequestTimeout:
		return "408"
	case http.StatusTooManyRequests:
		return "429"
	case http.StatusServiceUnavailable:
		return "503"
	default:
		return "5xx"
	}
}

func (s *fleetSender) nextBackoff(attempts int, retryAfter time.Duration) time.Duration {
	if retryAfter > 0 {
		return retryAfter
	}
	shift := min(max(attempts-1, 0), 30)
	base := time.Second << shift
	if base <= 0 || base > s.cfg.retryBackoffMax {
		base = s.cfg.retryBackoffMax
	}
	jitter := 0.8 + 0.4*rand.Float64()
	return time.Duration(float64(base) * jitter)
}

func (s *fleetSender) recordFailLogLocked(host, code, batchID string, retryIn time.Duration, queued int, now time.Time) {
	key := logKey{target: host, label: code}
	entry := s.failLogs[key]
	if entry == nil {
		entry = &failLogEntry{}
		s.failLogs[key] = entry
	}
	if entry.lastLogged.IsZero() || now.Sub(entry.lastLogged) >= sendLogSuppressionInterval {
		log.Printf("solarsim send failed target=%s code=%s batch=%s retry_in=%s queued=%d suppressed=%d",
			host, code, batchID, retryIn.Round(time.Millisecond), queued, entry.suppressed)
		entry.lastLogged = now
		entry.suppressed = 0
		return
	}
	entry.suppressed++
}

func (s *fleetSender) recordDropLocked(host, reason string, count int, now time.Time, forceLog bool) {
	if metrics := s.stats[host]; metrics != nil {
		metrics.dropped[reason] += count
	}
	key := logKey{target: host, label: reason}
	entry := s.dropLogs[key]
	if entry == nil {
		entry = &dropLogEntry{}
		s.dropLogs[key] = entry
	}
	entry.pending += count
	if forceLog || entry.lastLogged.IsZero() || now.Sub(entry.lastLogged) >= sendLogSuppressionInterval {
		log.Printf("solarsim dropped target=%s reason=%s count=%d", host, reason, entry.pending)
		entry.lastLogged = now
		entry.pending = 0
	}
}

func (s *fleetSender) allDrainedLocked() bool {
	for _, lane := range s.lanes {
		if lane.inflight || len(lane.queue) > 0 {
			return false
		}
	}
	return true
}

func (s *fleetSender) notifyDrainLocked() {
	if s.drainNotify != nil && s.allDrainedLocked() {
		close(s.drainNotify)
		s.drainNotify = nil
	}
}

func (s *fleetSender) shutdown(drainTimeout time.Duration, cancelSends context.CancelFunc) {
	s.mu.Lock()
	var waitCh chan struct{}
	if s.spoolFailure == nil && !s.allDrainedLocked() && drainTimeout > 0 {
		waitCh = make(chan struct{})
		s.drainNotify = waitCh
	}
	s.mu.Unlock()

	if waitCh != nil {
		timer := time.NewTimer(drainTimeout)
		select {
		case <-waitCh:
		case <-timer.C:
		}
		timer.Stop()
	}

	s.mu.Lock()
	s.closed = true
	for _, lane := range s.lanes {
		s.stopLaneTimerLocked(lane)
	}
	s.mu.Unlock()

	cancelSends()
	s.work.Wait()

	s.mu.Lock()
	now := s.now()
	for _, lane := range s.lanes {
		if len(lane.queue) > 0 && s.spool == nil {
			host := s.hosts[s.laneTargetLocked(lane)]
			s.recordDropLocked(host, "shutdown", len(lane.queue), now, true)
			lane.queue = nil
		}
	}
	s.mu.Unlock()
}

func (c fleetConfig) addrsFor(i int) []string {
	addrs := []string{c.targets[i]}
	if i < len(c.alternates) {
		addrs = append(addrs, c.alternates[i]...)
	}
	return addrs
}

func validateFleetTargets(cfg fleetConfig) error {
	var allAddrs []string
	for i := range cfg.targets {
		allAddrs = append(allAddrs, cfg.addrsFor(i)...)
	}
	for _, target := range cfg.fallback {
		if slices.Contains(allAddrs, target) {
			return fmt.Errorf("an ingest URL appears in both -targets and -fallback-targets")
		}
	}
	hostOf := func(target string) (string, error) {
		u, err := url.Parse(target)
		if err != nil || u.Host == "" {
			return "", fmt.Errorf("invalid target URL %q", target)
		}
		return u.Host, nil
	}
	seenHosts := make(map[string]struct{}, len(cfg.targets)+len(cfg.fallback))
	for _, target := range slices.Concat(cfg.targets, cfg.fallback) {
		host, err := hostOf(target)
		if err != nil {
			return err
		}
		if _, dup := seenHosts[host]; dup {
			return fmt.Errorf("duplicate target host %q", host)
		}
		seenHosts[host] = struct{}{}
	}
	fallbackHosts := make(map[string]struct{}, len(cfg.fallback))
	for _, target := range cfg.fallback {
		host, _ := hostOf(target)
		fallbackHosts[host] = struct{}{}
	}
	for i := range cfg.targets {
		ownHosts := make(map[string]struct{})
		for _, addr := range cfg.addrsFor(i) {
			host, err := hostOf(addr)
			if err != nil {
				return err
			}
			if _, dup := ownHosts[host]; dup {
				return fmt.Errorf("duplicate target host %q", host)
			}
			ownHosts[host] = struct{}{}
			if _, fb := fallbackHosts[host]; fb {
				return fmt.Errorf("duplicate target host %q", host)
			}
		}
	}
	return nil
}

func (s *fleetSender) probe(ctx context.Context, send func(context.Context, string) sendResult) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active != "fallback" || s.closed {
		return
	}

	probe := &probeCycle{}
	for _, lane := range s.lanes {
		target := lane.addrs[lane.probeSeq%len(lane.addrs)]
		lane.probeSeq++
		if s.probeInflight[target] {
			continue
		}
		probe.pending++
		s.probeInflight[target] = true
		s.work.Add(1)
		go func(target string) {
			defer s.work.Done()
			reqCtx, cancel := context.WithTimeout(ctx, s.cfg.sendTimeout)
			res := send(reqCtx, target)
			timedOut := res.status == 0 && (res.timeout || errors.Is(reqCtx.Err(), context.DeadlineExceeded))
			cancel()

			s.mu.Lock()
			defer s.mu.Unlock()
			delete(s.probeInflight, target)
			host := s.hosts[target]
			metrics := s.stats[host]
			switch {
			case res.status == http.StatusAccepted:
				metrics.attempts[attemptKey{"accepted", "202"}]++
				metrics.lastSuccess = s.now()
			case isRetryableStatus(res.status):
				metrics.attempts[attemptKey{"retry", retryCode(res.status, timedOut)}]++
			default:
				metrics.attempts[attemptKey{"rejected", "4xx"}]++
			}
			probe.pending--
			probe.accepted = probe.accepted || res.status == http.StatusAccepted
			s.evaluateProbes()
		}(target)
	}
	if probe.pending > 0 {
		s.probes = append(s.probes, probe)
	}
}

func (s *fleetSender) recordPrimaryResult(target string, status int) {
	if status == http.StatusAccepted {
		s.consecutiveFailures[target] = 0
		return
	}
	s.consecutiveFailures[target]++
	for _, primary := range s.cfg.targets {
		if s.consecutiveFailures[primary] < s.cfg.failoverAfter {
			return
		}
	}
	s.transition("fallback")
}

// Evaluate probe outcomes in dispatch order, even when requests finish out of order.
func (s *fleetSender) evaluateProbes() {
	for len(s.probes) > 0 {
		probe := s.probes[0]
		if probe.pending > 0 && !probe.accepted {
			return
		}
		s.probes[0] = nil
		s.probes = s.probes[1:]
		if !probe.accepted {
			s.probeSuccesses = 0
			continue
		}
		s.probeSuccesses++
		if s.probeSuccesses >= 2 {
			s.transition("primary")
			return
		}
	}
}

func (s *fleetSender) transition(next string) {
	if s.spool != nil {
		if err := s.spool.saveActive(next); err != nil {
			s.failSpoolLocked(err)
			return
		}
	}
	log.Printf("fleet target set changed from %s to %s", s.active, next)
	s.active = next
	s.generation++
	clear(s.consecutiveFailures)
	s.probeSuccesses = 0
	s.probes = nil
	// Clear retry backoff so queued batches drain immediately to the new target set.
	for _, lane := range s.lanes {
		for _, item := range lane.queue {
			item.nextAt = time.Time{}
		}
	}
}

func (s *fleetSender) ready() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, metrics := range s.stats {
		if !metrics.lastSuccess.IsZero() && s.now().Sub(metrics.lastSuccess) <= 3*s.cfg.interval {
			return true
		}
	}
	return false
}

func (s *fleetSender) writeMetrics(b *strings.Builder) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()

	if s.spool != nil {
		b.WriteString("# TYPE jammy_solarsim_retry_spool_bytes gauge\n")
		fmt.Fprintf(b, "jammy_solarsim_retry_spool_bytes %d\n", s.spool.used)
		b.WriteString("# TYPE jammy_solarsim_retry_spool_blocked_total counter\n")
		fmt.Fprintf(b, "jammy_solarsim_retry_spool_blocked_total %d\n", s.spoolBlocked)
	}

	b.WriteString("# TYPE jammy_solarsim_batches_generated_total counter\n")
	fmt.Fprintf(b, "jammy_solarsim_batches_generated_total %d\n", s.batchesGenerated)

	b.WriteString("# TYPE jammy_solarsim_bytes_total counter\n")
	fmt.Fprintf(b, "jammy_solarsim_bytes_total{kind=\"raw\"} %d\n", s.bytesRaw)
	fmt.Fprintf(b, "jammy_solarsim_bytes_total{kind=\"wire\"} %d\n", s.bytesWire)

	hosts := make([]string, 0, len(s.stats))
	for host := range s.stats {
		hosts = append(hosts, host)
	}
	sort.Strings(hosts)

	queueBatches := map[string]int{}
	queueOldest := map[string]float64{}
	for _, lane := range s.lanes {
		host := s.hosts[s.laneTargetLocked(lane)]
		queueBatches[host] += len(lane.queue)
		if len(lane.queue) > 0 {
			age := math.Max(now.Sub(lane.queue[0].createdAt).Seconds(), 0)
			if age > queueOldest[host] {
				queueOldest[host] = age
			}
		}
	}

	b.WriteString("# TYPE jammy_solarsim_send_attempts_total counter\n")
	for _, host := range hosts {
		metrics := s.stats[host]
		for _, k := range attemptKeys {
			fmt.Fprintf(b, "jammy_solarsim_send_attempts_total{target=%q,result=%q,code=%q} %d\n",
				host, k.result, k.code, metrics.attempts[k])
		}
	}

	b.WriteString("# TYPE jammy_solarsim_batches_delivered_total counter\n")
	for _, host := range hosts {
		fmt.Fprintf(b, "jammy_solarsim_batches_delivered_total{target=%q} %d\n", host, s.stats[host].delivered)
	}

	b.WriteString("# TYPE jammy_solarsim_batches_dropped_total counter\n")
	for _, host := range hosts {
		metrics := s.stats[host]
		for _, reason := range dropReasons {
			fmt.Fprintf(b, "jammy_solarsim_batches_dropped_total{target=%q,reason=%q} %d\n",
				host, reason, metrics.dropped[reason])
		}
	}

	b.WriteString("# TYPE jammy_solarsim_retry_queue_batches gauge\n")
	for _, host := range hosts {
		fmt.Fprintf(b, "jammy_solarsim_retry_queue_batches{target=%q} %d\n", host, queueBatches[host])
	}

	b.WriteString("# TYPE jammy_solarsim_retry_queue_oldest_age_seconds gauge\n")
	for _, host := range hosts {
		fmt.Fprintf(b, "jammy_solarsim_retry_queue_oldest_age_seconds{target=%q} %.3f\n", host, queueOldest[host])
	}

	b.WriteString("# TYPE jammy_solarsim_last_success_timestamp_seconds gauge\n")
	for _, host := range hosts {
		metrics := s.stats[host]
		var timestamp int64
		if !metrics.lastSuccess.IsZero() {
			timestamp = metrics.lastSuccess.Unix()
		}
		fmt.Fprintf(b, "jammy_solarsim_last_success_timestamp_seconds{target=%q,set=%q} %d\n", host, metrics.set, timestamp)
	}

	b.WriteString("# TYPE jammy_solarsim_active_set gauge\n")
	for _, set := range []string{"primary", "fallback"} {
		active := 0
		if set == s.active {
			active = 1
		}
		fmt.Fprintf(b, "jammy_solarsim_active_set{set=%q} %d\n", set, active)
	}
}
