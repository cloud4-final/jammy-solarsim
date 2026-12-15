package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func waitForLanesIdle(t *testing.T, s *fleetSender) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		s.mu.Lock()
		busy := false
		for _, lane := range s.lanes {
			if lane.inflight {
				busy = true
				break
			}
		}
		s.mu.Unlock()
		if !busy {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("lanes did not become idle")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestFleetFailoverAndProbeRecovery(t *testing.T) {
	f := newFleet(testIDs, time.Now)
	cfg := fleetConfig{
		deliveryConfig: deliveryConfig{
			fallback:        []string{"http://b"},
			failoverAfter:   3,
			probeInterval:   15 * time.Second,
			retryBackoffMax: 5 * time.Millisecond,
		},
		targets:  []string{"http://a1", "http://a2"},
		interval: time.Second,
	}
	r := newFleetSender(cfg, time.Now)
	f.sender = r
	ctx, cancel := context.WithCancel(context.Background())
	defer func() { r.shutdown(0, cancel) }()

	// Drive a2 through: 500 -> 202 (resets failure count) -> new tick -> 500 x3 -> failover.
	a2Statuses := []int{500, 202, 500, 500, 500}
	var a2Idx atomic.Int32
	a2Accepted := make(chan struct{}, 1)
	bDone := make(chan struct{}, 1)
	send := func(_ context.Context, target string) sendResult {
		switch target {
		case "http://a1":
			return sendResult{status: 0}
		case "http://a2":
			i := int(a2Idx.Add(1)) - 1
			if i >= len(a2Statuses) {
				return sendResult{status: 500}
			}
			if a2Statuses[i] == 202 {
				select {
				case a2Accepted <- struct{}{}:
				default:
				}
			}
			return sendResult{status: a2Statuses[i]}
		default:
			select {
			case bDone <- struct{}{}:
			default:
			}
			return sendResult{status: 202}
		}
	}
	r.tick(ctx, "batch1", send)
	select {
	case <-a2Accepted:
	case <-time.After(time.Second):
		t.Fatal("a2 did not accept retry")
	}
	r.tick(ctx, "batch2", send)

	// Wait until fallback is triggered and http://b accepts the drained batch.
	select {
	case <-bDone:
	case <-time.After(2 * time.Second):
		t.Fatalf("did not failover to fallback; active=%s a2Idx=%d", r.activeSet(), a2Idx.Load())
	}
	if got := r.activeSet(); got != "fallback" {
		t.Fatalf("active=%s want fallback", got)
	}
	if got := int(a2Idx.Load()); got < 5 {
		t.Fatalf("expected at least 5 a2 attempts (with reset on 202), got %d", got)
	}

	probeCheck := func(a1 int, want string) {
		t.Helper()
		r.probe(ctx, func(_ context.Context, target string) sendResult {
			if target == "http://a1" {
				return sendResult{status: a1}
			}
			return sendResult{status: 500}
		})
		r.work.Wait()
		if got := r.activeSet(); got != want {
			t.Fatalf("active=%s want %s", got, want)
		}
	}
	for _, status := range []int{202, 500, 202} {
		probeCheck(status, "fallback")
	}
	probeCheck(202, "primary")
}

func TestFleetSlowTargetIsolationAndReadiness(t *testing.T) {
	c := newClock()
	f := newFleet(testIDs, c.now)
	r := newFleetSender(fleetConfig{deliveryConfig: deliveryConfig{sendTimeout: 3 * time.Second}, targets: []string{"http://user:secret@slow:8081", "http://fast"}, interval: time.Second}, c.now)
	f.sender = r
	ctx, cancel := context.WithCancel(context.Background())
	release := make(chan struct{})
	defer func() {
		close(release)
		r.shutdown(0, cancel)
	}()
	mux := newFleetMux(f, true)
	get := func(path string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		return rec
	}
	if got := get("/readyz").Code; got != 503 {
		t.Fatal(got)
	}
	fast := make(chan struct{}, 2)
	send := func(ctx context.Context, target string) sendResult {
		if strings.Contains(target, "slow") {
			if _, ok := ctx.Deadline(); !ok {
				t.Error("missing send deadline")
			}
			<-release
			return sendResult{}
		}
		fast <- struct{}{}
		return sendResult{status: 202}
	}
	for range 2 {
		r.tick(ctx, "batch", send)
		select {
		case <-fast:
		case <-time.After(time.Second):
			t.Fatal("slow target blocked fast target")
		}
		waitForFleetTarget(t, r, "http://fast")
	}
	if got := get("/readyz").Code; got != 200 {
		t.Fatal(got)
	}
	metrics := get("/metrics").Body.String()
	if !strings.Contains(metrics, `jammy_solarsim_batches_delivered_total{target="fast"} 2`) ||
		!strings.Contains(metrics, `jammy_solarsim_retry_queue_batches{target="slow:8081"} 2`) ||
		strings.Contains(metrics, "secret") ||
		strings.Contains(metrics, "skipped") {
		t.Fatal(metrics)
	}
	if got := get("/v1/state").Body.String(); !strings.Contains(got, `"active_set":"primary"`) || !strings.Contains(got, testIDs[0]) {
		t.Fatal(got)
	}
	c.add(3*time.Second + time.Nanosecond)
	if got := get("/readyz").Code; got != 503 {
		t.Fatal(got)
	}
}

func TestFleetListenAllOrFail(t *testing.T) {
	listeners, err := listenFleet("127.0.0.1:0, 127.0.0.1:0")
	if err != nil || len(listeners) != 2 {
		t.Fatalf("%v %v", listeners, err)
	}
	defer listeners[0].Close()
	defer listeners[1].Close()
	if got, err := listenFleet(listeners[0].Addr().String() + "," + listeners[1].Addr().String()); err == nil || len(got) != 0 {
		t.Fatalf("%v %v", got, err)
	}
	for _, ln := range listeners {
		conn, err := net.Dial("tcp", ln.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		conn.Close()
	}
}

func TestFleetRejectsOverlappingTargets(t *testing.T) {
	cfg := fleetConfig{deliveryConfig: deliveryConfig{fallback: []string{"http://a"}}, targets: []string{"http://a"}, listen: "127.0.0.1:0", interval: time.Hour}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := runFleet(ctx, cfg); err == nil || !strings.Contains(err.Error(), "both -targets and -fallback-targets") {
		t.Fatalf("overlapping targets: %v", err)
	}
}

func TestFleetProbesBetweenTelemetryTicks(t *testing.T) {
	requests := make(chan struct{}, 8)
	var count atomic.Int32
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := count.Add(1)
		requests <- struct{}{}
		if n == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer primary.Close()
	cfg := fleetConfig{deliveryConfig: deliveryConfig{fallback: []string{"http://127.0.0.1:1"}, probeInterval: 25 * time.Millisecond, sendTimeout: time.Second, failoverAfter: 1}, ids: testIDs, producerID: "solarsim", targets: []string{primary.URL}, listen: "127.0.0.1:0", interval: time.Minute}
	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan error, 1)
	go func() { done <- runFleet(ctx, cfg) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	timeout := time.After(time.Second)
	for range 3 {
		select {
		case <-requests:
		case <-timeout:
			t.Fatal("initial send plus two primary probes expected between fleet ticks")
		}
	}
}

func TestFleetRetriesCountAsFailedAttempts(t *testing.T) {
	s := newFleetSender(fleetConfig{
		deliveryConfig: deliveryConfig{
			fallback:        []string{"http://b"},
			failoverAfter:   2,
			sendTimeout:     5 * time.Millisecond,
			retryBackoffMax: 5 * time.Millisecond,
		},
		targets: []string{"http://a"},
	}, time.Now)
	ctx, cancel := context.WithCancel(context.Background())
	defer func() { s.shutdown(0, cancel) }()

	var attempts atomic.Int32
	done := make(chan struct{}, 1)
	s.tick(ctx, "batch", func(reqCtx context.Context, target string) sendResult {
		if target == "http://b" {
			select {
			case done <- struct{}{}:
			default:
			}
			return sendResult{status: 202}
		}
		<-reqCtx.Done()
		attempts.Add(1)
		return sendResult{}
	})
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("two timeouts (initial + retry) did not trigger failover; attempts=%d", attempts.Load())
	}
	if got := s.activeSet(); got != "fallback" {
		t.Fatalf("active=%s want fallback", got)
	}
}

func TestFleetProbeWhileFallbackSendIsInFlight(t *testing.T) {
	cfg := fleetConfig{deliveryConfig: deliveryConfig{fallback: []string{"http://b"}, failoverAfter: 1, sendTimeout: time.Second}, targets: []string{"http://a"}}
	s := newFleetSender(cfg, time.Now)
	ctx, cancel := context.WithCancel(context.Background())
	release := make(chan struct{})
	defer func() {
		close(release)
		s.shutdown(0, cancel)
	}()
	s.tick(ctx, "batch", func(_ context.Context, target string) sendResult {
		if target == "http://a" {
			return sendResult{status: 500}
		}
		return sendResult{status: 202}
	})
	waitForLanesIdle(t, s)
	if got := s.activeSet(); got != "fallback" {
		t.Fatalf("active=%s want fallback", got)
	}
	started := make(chan struct{})
	s.tick(ctx, "batch2", func(context.Context, string) sendResult {
		close(started)
		<-release
		return sendResult{status: 202}
	})
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("fallback send did not start")
	}
	probed := make(chan string, 1)
	s.probe(ctx, func(_ context.Context, target string) sendResult {
		probed <- target
		return sendResult{status: 202}
	})
	select {
	case target := <-probed:
		if target != cfg.targets[0] {
			t.Fatalf("probed %s", target)
		}
	case <-time.After(time.Second):
		t.Fatal("fallback send blocked primary probe")
	}
}

func waitForFleetTarget(t *testing.T, s *fleetSender, target string) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for {
		s.mu.Lock()
		busy := false
		for _, lane := range s.lanes {
			if lane.primary == target && lane.inflight {
				busy = true
				break
			}
		}
		s.mu.Unlock()
		if !busy {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("target %s did not complete", target)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestFleetStaggeredPrimaryFailuresTriggerFailover(t *testing.T) {
	const a, b = "http://a", "http://b"
	cfg := fleetConfig{
		deliveryConfig: deliveryConfig{
			fallback:        []string{"http://backup"},
			sendTimeout:     10 * time.Second,
			failoverAfter:   3,
			retryBackoffMax: time.Millisecond,
		},
		targets: []string{a, b},
	}
	s := newFleetSender(cfg, time.Now)
	ctx, cancel := context.WithCancel(context.Background())
	defer func() { s.shutdown(0, cancel) }()

	release := map[string]chan struct{}{a: make(chan struct{}, 1), b: make(chan struct{}, 1)}
	completed := map[string]chan struct{}{a: make(chan struct{}, 4), b: make(chan struct{}, 4)}
	send := func(ctx context.Context, target string) sendResult {
		if target == "http://backup" {
			return sendResult{status: 202}
		}
		select {
		case <-release[target]:
			completed[target] <- struct{}{}
			return sendResult{status: http.StatusServiceUnavailable}
		case <-ctx.Done():
			return sendResult{}
		}
	}

	s.tick(ctx, "batch", send)
	for i, target := range []string{a, b, a, b, a, b} {
		release[target] <- struct{}{}
		select {
		case <-completed[target]:
		case <-time.After(time.Second):
			t.Fatalf("target %s did not complete", target)
		}
		want := "primary"
		if i == 5 {
			want = "fallback"
		}
		deadline := time.Now().Add(time.Second)
		for s.activeSet() != want {
			if time.Now().After(deadline) {
				t.Fatalf("after completion %d, active=%s want %s", i+1, s.activeSet(), want)
			}
			time.Sleep(time.Millisecond)
		}
	}
}

func TestFleetPartialFailureDoesNotTriggerFailover(t *testing.T) {
	s := newFleetSender(fleetConfig{
		deliveryConfig: deliveryConfig{
			fallback:        []string{"http://backup"},
			sendTimeout:     5 * time.Second,
			failoverAfter:   2,
			retryBackoffMax: 5 * time.Millisecond,
		},
		targets: []string{"http://healthy", "http://failed"},
	}, time.Now)
	release := make(chan struct{}, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer func() { s.shutdown(0, cancel) }()

	failed := make(chan struct{}, 8)
	send := func(ctx context.Context, target string) sendResult {
		if target == "http://healthy" {
			select {
			case <-release:
				return sendResult{status: 202}
			case <-ctx.Done():
				return sendResult{}
			}
		}
		select {
		case failed <- struct{}{}:
		default:
		}
		return sendResult{status: 503}
	}
	s.tick(ctx, "batch", send)
	for range 3 {
		select {
		case <-failed:
		case <-time.After(time.Second):
			t.Fatal("failed target did not send")
		}
		if got := s.activeSet(); got != "primary" {
			t.Fatalf("while healthy target was in flight, active=%s want primary", got)
		}
	}
	release <- struct{}{}
	waitForFleetTarget(t, s, "http://healthy")
	if s.activeSet() != "primary" {
		t.Fatalf("healthy target returned 202 with no failed attempts but set=%s", s.activeSet())
	}
}

func TestFleetIncompleteAcceptedResponseTriggersFailover(t *testing.T) {
	for _, name := range []string{"stalled_body", "truncated_body"} {
		t.Run(name, func(t *testing.T) {
			var primaryRequests atomic.Int32
			primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				primaryRequests.Add(1)
				w.Header().Set("Content-Length", "2")
				w.WriteHeader(http.StatusAccepted)
				_, _ = w.Write([]byte("x"))
				w.(http.Flusher).Flush()
				if name == "stalled_body" {
					<-r.Context().Done()
				}
			}))
			defer primary.Close()
			peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusServiceUnavailable)
			}))
			defer peer.Close()
			fallbackRequests := make(chan int32, 1)
			fallback := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				select {
				case fallbackRequests <- primaryRequests.Load():
				default:
				}
				w.WriteHeader(http.StatusAccepted)
			}))
			defer fallback.Close()

			cfg := fleetConfig{
				ids: testIDs, targets: []string{primary.URL, peer.URL},
				listen: "127.0.0.1:0", interval: 150 * time.Millisecond,
				deliveryConfig: deliveryConfig{fallback: []string{fallback.URL}, probeInterval: time.Hour, sendTimeout: 100 * time.Millisecond, failoverAfter: 2, retryBackoffMax: 5 * time.Millisecond},
				producerID:     "solarsim",
			}

			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() { done <- runFleet(ctx, cfg) }()
			defer func() {
				cancel()
				if err := <-done; err != nil {
					t.Error(err)
				}
			}()
			select {
			case got := <-fallbackRequests:
				if got != 2 {
					t.Fatalf("fallback began after %d primary requests, want 2", got)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("incomplete 202 responses and peer 503s did not trigger fallback")
			}
		})
	}
}

type addrRecorder struct {
	mu       sync.Mutex
	calls    map[string]int
	accepted map[string]int
	down     map[string]bool
	status   map[string]int
}

func newAddrRecorder() *addrRecorder {
	return &addrRecorder{calls: map[string]int{}, accepted: map[string]int{}, down: map[string]bool{}, status: map[string]int{}}
}

func (r *addrRecorder) setDown(addr string, down bool) {
	r.mu.Lock()
	r.down[addr] = down
	r.mu.Unlock()
}

func (r *addrRecorder) send(_ context.Context, target string) sendResult {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls[target]++
	if r.down[target] {
		return sendResult{}
	}
	if code := r.status[target]; code != 0 {
		r.status[target] = 0
		return sendResult{status: code}
	}
	r.accepted[target]++
	return sendResult{status: 202}
}

func (r *addrRecorder) acceptedCount(addr string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.accepted[addr]
}

func (r *addrRecorder) callCount(addr string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls[addr]
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func alternateConfig(targets []string, alternates [][]string, probe time.Duration) fleetConfig {
	return fleetConfig{
		deliveryConfig: deliveryConfig{
			fallback:        []string{"http://backup"},
			sendTimeout:     time.Second,
			failoverAfter:   2,
			probeInterval:   probe,
			retryBackoffMax: 5 * time.Millisecond,
		},
		targets:    targets,
		alternates: alternates,
	}
}

func laneAddrIdx(s *fleetSender, i int) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lanes[i].addrIdx
}

func TestFleetAlternateUsedAfterDialFailure(t *testing.T) {
	s := newFleetSender(alternateConfig([]string{"http://a1"}, [][]string{{"http://main"}}, time.Hour), time.Now)
	ctx, cancel := context.WithCancel(context.Background())
	defer func() { s.shutdown(0, cancel) }()
	rec := newAddrRecorder()
	rec.setDown("http://a1", true)

	s.tick(ctx, "b1", rec.send)
	waitFor(t, "alternate delivery", func() bool { return rec.acceptedCount("http://main") == 1 })
	if rec.callCount("http://a1") != 1 || laneAddrIdx(s, 0) != 1 {
		t.Fatalf("a1 calls=%d addrIdx=%d want 1 and 1", rec.callCount("http://a1"), laneAddrIdx(s, 0))
	}
	s.tick(ctx, "b2", rec.send)
	waitFor(t, "second alternate delivery", func() bool { return rec.acceptedCount("http://main") == 2 })
	if rec.callCount("http://a1") != 1 {
		t.Fatalf("a1 retried before probe interval: calls=%d", rec.callCount("http://a1"))
	}
	if s.activeSet() != "primary" {
		t.Fatalf("alternate success must not trigger fallback, set=%s", s.activeSet())
	}
}

func TestFleetAlternateReturnsToPrimaryAfterRecovery(t *testing.T) {
	s := newFleetSender(alternateConfig([]string{"http://a1"}, [][]string{{"http://main"}}, 40*time.Millisecond), time.Now)
	ctx, cancel := context.WithCancel(context.Background())
	defer func() { s.shutdown(0, cancel) }()
	rec := newAddrRecorder()
	rec.setDown("http://a1", true)

	s.tick(ctx, "b1", rec.send)
	waitFor(t, "alternate delivery", func() bool { return rec.acceptedCount("http://main") == 1 })
	rec.setDown("http://a1", false)
	time.Sleep(60 * time.Millisecond)
	s.tick(ctx, "b2", rec.send)
	waitFor(t, "primary delivery", func() bool { return rec.acceptedCount("http://a1") == 1 })
	if laneAddrIdx(s, 0) != 0 || rec.acceptedCount("http://main") != 1 {
		t.Fatalf("addrIdx=%d main accepted=%d want 0 and 1", laneAddrIdx(s, 0), rec.acceptedCount("http://main"))
	}
}

func TestFleetAlternateStillFailingPrimaryRotatesBack(t *testing.T) {
	cfg := alternateConfig([]string{"http://a1"}, [][]string{{"http://m1", "http://m2"}}, 20*time.Millisecond)
	cfg.failoverAfter = 10
	s := newFleetSender(cfg, time.Now)
	ctx, cancel := context.WithCancel(context.Background())
	defer func() { s.shutdown(0, cancel) }()
	rec := newAddrRecorder()
	rec.setDown("http://a1", true)
	rec.setDown("http://m1", true)

	s.tick(ctx, "b1", rec.send)
	waitFor(t, "second alternate delivery", func() bool { return rec.acceptedCount("http://m2") == 1 })
	if rec.callCount("http://a1") != 1 || rec.callCount("http://m1") != 1 {
		t.Fatalf("a1=%d m1=%d want one attempt each", rec.callCount("http://a1"), rec.callCount("http://m1"))
	}
}

func TestFleetAlternateNoDuplicateDelivery(t *testing.T) {
	s := newFleetSender(alternateConfig([]string{"http://a1", "http://a2"}, [][]string{{"http://main1"}, {"http://main2"}}, 30*time.Millisecond), time.Now)
	ctx, cancel := context.WithCancel(context.Background())
	defer func() { s.shutdown(0, cancel) }()
	rec := newAddrRecorder()
	rec.setDown("http://a1", true)

	for i := range 6 {
		s.tick(ctx, "batch"+strconv.Itoa(i), rec.send)
		time.Sleep(15 * time.Millisecond)
	}
	waitFor(t, "all batches delivered", func() bool {
		return rec.acceptedCount("http://a1")+rec.acceptedCount("http://main1") == 6 && rec.acceptedCount("http://a2") == 6
	})
	if rec.acceptedCount("http://main2") != 0 {
		t.Fatalf("alternate of healthy target used: %d", rec.acceptedCount("http://main2"))
	}
}

func TestFleetAlternateNotUsedOnHTTP5xx(t *testing.T) {
	s := newFleetSender(alternateConfig([]string{"http://a1"}, [][]string{{"http://main"}}, time.Hour), time.Now)
	ctx, cancel := context.WithCancel(context.Background())
	defer func() { s.shutdown(0, cancel) }()
	rec := newAddrRecorder()
	rec.status["http://a1"] = 503

	s.tick(ctx, "b1", rec.send)
	waitFor(t, "retry on primary", func() bool { return rec.acceptedCount("http://a1") == 1 })
	if rec.callCount("http://main") != 0 || laneAddrIdx(s, 0) != 0 {
		t.Fatalf("5xx switched address: main calls=%d addrIdx=%d", rec.callCount("http://main"), laneAddrIdx(s, 0))
	}
}

func TestFleetAlternatePartialFailureStillNoFailover(t *testing.T) {
	s := newFleetSender(alternateConfig([]string{"http://healthy", "http://failed"}, [][]string{nil, {"http://failedalt"}}, time.Hour), time.Now)
	ctx, cancel := context.WithCancel(context.Background())
	defer func() { s.shutdown(0, cancel) }()
	rec := newAddrRecorder()
	rec.setDown("http://failed", true)
	rec.setDown("http://failedalt", true)

	for i := range 3 {
		s.tick(ctx, "batch"+strconv.Itoa(i), rec.send)
		time.Sleep(10 * time.Millisecond)
	}
	waitFor(t, "healthy deliveries", func() bool { return rec.acceptedCount("http://healthy") == 3 })
	waitFor(t, "failed target attempts", func() bool {
		return rec.callCount("http://failed")+rec.callCount("http://failedalt") >= 4
	})
	if s.activeSet() != "primary" {
		t.Fatalf("partial failure moved to %s", s.activeSet())
	}
}

func TestFleetAlternateAllFailTriggersFailover(t *testing.T) {
	s := newFleetSender(alternateConfig([]string{"http://a1"}, [][]string{{"http://main"}}, time.Hour), time.Now)
	ctx, cancel := context.WithCancel(context.Background())
	defer func() { s.shutdown(0, cancel) }()
	rec := newAddrRecorder()
	rec.setDown("http://a1", true)
	rec.setDown("http://main", true)

	s.tick(ctx, "b1", rec.send)
	waitFor(t, "fallback", func() bool { return s.activeSet() == "fallback" })
}

func TestParseFleetTargets(t *testing.T) {
	primaries, alternates, err := parseFleetTargets(" http://a1:31801/ | http://main:31801 | http://m2:1 , http://a2:31802 ")
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(primaries, []string{"http://a1:31801", "http://a2:31802"}) {
		t.Fatalf("primaries=%v", primaries)
	}
	if len(alternates) != 2 || !slices.Equal(alternates[0], []string{"http://main:31801", "http://m2:1"}) || len(alternates[1]) != 0 {
		t.Fatalf("alternates=%v", alternates)
	}
	primaries, alternates, err = parseFleetTargets("http://a,http://b")
	if err != nil || len(primaries) != 2 || len(alternates[0]) != 0 || len(alternates[1]) != 0 {
		t.Fatalf("plain targets: %v %v %v", primaries, alternates, err)
	}
	for _, raw := range []string{
		"http://a|", "|http://a", "http://a||http://b", "http://a|http://a", "http://a,http://a|http://b", "http://a|http://b,http://a",
		"http://a|ftp://b", "http://a|notaurl", "http://a,,http://b", "http://a|http://b|http://b",
	} {
		if _, _, err := parseFleetTargets(raw); err == nil {
			t.Errorf("parseFleetTargets(%q) succeeded", raw)
		}
	}
	cross := "http://A:31801|http://B:31801,http://B:31802|http://A:31802"
	primaries, alternates, err = parseFleetTargets(cross)
	if err != nil {
		t.Fatalf("cross config rejected: %v", err)
	}
	if !slices.Equal(primaries, []string{"http://A:31801", "http://B:31802"}) ||
		!slices.Equal(alternates[0], []string{"http://B:31801"}) || !slices.Equal(alternates[1], []string{"http://A:31802"}) {
		t.Fatalf("cross config parsed as %v %v", primaries, alternates)
	}
	if _, _, err := parseFleetTargets("http://a:1|http://x:1,http://b:1|http://x:1"); err != nil {
		t.Fatalf("shared alternate rejected: %v", err)
	}
	if _, err := parseTargets("http://a|http://b"); err == nil {
		t.Error("parseTargets accepted alternate syntax outside fleet mode")
	}
}

func TestFleetValidateTargetsWithAlternates(t *testing.T) {
	base := fleetConfig{targets: []string{"http://a1:1", "http://a2:2"}, alternates: [][]string{{"http://main:1"}, {"http://main:2"}}}
	if err := validateFleetTargets(base); err != nil {
		t.Fatalf("same host with different ports: %v", err)
	}
	cfg := base
	cfg.fallback = []string{"http://main:2"}
	if err := validateFleetTargets(cfg); err == nil || !strings.Contains(err.Error(), "both -targets and -fallback-targets") {
		t.Fatalf("alternate overlapping fallback: %v", err)
	}
	cfg = base
	cfg.alternates = [][]string{{"http://a1:1"}, nil}
	if err := validateFleetTargets(cfg); err == nil || !strings.Contains(err.Error(), "duplicate target host") {
		t.Fatalf("alternate equal to own primary: %v", err)
	}
	cfg = base
	cfg.alternates = [][]string{{"http://main:1", "http://main:1"}, nil}
	if err := validateFleetTargets(cfg); err == nil || !strings.Contains(err.Error(), "duplicate target host") {
		t.Fatalf("alternate repeated inside one target: %v", err)
	}
	cfg = base
	cfg.targets = []string{"http://a1:1", "http://a1:1"}
	if err := validateFleetTargets(cfg); err == nil || !strings.Contains(err.Error(), `duplicate target host "a1:1"`) {
		t.Fatalf("same primary twice: %v", err)
	}
	cfg = base
	cfg.fallback = []string{"http://main:1"}
	cfg.alternates = [][]string{{"http://other:1"}, {"http://main:1"}}
	if err := validateFleetTargets(cfg); err == nil {
		t.Fatalf("alternate overlapping fallback host accepted")
	}
	cfg = base
	cfg.alternates = [][]string{{"http://x:1"}, {"http://x:1"}}
	if err := validateFleetTargets(cfg); err != nil {
		t.Fatalf("shared alternate across targets: %v", err)
	}
}

func TestFleetValidateCrossAddressTargets(t *testing.T) {
	cfg := fleetConfig{
		targets:    []string{"http://A:31801", "http://B:31802"},
		alternates: [][]string{{"http://B:31801"}, {"http://A:31802"}},
	}
	cfg.fallback = []string{"http://backup:31801"}
	if err := validateFleetTargets(cfg); err != nil {
		t.Fatalf("cross config: %v", err)
	}
}

func TestFleetCrossAddressHostDown(t *testing.T) {
	const a1, a2, b1, b2 = "http://A:31801", "http://A:31802", "http://B:31801", "http://B:31802"
	cfg := alternateConfig([]string{a1, b2}, [][]string{{b1}, {a2}}, 40*time.Millisecond)
	if err := validateFleetTargets(cfg); err != nil {
		t.Fatal(err)
	}
	s := newFleetSender(cfg, time.Now)
	ctx, cancel := context.WithCancel(context.Background())
	defer func() { s.shutdown(0, cancel) }()
	rec := newAddrRecorder()
	rec.setDown(a1, true)
	rec.setDown(a2, true)

	for i := 1; i <= 3; i++ {
		s.tick(ctx, fmt.Sprintf("b%d", i), rec.send)
		waitFor(t, "target 1 via B", func() bool { return rec.acceptedCount(b1) == i })
		waitFor(t, "target 2 on primary", func() bool { return rec.acceptedCount(b2) == i })
	}
	if rec.callCount(a1) != 1 || rec.acceptedCount(a1) != 0 || rec.callCount(a2) != 0 || laneAddrIdx(s, 0) != 1 || laneAddrIdx(s, 1) != 0 {
		t.Fatalf("a1 calls=%d a2 calls=%d idx=%d,%d", rec.callCount(a1), rec.callCount(a2), laneAddrIdx(s, 0), laneAddrIdx(s, 1))
	}
	if s.activeSet() != "primary" {
		t.Fatalf("set=%s", s.activeSet())
	}

	rec.setDown(a1, false)
	rec.setDown(a2, false)
	time.Sleep(60 * time.Millisecond)
	s.tick(ctx, "b4", rec.send)
	waitFor(t, "return to primary", func() bool { return rec.acceptedCount(a1) == 1 })
	waitFor(t, "target 2 still primary", func() bool { return rec.acceptedCount(b2) == 4 })
	if rec.acceptedCount(b1) != 3 || laneAddrIdx(s, 0) != 0 {
		t.Fatalf("b1=%d idx=%d", rec.acceptedCount(b1), laneAddrIdx(s, 0))
	}
}
