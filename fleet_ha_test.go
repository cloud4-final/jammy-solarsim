package main

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestFleetFailoverAndProbeRecovery(t *testing.T) {
	c := newClock()
	f := newFleet(testIDs, c.now)
	cfg := fleetConfig{deliveryConfig: deliveryConfig{fallback: []string{"http://b"}, failoverAfter: 3, probeInterval: 15 * time.Second}, targets: []string{"http://a1", "http://a2"}, interval: time.Second}
	r := newFleetSender(cfg, c.now)
	f.sender = r
	check := func(dispatch func(context.Context, func(context.Context, string) sendResult), a1, a2 int, want string) {
		t.Helper()
		dispatch(context.Background(), func(_ context.Context, target string) sendResult {
			switch target {
			case "http://a1":
				return sendResult{status: a1}
			case "http://a2":
				return sendResult{status: a2}
			default:
				return sendResult{status: 202}
			}
		})
		r.work.Wait()
		if got := r.activeSet(); got != want {
			t.Fatalf("active=%s want %s", got, want)
		}
	}
	tick := func(a1, a2 int, want string) {
		check(func(ctx context.Context, send func(context.Context, string) sendResult) {
			r.tick(ctx, "batch", send)
		}, a1, a2, want)
	}
	tick(0, 500, "primary")
	tick(0, 202, "primary")
	tick(0, 500, "primary")
	tick(0, 500, "primary")
	tick(0, 500, "fallback")
	tick(202, 202, "fallback")
	for _, status := range []int{202, 500, 202} {
		check(r.probe, status, 500, "fallback")
	}
	check(r.probe, 202, 500, "primary")
}

func TestFleetSlowTargetIsolationAndReadiness(t *testing.T) {
	c := newClock()
	f := newFleet(testIDs, c.now)
	r := newFleetSender(fleetConfig{deliveryConfig: deliveryConfig{sendTimeout: 3 * time.Second}, targets: []string{"http://user:secret@slow:8081", "http://fast"}, interval: time.Second}, c.now)
	f.sender = r
	mux := newFleetMux(f, true)
	get := func(path string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		return rec
	}
	if got := get("/readyz").Code; got != 503 {
		t.Fatal(got)
	}
	release := make(chan struct{})
	defer func() { close(release); r.work.Wait() }()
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
		r.tick(context.Background(), "batch", send)
		select {
		case <-fast:
		case <-time.After(time.Second):
			t.Fatal("slow target blocked fast target")
		}
		deadline := time.Now().Add(time.Second)
		for {
			r.mu.Lock()
			busy := r.inflight["http://fast"]
			r.mu.Unlock()
			if !busy {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("fast result did not complete")
			}
			time.Sleep(time.Millisecond)
		}
	}
	if got := get("/readyz").Code; got != 200 {
		t.Fatal(got)
	}
	metrics := get("/metrics").Body.String()
	if !strings.Contains(metrics, `jammy_solarsim_send_total{target="slow:8081",result="skipped"} 1`) || strings.Contains(metrics, "secret") {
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
	cfg := fleetConfig{deliveryConfig: deliveryConfig{fallback: []string{"http://127.0.0.1:1"}, probeInterval: 25 * time.Millisecond, sendTimeout: time.Second, failoverAfter: 1}, ids: testIDs, csvPath: fleetTestCSV, producerID: "solarsim", targets: []string{primary.URL}, listen: "127.0.0.1:0", interval: time.Minute}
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

func TestFleetSkippedTicksDoNotCountAsFailedAttempts(t *testing.T) {
	s := newFleetSender(fleetConfig{deliveryConfig: deliveryConfig{fallback: []string{"http://b"}, failoverAfter: 2, sendTimeout: time.Millisecond}, targets: []string{"http://a"}}, time.Now)
	send := func(ctx context.Context, _ string) sendResult {
		<-ctx.Done()
		return sendResult{}
	}
	// Hold the first completion through a skipped tick.
	release := make(chan struct{})
	s.tick(context.Background(), "batch", func(ctx context.Context, target string) sendResult {
		status := send(ctx, target)
		<-release
		return status
	})
	s.tick(context.Background(), "batch", send)
	close(release)
	s.work.Wait()
	if got := s.activeSet(); got != "primary" {
		t.Fatalf("one timeout changed active target set to %s", got)
	}
	s.tick(context.Background(), "batch", send)
	s.work.Wait()
	if got := s.activeSet(); got != "fallback" {
		t.Fatalf("two distinct timeouts left active target set at %s", got)
	}
}

func TestFleetProbeWhileFallbackSendIsInFlight(t *testing.T) {
	cfg := fleetConfig{deliveryConfig: deliveryConfig{fallback: []string{"http://b"}, failoverAfter: 1, sendTimeout: time.Second}, targets: []string{"http://a"}}
	s := newFleetSender(cfg, time.Now)
	ctx := context.Background()
	s.tick(ctx, "batch", func(context.Context, string) sendResult { return sendResult{status: 500} })
	s.work.Wait()
	release := make(chan struct{})
	defer func() { close(release); s.work.Wait() }()
	started := make(chan struct{})
	s.tick(ctx, "batch", func(context.Context, string) sendResult {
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
		busy := s.inflight[target]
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
	cfg := fleetConfig{deliveryConfig: deliveryConfig{fallback: []string{"http://backup"}, sendTimeout: 10 * time.Second, failoverAfter: 3}, targets: []string{a, b}}
	s := newFleetSender(cfg, time.Now)
	ctx, cancel := context.WithCancel(context.Background())
	defer func() { cancel(); s.work.Wait() }()
	release := map[string]chan struct{}{a: make(chan struct{}, 1), b: make(chan struct{}, 1)}
	send := func(ctx context.Context, target string) sendResult {
		select {
		case <-release[target]:
			return sendResult{status: http.StatusServiceUnavailable}
		case <-ctx.Done():
			return sendResult{}
		}
	}

	// Each tick after the first skips the target whose previous request is held.
	for i, target := range []string{a, b, a, b, a, b} {
		s.tick(ctx, "batch", send)
		release[target] <- struct{}{}
		waitForFleetTarget(t, s, target)
		want := "primary"
		if i == 5 {
			want = "fallback"
		}
		if got := s.activeSet(); got != want {
			t.Fatalf("after completion %d, active=%s want %s", i+1, got, want)
		}
	}
}

func TestFleetPartialFailureDoesNotTriggerFailover(t *testing.T) {
	s := newFleetSender(fleetConfig{deliveryConfig: deliveryConfig{fallback: []string{"http://backup"}, sendTimeout: 5 * time.Second, failoverAfter: 2}, targets: []string{"http://healthy", "http://failed"}}, time.Now)
	release := make(chan struct{}, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer func() { cancel(); s.work.Wait() }()
	failed := make(chan struct{}, 3)
	send := func(ctx context.Context, target string) sendResult {
		if target == "http://healthy" {
			select {
			case <-release:
				return sendResult{status: 202}
			case <-ctx.Done():
				return sendResult{}
			}
		}
		failed <- struct{}{}
		return sendResult{status: 503}
	}
	for range 3 {
		s.tick(ctx, "batch", send)
		select {
		case <-failed:
		case <-time.After(time.Second):
			t.Fatal("failed target did not send")
		}
		waitForFleetTarget(t, s, "http://failed")
		if got := s.activeSet(); got != "primary" {
			t.Fatalf("while healthy target was in flight, active=%s want primary", got)
		}
	}
	release <- struct{}{}
	s.work.Wait()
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
				deliveryConfig: deliveryConfig{fallback: []string{fallback.URL}, probeInterval: time.Hour, sendTimeout: 100 * time.Millisecond, failoverAfter: 2},
				csvPath:        fleetTestCSV, producerID: "solarsim",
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
