package main

import (
	"bytes"
	"context"
	"flag"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestFleetFailoverAndProbeRecovery(t *testing.T) {
	c := newClock()
	f := newFleet(testIDs, c.now)
	cfg := fleetConfig{targets: []string{"http://a1", "http://a2"}, fallback: []string{"http://b"}, failoverAfter: 3, probeInterval: 15 * time.Second, interval: time.Second}
	r := newFleetSender(cfg, c.now)
	f.sender = r
	check := func(dispatch func(context.Context, func(context.Context, string) int), a1, a2 int, want string) {
		t.Helper()
		dispatch(context.Background(), func(_ context.Context, target string) int {
			switch target {
			case "http://a1":
				return a1
			case "http://a2":
				return a2
			default:
				return 202
			}
		})
		r.work.Wait()
		if got := r.activeSet(); got != want {
			t.Fatalf("active=%s want %s", got, want)
		}
	}
	tick := func(a1, a2 int, want string) { check(r.tick, a1, a2, want) }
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
	r := newFleetSender(fleetConfig{targets: []string{"http://user:secret@slow:8081", "http://fast"}, sendTimeout: 3 * time.Second, interval: time.Second}, c.now)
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
	send := func(ctx context.Context, target string) int {
		if strings.Contains(target, "slow") {
			if _, ok := ctx.Deadline(); !ok {
				t.Error("missing send deadline")
			}
			<-release
			return 0
		}
		fast <- struct{}{}
		return 202
	}
	for range 2 {
		r.tick(context.Background(), send)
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

func TestFleetStateSurvivesRestart(t *testing.T) {
	c := newClock()
	path := filepath.Join(t.TempDir(), "state.json")
	f := newFleet(testIDs, c.now)
	f.loadState(path)
	post(t, f, cmd("expired", testIDs[0], 4, "8", c.now().Add(time.Second)))
	post(t, f, cmd("keep", testIDs[0], 5, "2", c.now().Add(time.Minute)))
	c.add(2 * time.Second)
	f = newFleet(testIDs, c.now)
	f.loadState(path)
	if code, _ := post(t, f, cmd("stale", testIDs[0], 4, "5", c.now().Add(time.Minute))); code != 409 {
		t.Fatal(code)
	}
	if code, _ := post(t, f, cmd("expired", testIDs[0], 4, "5", c.now().Add(time.Minute))); code != 200 {
		t.Fatal(code)
	}
	if got := f.powerKW(testIDs[0], 12); got != 10 {
		t.Fatal(got)
	}
}

func TestEnvironmentFlagsExplicitValueWins(t *testing.T) {
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	fs.String("mode", "rate", "")
	interval := fs.Duration("interval", time.Second, "")
	listen := fs.String("listen", ":8080", "")
	t.Setenv("SOLARSIM_MODE", "fleet")
	t.Setenv("SOLARSIM_INTERVAL", "3s")
	t.Setenv("SOLARSIM_LISTEN", "127.0.0.1:0,127.0.0.1:1")
	if err := parseEnvFlags(fs, []string{"-listen=:9090"}); err != nil {
		t.Fatal(err)
	}
	if *interval != 3*time.Second || *listen != ":9090" {
		t.Fatalf("%v %s", *interval, *listen)
	}
}

func TestFleetEnvironmentValidatesTimeout(t *testing.T) {
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	fs.String("mode", "rate", "")
	fs.Duration("send-timeout", 3*time.Second, "")
	t.Setenv("SOLARSIM_MODE", "fleet")
	t.Setenv("SOLARSIM_SEND_TIMEOUT", "invalid")
	if err := parseEnvFlags(fs, nil); err == nil || err.Error() != "invalid value for SOLARSIM_SEND_TIMEOUT" {
		t.Fatalf("expected invalid fleet timeout error, got %v", err)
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

func TestFleetCommandStateWriteFailureCanRetry(t *testing.T) {
	c := newClock()
	dir := filepath.Join(t.TempDir(), "state")
	path := filepath.Join(dir, "fleet.json")
	f := newFleet(testIDs, c.now)
	f.loadState(path)
	body := cmd("retry", testIDs[0], 5, "2", c.now().Add(time.Minute))
	if code, _ := post(t, f, body); code != 500 {
		t.Fatal(code)
	}
	if got := f.powerKW(testIDs[0], 12); got != 12 {
		t.Fatal(got)
	}
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if code, _ := post(t, f, body); code != 200 {
		t.Fatal(code)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0600 {
		t.Fatal(info.Mode())
	}
}

func TestFleetCommandStateProtectsUnexpiredResultsAtCapacity(t *testing.T) {
	c := newClock()
	path := filepath.Join(t.TempDir(), "state.json")
	f := newFleet(testIDs, c.now)
	f.loadState(path)
	until := c.now().Add(time.Minute)
	old := cmd("old", testIDs[0], 1, "2", until)
	if code, _ := post(t, f, old); code != 200 {
		t.Fatal(code)
	}
	for i := 1; i < commandResultLimit-1; i++ {
		id := strconv.Itoa(i)
		f.resultOrder = append(f.resultOrder, id)
		f.results[id] = storedResult{ID: id, ReplayUntil: until.Add(time.Hour), cmdResult: cmdResult{200, "acked"}}
	}
	if code, _ := post(t, f, cmd("last-slot", testIDs[1], 2, "1", until)); code != 200 {
		t.Fatal(code)
	}

	f = newFleet(testIDs, c.now)
	f.loadState(path)
	var logs bytes.Buffer
	originalLog := log.Writer()
	log.SetOutput(io.MultiWriter(originalLog, &logs))
	defer log.SetOutput(originalLog)
	for _, id := range []string{"new", "another-new"} {
		if code, status := post(t, f, cmd(id, testIDs[0], 2, "1", until)); code != 500 || status != `{"status":"capacity"}` {
			t.Fatalf("new ID at capacity: %d %s", code, status)
		}
	}
	if len(f.results) != commandResultLimit || strings.Count(logs.String(), "WARN") != 1 {
		t.Fatalf("results=%d, logs=%s", len(f.results), logs.String())
	}
	for _, epoch := range []int{1, 0} {
		if code, status := post(t, f, cmd("old", testIDs[0], epoch, "2", until)); code != 200 || status != `{"status":"acked"}` {
			t.Fatalf("protected result at capacity: %d %s", code, status)
		}
	}
	if got := f.powerKW(testIDs[0], 12); got != 10 {
		t.Fatalf("capacity rejection or replay changed power: %v kW", got)
	}

	c.add(time.Minute + time.Hour)
	if code, status := post(t, f, cmd("new", testIDs[0], 2, "1", c.now().Add(time.Minute))); code != 200 || status != `{"status":"acked"}` {
		t.Fatalf("new ID after expiry: %d %s", code, status)
	}
	if len(f.results) != 1 {
		t.Fatalf("expired results retained: %d results", len(f.results))
	}
}

func TestFleetCorruptStateStartsEmpty(t *testing.T) {
	c := newClock()
	path := filepath.Join(t.TempDir(), "state.json")
	if err := os.WriteFile(path, []byte(`{"version":1,"max_epoch":{"plant-test-01":99},"results":[{}]}`), 0600); err != nil {
		t.Fatal(err)
	}
	f := newFleet(testIDs, c.now)
	f.loadState(path)
	if code, _ := post(t, f, cmd("first", testIDs[0], 1, "1", c.now().Add(time.Minute))); code != 200 {
		t.Fatal(code)
	}
}

func TestFleetRejectsOverlappingTargets(t *testing.T) {
	cfg := fleetConfig{targets: []string{"http://a"}, fallback: []string{"http://a"}, listen: "127.0.0.1:0", interval: time.Hour}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := runFleet(ctx, cfg, nil); err == nil || !strings.Contains(err.Error(), "both -targets and -fallback-targets") {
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
	cfg := fleetConfig{ids: testIDs, targets: []string{primary.URL}, fallback: []string{"http://127.0.0.1:1"}, listen: "127.0.0.1:0", interval: time.Minute, probeInterval: 25 * time.Millisecond, sendTimeout: time.Second, failoverAfter: 1}
	ctx, cancel := context.WithCancel(context.Background())
	readings := testReadings(t)
	done := make(chan error, 1)
	go func() { done <- runFleet(ctx, cfg, readings) }()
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
	s := newFleetSender(fleetConfig{targets: []string{"http://a"}, fallback: []string{"http://b"}, failoverAfter: 2, sendTimeout: time.Millisecond}, time.Now)
	send := func(ctx context.Context, _ string) int {
		<-ctx.Done()
		return 0
	}
	// Hold the first completion through a skipped tick.
	release := make(chan struct{})
	s.tick(context.Background(), func(ctx context.Context, target string) int {
		status := send(ctx, target)
		<-release
		return status
	})
	s.tick(context.Background(), send)
	close(release)
	s.work.Wait()
	if got := s.activeSet(); got != "primary" {
		t.Fatalf("one timeout changed active target set to %s", got)
	}
	s.tick(context.Background(), send)
	s.work.Wait()
	if got := s.activeSet(); got != "fallback" {
		t.Fatalf("two distinct timeouts left active target set at %s", got)
	}
}

func TestFleetProbeWhileFallbackSendIsInFlight(t *testing.T) {
	cfg := fleetConfig{targets: []string{"http://a"}, fallback: []string{"http://b"}, failoverAfter: 1, sendTimeout: time.Second}
	s := newFleetSender(cfg, time.Now)
	ctx := context.Background()
	s.tick(ctx, func(context.Context, string) int { return 500 })
	s.work.Wait()
	release := make(chan struct{})
	defer func() { close(release); s.work.Wait() }()
	started := make(chan struct{})
	s.tick(ctx, func(context.Context, string) int {
		close(started)
		<-release
		return 202
	})
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("fallback send did not start")
	}
	probed := make(chan string, 1)
	s.probe(ctx, func(_ context.Context, target string) int {
		probed <- target
		return 202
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

func TestFleetCommandDirectorySyncCanRetry(t *testing.T) {
	c := newClock()
	path := filepath.Join(t.TempDir(), "fleet.json")
	f := newFleet(testIDs, c.now)
	f.loadState(path)
	until := c.now().Add(time.Minute)
	older := cmd("older", testIDs[0], 4, "1", until)
	pending := cmd("pending", testIDs[0], 5, "2", until)
	next := cmd("next", testIDs[0], 6, "4", until)
	if code, _ := post(t, f, older); code != 200 {
		t.Fatal(code)
	}
	fail := true
	attempts := 0
	f.syncStateDir = func(dir string) error {
		attempts++
		if fail {
			return os.ErrPermission
		}
		return syncCommandStateDir(dir)
	}
	for _, body := range []string{pending, pending, older, next} {
		if code, status := post(t, f, body); code != 500 || status != `{"status":"error"}` {
			t.Fatalf("pending durability: %d %s", code, status)
		}
	}
	if attempts != 4 {
		t.Fatalf("directory sync attempted %d times, want 4", attempts)
	}
	if got := f.powerKW(testIDs[0], 12); got != 11 {
		t.Fatalf("unconfirmed curtailment applied: %v", got)
	}
	fail = false
	if code, status := post(t, f, pending); code != 200 || status != `{"status":"acked"}` {
		t.Fatalf("pending command retry: %d %s", code, status)
	}
	if attempts != 5 {
		t.Fatalf("retry rewrote or failed to sync pending snapshot: %d sync attempts", attempts)
	}
	if got := f.powerKW(testIDs[0], 12); got != 9 {
		t.Fatalf("confirmed curtailment was not applied once: %v", got)
	}
	if code, _ := post(t, f, next); code != 200 {
		t.Fatalf("new command after sync: %d", code)
	}
	f = newFleet(testIDs, c.now)
	f.loadState(path)
	if got := f.powerKW(testIDs[0], 12); got != 5 {
		t.Fatalf("restored power: %v", got)
	}
}

func TestFleetReplayWindowSurvivesWritesAndRestart(t *testing.T) {
	for _, pruneOnLoad := range []bool{false, true} {
		t.Run("prune_on_load="+strconv.FormatBool(pruneOnLoad), func(t *testing.T) {
			c := newClock()
			path := filepath.Join(t.TempDir(), "fleet.json")
			f := newFleet(testIDs, c.now)
			f.loadState(path)
			until := c.now().Add(time.Minute)
			assertPost := func(body string, want int, status string) {
				t.Helper()
				if code, got := post(t, f, body); code != want || got != status {
					t.Fatalf("got %d %s, want %d %s", code, got, want, status)
				}
			}
			original := cmd("old", testIDs[0], 1, "2", until)
			assertPost(original, 200, `{"status":"acked"}`)
			// Seed the size of the former count limit before writing a new result.
			for i := range 9999 {
				id := strconv.Itoa(i)
				f.resultOrder = append(f.resultOrder, id)
				f.results[id] = storedResult{ID: id, ReplayUntil: until.Add(time.Hour), cmdResult: cmdResult{200, "acked"}}
			}
			assertPost(cmd("newer", testIDs[0], 2, "1", until), 200, `{"status":"acked"}`)
			assertPost(original, 200, `{"status":"acked"}`)
			if got := f.powerKW(testIDs[0], 12); got != 9 {
				t.Fatalf("active command replay reapplied reduction: %v", got)
			}
			c.add(time.Hour)
			f = newFleet(testIDs, c.now)
			f.loadState(path)
			replay := cmd("old", testIDs[0], 1, "9", c.now().Add(time.Hour))
			assertPost(replay, 200, `{"status":"acked"}`)
			if got := f.powerKW(testIDs[0], 12); got != 12 {
				t.Fatalf("replaying during the grace period changed power: %v", got)
			}
			c.add(time.Minute)
			if pruneOnLoad {
				f = newFleet(testIDs, c.now)
				f.loadState(path)
			} else {
				assertPost(cmd("trigger", testIDs[1], 1, "1", c.now().Add(time.Minute)), 200, `{"status":"acked"}`)
			}
			if _, found := f.results["old"]; found {
				t.Fatal("expired replay result was not pruned")
			}
			assertPost(replay, 409, `{"status":"stale_epoch"}`)
		})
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
	cfg := fleetConfig{targets: []string{a, b}, fallback: []string{"http://backup"}, sendTimeout: 10 * time.Second, failoverAfter: 3}
	s := newFleetSender(cfg, time.Now)
	ctx, cancel := context.WithCancel(context.Background())
	defer func() { cancel(); s.work.Wait() }()
	release := map[string]chan struct{}{a: make(chan struct{}, 1), b: make(chan struct{}, 1)}
	send := func(ctx context.Context, target string) int {
		select {
		case <-release[target]:
			return http.StatusServiceUnavailable
		case <-ctx.Done():
			return 0
		}
	}

	// Each tick after the first skips the target whose previous request is held.
	for i, target := range []string{a, b, a, b, a, b} {
		s.tick(ctx, send)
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
	s := newFleetSender(fleetConfig{targets: []string{"http://healthy", "http://failed"}, fallback: []string{"http://backup"}, sendTimeout: 5 * time.Second, failoverAfter: 2}, time.Now)
	release := make(chan struct{}, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer func() { cancel(); s.work.Wait() }()
	failed := make(chan struct{}, 3)
	send := func(ctx context.Context, target string) int {
		if target == "http://healthy" {
			select {
			case <-release:
				return 202
			case <-ctx.Done():
				return 0
			}
		}
		failed <- struct{}{}
		return 503
	}
	for range 3 {
		s.tick(ctx, send)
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

func TestFleetRestartRequiresDirectorySync(t *testing.T) {
	c := newClock()
	p := filepath.Join(t.TempDir(), "state")
	a := testIDs[0]
	f := newFleet(testIDs, c.now)
	f.loadState(p)
	until := c.now().Add(time.Minute)
	cached := cmd("cached", testIDs[1], 1, "1", until)
	if code, _ := post(t, f, cached); code != 200 {
		t.Fatal(code)
	}
	fail := true
	calls := 0
	syncDir := func(dir string) error {
		calls++
		if fail {
			return os.ErrPermission
		}
		return syncCommandStateDir(dir)
	}
	f.syncStateDir = syncDir
	x := cmd("x", a, 3, "2", until)
	y := cmd("y", a, 4, "1", until)
	if code, status := post(t, f, x); code != 500 || status != `{"status":"error"}` {
		t.Fatalf("initial sync failure: %d %s", code, status)
	}

	f = newFleet(testIDs, c.now)
	f.syncStateDir = syncDir
	f.loadState(p)
	for _, body := range []string{x, cached, y, x} {
		if code, status := post(t, f, body); code != 500 || status != `{"status":"error"}` {
			t.Fatalf("restart with failing directory sync: %d %s after %d sync attempts", code, status, calls)
		}
	}
	if got := f.powerKW(a, 12); got != 10 {
		t.Fatalf("loaded restriction changed while pending: %v kW", got)
	}
	fail = false
	for _, body := range []string{x, cached, x} {
		if code, status := post(t, f, body); code != 200 || status != `{"status":"acked"}` {
			t.Fatalf("replay after directory sync: %d %s", code, status)
		}
	}
	if got := f.powerKW(a, 12); got != 10 || f.counts["acked"] != 0 || calls != 6 {
		t.Fatalf("replay changed power or recorded a new command: power=%v acked=%d sync attempts=%d", got, f.counts["acked"], calls)
	}
	if code, _ := post(t, f, y); code != 200 {
		t.Fatalf("new command after recovery: %d", code)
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
				ids: testIDs, targets: []string{primary.URL, peer.URL}, fallback: []string{fallback.URL},
				listen: "127.0.0.1:0", interval: 150 * time.Millisecond, probeInterval: time.Hour,
				sendTimeout: 100 * time.Millisecond, failoverAfter: 2,
			}
			readings := testReadings(t)
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() { done <- runFleet(ctx, cfg, readings) }()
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

func TestFleetPendingResultExpiresBeforeFirstRetry(t *testing.T) {
	c := newClock()
	f := newFleet(testIDs, c.now)
	f.loadState(filepath.Join(t.TempDir(), "state"))
	f.syncStateDir = func(string) error { return os.ErrPermission }
	validUntil := c.now().Add(time.Minute)
	if code, body := post(t, f, cmd("id", testIDs[0], 4, "2", validUntil)); code != http.StatusInternalServerError {
		t.Fatalf("pending sync got %d %s, want 500", code, body)
	}

	c.add(time.Hour + time.Minute)
	f.syncStateDir = syncCommandStateDir
	if code, body := post(t, f, cmd("id", testIDs[0], 3, "1", c.now().Add(time.Minute))); code != http.StatusConflict {
		t.Fatalf("expired ID with stale epoch got %d %s, want 409", code, body)
	}
}
