package main

import (
	"context"
	"flag"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestFleetFailoverAndProbeRecovery(t *testing.T) {
	c := newClock()
	f := newFleet(testIDs, c.now)
	cfg := fleetConfig{targets: []string{"http://a1", "http://a2"}, fallback: []string{"http://b"}, failoverAfter: 3, probeInterval: 15 * time.Second, interval: time.Second}
	r := newFleetSender(cfg, c.now)
	f.sender = r
	tick := func(a1, a2 int, want string) {
		t.Helper()
		r.tick(context.Background(), func(_ context.Context, target string) int {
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
	tick(0, 500, "primary")
	tick(0, 202, "primary")
	tick(0, 500, "primary")
	tick(0, 500, "primary")
	tick(0, 500, "fallback")
	tick(202, 202, "fallback")
	for _, status := range []int{202, 500, 202} {
		c.add(15 * time.Second)
		tick(status, 500, "fallback")
	}
	c.add(15 * time.Second)
	tick(202, 500, "primary")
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
			busy := r.inflight["http://fast"] != nil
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
	interval := fs.Duration("interval", time.Second, "")
	listen := fs.String("listen", ":8080", "")
	t.Setenv("SOLARSIM_INTERVAL", "3s")
	t.Setenv("SOLARSIM_LISTEN", "127.0.0.1:0,127.0.0.1:1")
	if err := parseEnvFlags(fs, []string{"-listen=:9090"}); err != nil {
		t.Fatal(err)
	}
	if *interval != 3*time.Second || *listen != ":9090" {
		t.Fatalf("%v %s", *interval, *listen)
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

func TestFleetCommandStateDropsOldestResult(t *testing.T) {
	c := newClock()
	path := filepath.Join(t.TempDir(), "state.json")
	f := newFleet(testIDs, c.now)
	f.loadState(path)
	until := c.now().Add(time.Minute)
	if code, _ := post(t, f, cmd("old", testIDs[0], 1, "1", until)); code != 200 {
		t.Fatal(code)
	}
	for i := 1; i < commandResultLimit; i++ {
		id := strconv.Itoa(i)
		f.resultOrder = append(f.resultOrder, id)
		f.results[id] = cmdResult{200, "acked"}
	}
	if code, _ := post(t, f, cmd("new", testIDs[0], 2, "1", until)); code != 200 {
		t.Fatal(code)
	}
	f = newFleet(testIDs, c.now)
	f.loadState(path)
	if len(f.results) != commandResultLimit {
		t.Fatal(len(f.results))
	}
	if code, _ := post(t, f, cmd("old", testIDs[0], 1, "1", until)); code != 409 {
		t.Fatal(code)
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
