package main

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type batchRecorder struct {
	*addrRecorder
	batchMu sync.Mutex
	batches map[string]int
}

func newBatchRecorder() *batchRecorder {
	return &batchRecorder{addrRecorder: newAddrRecorder(), batches: map[string]int{}}
}

func (r *batchRecorder) sender(lanePrefix map[string]string, batch string) func(context.Context, string) sendResult {
	return func(ctx context.Context, target string) sendResult {
		res := r.send(ctx, target)
		if res.status == http.StatusAccepted {
			r.batchMu.Lock()
			r.batches[lanePrefix[target]+batch]++
			r.batchMu.Unlock()
		}
		return res
	}
}

type stepClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *stepClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *stepClock) add(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

func queuedCount(s *fleetSender, i int) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.lanes[i].queue)
}

func TestFleetFailoverCrossConfigBackoffLongerThanProbe(t *testing.T) {
	const a1, a1alt, b2, b2alt = "http://10.0.0.1:31801", "http://10.0.0.2:31801", "http://10.0.0.2:31802", "http://10.0.0.1:31802"
	lanes := map[string]string{a1: "t1/", a1alt: "t1/", b2: "t2/", b2alt: "t2/"}
	cfg := alternateConfig([]string{a1, b2}, [][]string{{a1alt}, {b2alt}}, 15*time.Second)
	cfg.fallback = nil
	cfg.retryBackoffMax = 30 * time.Second
	c := &stepClock{t: time.Date(2026, 12, 16, 9, 35, 0, 0, time.UTC)}
	s := newFleetSender(cfg, c.now)
	ctx, cancel := context.WithCancel(context.Background())
	defer func() { s.shutdown(0, cancel) }()
	rec := newBatchRecorder()
	step := func(batch string) {
		t.Helper()
		c.add(34 * time.Second)
		s.tick(ctx, batch, rec.sender(lanes, batch))
		waitForLanesIdle(t, s)
	}
	expectCalls := func(when string, primary, alternate int) {
		t.Helper()
		if rec.callCount(b2) != primary || rec.callCount(b2alt) != alternate {
			t.Fatalf("%s: primary calls=%d alternate calls=%d want %d and %d", when, rec.callCount(b2), rec.callCount(b2alt), primary, alternate)
		}
	}

	rec.setDown(b2, true)
	rec.setDown(b2alt, true)
	step("b1")
	expectCalls("first attempt", 1, 1)
	step("b2")
	expectCalls("34s later", 2, 2)
	if queuedCount(s, 1) != 2 {
		t.Fatalf("queued=%d want 2", queuedCount(s, 1))
	}

	rec.setDown(b2alt, false)
	step("b3")
	waitFor(t, "queue drained via alternate", func() bool { return queuedCount(s, 1) == 0 })
	waitForLanesIdle(t, s)
	expectCalls("alternate recovered", 3, 5)
	step("b4")
	expectCalls("primary re-probed first, alternate in the same attempt", 4, 6)

	rec.setDown(b2alt, true)
	step("b5")
	expectCalls("both down", 5, 7)
	if queuedCount(s, 1) != 1 {
		t.Fatalf("queued=%d want 1", queuedCount(s, 1))
	}
	rec.setDown(b2, false)
	step("b6")
	waitFor(t, "queue drained via primary", func() bool { return queuedCount(s, 1) == 0 })

	rec.batchMu.Lock()
	defer rec.batchMu.Unlock()
	for _, batch := range []string{"b1", "b2", "b3", "b4", "b5", "b6"} {
		for _, lane := range []string{"t1/", "t2/"} {
			if got := rec.batches[lane+batch]; got != 1 {
				t.Errorf("%s%s delivered %d times", lane, batch, got)
			}
		}
	}
	if rec.callCount(a1) != 6 || rec.callCount(a1alt) != 0 {
		t.Errorf("target 1 affected: primary=%d alternate=%d", rec.callCount(a1), rec.callCount(a1alt))
	}
}

func TestFleetFailoverTimeoutAndRefusedWithinFirstAttempt(t *testing.T) {
	var hung, accepted atomic.Int32
	release := make(chan struct{})
	hang := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		hung.Add(1)
		_, _ = io.Copy(io.Discard, r.Body)
		<-release
	}))
	defer hang.Close()
	defer close(release)
	refused := httptest.NewServer(http.NotFoundHandler())
	refused.Close()
	ok := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		accepted.Add(1)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer ok.Close()

	cfg := alternateConfig([]string{hang.URL}, [][]string{{refused.URL, ok.URL}}, time.Hour)
	cfg.sendTimeout = 200 * time.Millisecond
	cfg.retryBackoffMax = 30 * time.Second
	cfg.failoverAfter = 1
	s := newFleetSender(cfg, time.Now)
	ctx, cancel := context.WithCancel(context.Background())
	defer func() { s.shutdown(0, cancel) }()
	client := &http.Client{}
	s.tick(ctx, "b1", func(reqCtx context.Context, target string) sendResult {
		return sendFleetBatch(reqCtx, client, target, "none", []byte("x"))
	})
	waitFor(t, "delivery through the last alternate", func() bool { return accepted.Load() == 1 && queuedCount(s, 0) == 0 })
	if hung.Load() != 1 || s.activeSet() != "primary" || laneAddrIdx(s, 0) != 2 {
		t.Fatalf("hung=%d set=%s addrIdx=%d", hung.Load(), s.activeSet(), laneAddrIdx(s, 0))
	}
}

func TestFleetFailoverStopsAfterAcceptedResponse(t *testing.T) {
	var alternate atomic.Int32
	truncated := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "2")
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte("x"))
	}))
	defer truncated.Close()
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		alternate.Add(1)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer other.Close()

	cfg := alternateConfig([]string{truncated.URL}, [][]string{{other.URL}}, time.Hour)
	cfg.retryBackoffMax = 30 * time.Second
	s := newFleetSender(cfg, time.Now)
	ctx, cancel := context.WithCancel(context.Background())
	defer func() { s.shutdown(0, cancel) }()
	client := &http.Client{}
	s.tick(ctx, "b1", func(reqCtx context.Context, target string) sendResult {
		return sendFleetBatch(reqCtx, client, target, "none", []byte("x"))
	})
	waitForLanesIdle(t, s)
	if alternate.Load() != 0 || laneAddrIdx(s, 0) != 0 {
		t.Fatalf("alternate=%d addrIdx=%d after an accepted status", alternate.Load(), laneAddrIdx(s, 0))
	}
}
