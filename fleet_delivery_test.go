package main

import (
	"bytes"
	"context"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/cloud4-final/jammy-solarsim/pb/jammyv1"
	"github.com/klauspost/compress/zstd"
	"google.golang.org/protobuf/proto"
)

func metricsString(f *fleet) string {
	var b strings.Builder
	f.sender.writeMetrics(&b)
	return b.String()
}

func TestDeliveryRetryAfterSameBatchAndBytes(t *testing.T) {
	var mu sync.Mutex
	var bodies [][]byte
	var batchIDs []string
	var times []time.Time
	var count atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var b pb.EventBatch
		_ = proto.Unmarshal(body, &b)
		mu.Lock()
		bodies = append(bodies, body)
		batchIDs = append(batchIDs, b.BatchId)
		times = append(times, time.Now())
		mu.Unlock()
		if count.Add(1) <= 3 {
			w.Header().Set("Retry-After", "2")
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	cfg := fleetConfig{
		targets: []string{srv.URL},
		deliveryConfig: deliveryConfig{
			sendTimeout:     time.Second,
			retryBuffer:     10,
			retryMaxAge:     time.Minute,
			retryBackoffMax: 30 * time.Second,
		},
	}
	f := newFleet(testIDs, time.Now)
	s := newFleetSender(cfg, f.now)
	f.sender = s
	ctx, cancel := context.WithCancel(context.Background())
	defer func() { s.shutdown(0, cancel) }()

	batch := &pb.EventBatch{BatchId: "b-retry-1", ProducerId: "solarsim"}
	raw, _ := proto.MarshalOptions{Deterministic: true}.Marshal(batch)
	client := srv.Client()

	s.tick(ctx, batch.BatchId, func(reqCtx context.Context, target string) sendResult {
		return sendFleetBatch(reqCtx, client, target, "none", raw)
	})

	deadline := time.Now().Add(10 * time.Second)
	for {
		if count.Load() >= 4 {
			mu.Lock()
			done := len(bodies) == 4
			mu.Unlock()
			if done {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected 4 attempts, got %d", count.Load())
		}
		time.Sleep(20 * time.Millisecond)
	}
	waitForLanesIdle(t, s)

	mu.Lock()
	defer mu.Unlock()
	for i := 1; i < len(bodies); i++ {
		if batchIDs[i] != batchIDs[0] {
			t.Fatalf("attempt %d batch_id=%q want %q", i, batchIDs[i], batchIDs[0])
		}
		if !bytes.Equal(bodies[i], bodies[0]) {
			t.Fatalf("attempt %d body bytes differed", i)
		}
		gap := times[i].Sub(times[i-1])
		if gap < 1500*time.Millisecond || gap > 3*time.Second {
			t.Fatalf("attempt %d retry gap=%s want ~2s", i, gap)
		}
	}

	u, _ := url.Parse(srv.URL)
	m := metricsString(f)
	if !strings.Contains(m, `jammy_solarsim_batches_delivered_total{target="`+u.Host+`"} 1`) {
		t.Fatalf("expected delivered=1, got:\n%s", m)
	}
	for _, reason := range dropReasons {
		want := `jammy_solarsim_batches_dropped_total{target="` + u.Host + `",reason="` + reason + `"} 0`
		if !strings.Contains(m, want) {
			t.Fatalf("expected drop 0 for %s, got:\n%s", reason, m)
		}
	}
}

func TestDeliveryResponseClassification(t *testing.T) {
	t.Run("429_timeout_network_retry", func(t *testing.T) {
		var attempt atomic.Int32
		handlerDone := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := attempt.Add(1)
			switch n {
			case 1:
				w.WriteHeader(http.StatusTooManyRequests)
			case 2:
				select {
				case <-r.Context().Done():
				case <-handlerDone:
				}
			default:
				w.WriteHeader(http.StatusAccepted)
			}
		}))
		defer srv.Close()
		defer close(handlerDone)

		cfg := fleetConfig{
			targets: []string{srv.URL},
			deliveryConfig: deliveryConfig{
				sendTimeout:     60 * time.Millisecond,
				retryBackoffMax: 5 * time.Millisecond,
			},
		}
		f := newFleet(testIDs, time.Now)
		s := newFleetSender(cfg, f.now)
		f.sender = s
		ctx, cancel := context.WithCancel(context.Background())
		defer func() { s.shutdown(0, cancel) }()

		client := srv.Client()
		s.tick(ctx, "b-class", func(reqCtx context.Context, target string) sendResult {
			return sendFleetBatch(reqCtx, client, target, "none", []byte("x"))
		})

		deadline := time.Now().Add(2 * time.Second)
		for attempt.Load() < 3 {
			if time.Now().After(deadline) {
				t.Fatalf("expected 3 attempts, got %d", attempt.Load())
			}
			time.Sleep(10 * time.Millisecond)
		}
		waitForLanesIdle(t, s)

		u, _ := url.Parse(srv.URL)
		m := metricsString(f)
		if !strings.Contains(m, `jammy_solarsim_send_attempts_total{target="`+u.Host+`",result="retry",code="429"} 1`) ||
			!strings.Contains(m, `jammy_solarsim_send_attempts_total{target="`+u.Host+`",result="retry",code="timeout"} 1`) ||
			!strings.Contains(m, `jammy_solarsim_batches_delivered_total{target="`+u.Host+`"} 1`) {
			t.Fatalf("unexpected metrics:\n%s", m)
		}
	})

	t.Run("network_error_retries_then_succeeds", func(t *testing.T) {
		f := newFleet(testIDs, time.Now)
		s := newFleetSender(fleetConfig{
			targets:        []string{"http://127.0.0.1:1"},
			deliveryConfig: deliveryConfig{sendTimeout: 50 * time.Millisecond, retryBackoffMax: 5 * time.Millisecond},
		}, f.now)
		f.sender = s
		ctx, cancel := context.WithCancel(context.Background())
		defer func() { s.shutdown(0, cancel) }()

		var n atomic.Int32
		s.tick(ctx, "b-net", func(context.Context, string) sendResult {
			if n.Add(1) == 1 {
				return sendResult{}
			}
			return sendResult{status: http.StatusAccepted}
		})

		deadline := time.Now().Add(time.Second)
		for n.Load() < 2 {
			if time.Now().After(deadline) {
				t.Fatal("network error did not retry")
			}
			time.Sleep(5 * time.Millisecond)
		}
		waitForLanesIdle(t, s)
		m := metricsString(f)
		if !strings.Contains(m, `jammy_solarsim_send_attempts_total{target="127.0.0.1:1",result="retry",code="network"} 1`) ||
			!strings.Contains(m, `jammy_solarsim_batches_delivered_total{target="127.0.0.1:1"} 1`) {
			t.Fatalf("unexpected metrics:\n%s", m)
		}
	})

	t.Run("400_413_rejected_immediately", func(t *testing.T) {
		for _, code := range []int{http.StatusBadRequest, http.StatusRequestEntityTooLarge} {
			f := newFleet(testIDs, time.Now)
			s := newFleetSender(fleetConfig{
				targets:        []string{"http://t1"},
				deliveryConfig: deliveryConfig{sendTimeout: time.Second},
			}, f.now)
			f.sender = s
			ctx, cancel := context.WithCancel(context.Background())
			defer func() { s.shutdown(0, cancel) }()

			var calls atomic.Int32
			s.tick(ctx, "b-rej", func(context.Context, string) sendResult {
				calls.Add(1)
				return sendResult{status: code}
			})
			waitForLanesIdle(t, s)
			if calls.Load() != 1 {
				t.Fatalf("code %d retried %d times", code, calls.Load())
			}
			m := metricsString(f)
			if !strings.Contains(m, `jammy_solarsim_batches_dropped_total{target="t1",reason="rejected"} 1`) ||
				!strings.Contains(m, `jammy_solarsim_send_attempts_total{target="t1",result="rejected",code="4xx"} 1`) {
				t.Fatalf("code %d unexpected metrics:\n%s", code, m)
			}
		}
	})
}

func TestDeliveryBufferFullDropsOldest(t *testing.T) {
	f := newFleet(testIDs, time.Now)
	s := newFleetSender(fleetConfig{
		targets: []string{"http://t1"},
		deliveryConfig: deliveryConfig{
			sendTimeout: time.Second,
			retryBuffer: 3,
		},
	}, f.now)
	f.sender = s
	ctx, cancel := context.WithCancel(context.Background())
	defer func() { s.shutdown(0, cancel) }()

	releaseFirst := make(chan struct{})
	var mu sync.Mutex
	var delivered []string

	makeSend := func(id string) func(context.Context, string) sendResult {
		return func(context.Context, string) sendResult {
			if id == "b1" {
				<-releaseFirst
			}
			mu.Lock()
			delivered = append(delivered, id)
			mu.Unlock()
			return sendResult{status: http.StatusAccepted}
		}
	}

	// b1 is inflight; b2, b3 fill buffer (len=3); b4 evicts b2; b5 evicts b3.
	for _, id := range []string{"b1", "b2", "b3", "b4", "b5"} {
		s.tick(ctx, id, makeSend(id))
	}
	close(releaseFirst)

	deadline := time.Now().Add(time.Second)
	for {
		mu.Lock()
		n := len(delivered)
		mu.Unlock()
		if n == 3 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("delivered=%v want 3 items", delivered)
		}
		time.Sleep(5 * time.Millisecond)
	}
	waitForLanesIdle(t, s)

	mu.Lock()
	got := strings.Join(delivered, ",")
	mu.Unlock()
	if got != "b1,b4,b5" {
		t.Fatalf("delivered=%s want b1,b4,b5", got)
	}
	m := metricsString(f)
	if !strings.Contains(m, `jammy_solarsim_batches_dropped_total{target="t1",reason="buffer_full"} 2`) {
		t.Fatalf("expected buffer_full=2, got:\n%s", m)
	}
}

func TestDeliveryMaxAgeDropsExpired(t *testing.T) {
	c := newClock()
	f := newFleet(testIDs, c.now)
	s := newFleetSender(fleetConfig{
		targets: []string{"http://t1"},
		deliveryConfig: deliveryConfig{
			sendTimeout:     time.Second,
			retryBuffer:     10,
			retryMaxAge:     time.Minute,
			retryBackoffMax: 30 * time.Second,
		},
	}, c.now)
	f.sender = s
	ctx, cancel := context.WithCancel(context.Background())
	defer func() { s.shutdown(0, cancel) }()

	s.tick(ctx, "old-batch", func(context.Context, string) sendResult {
		return sendResult{status: http.StatusServiceUnavailable}
	})
	waitForLanesIdle(t, s)

	c.add(2 * time.Minute)
	var gotIDs []string
	s.tick(ctx, "fresh-batch", func(context.Context, string) sendResult {
		gotIDs = append(gotIDs, "fresh-batch")
		return sendResult{status: http.StatusAccepted}
	})
	waitForLanesIdle(t, s)

	if len(gotIDs) != 1 || gotIDs[0] != "fresh-batch" {
		t.Fatalf("gotIDs=%v", gotIDs)
	}
	m := metricsString(f)
	if !strings.Contains(m, `jammy_solarsim_batches_dropped_total{target="t1",reason="max_age"} 1`) {
		t.Fatalf("expected max_age=1, got:\n%s", m)
	}
}

func TestDeliveryOneTargetDownRecoveryOrderAndIsolation(t *testing.T) {
	f := newFleet(testIDs, time.Now)
	s := newFleetSender(fleetConfig{
		targets: []string{"http://t1", "http://t2"},
		deliveryConfig: deliveryConfig{
			sendTimeout:     time.Second,
			retryBuffer:     20,
			retryMaxAge:     time.Minute,
			retryBackoffMax: 10 * time.Millisecond,
		},
	}, f.now)
	f.sender = s
	ctx, cancel := context.WithCancel(context.Background())
	defer func() { s.shutdown(0, cancel) }()

	var t1Down atomic.Bool
	t1Down.Store(true)
	var mu sync.Mutex
	got := map[string][]string{}

	for _, id := range []string{"b1", "b2", "b3", "b4"} {
		batchID := id
		s.tick(ctx, batchID, func(_ context.Context, target string) sendResult {
			if target == "http://t1" && t1Down.Load() {
				return sendResult{status: http.StatusServiceUnavailable}
			}
			mu.Lock()
			got[target] = append(got[target], batchID)
			mu.Unlock()
			return sendResult{status: http.StatusAccepted}
		})
	}

	// t2 should deliver all 4 immediately while t1 is down.
	deadline := time.Now().Add(time.Second)
	for {
		mu.Lock()
		n := len(got["http://t2"])
		mu.Unlock()
		if n == 4 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("t2 did not deliver all 4 while t1 was down: %v", got["http://t2"])
		}
		time.Sleep(5 * time.Millisecond)
	}

	// Recover t1; all 4 batches should drain in FIFO order.
	t1Down.Store(false)
	deadline = time.Now().Add(2 * time.Second)
	for {
		mu.Lock()
		n := len(got["http://t1"])
		mu.Unlock()
		if n == 4 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("t1 did not drain all 4 after recovery: %v", got["http://t1"])
		}
		time.Sleep(5 * time.Millisecond)
	}
	waitForLanesIdle(t, s)

	mu.Lock()
	defer mu.Unlock()
	if strings.Join(got["http://t1"], ",") != "b1,b2,b3,b4" || strings.Join(got["http://t2"], ",") != "b1,b2,b3,b4" {
		t.Fatalf("unexpected delivery order: %v", got)
	}
}

func TestDeliveryBothTargetsDownZeroLoss(t *testing.T) {
	f := newFleet(testIDs, time.Now)
	s := newFleetSender(fleetConfig{
		targets: []string{"http://t1", "http://t2"},
		deliveryConfig: deliveryConfig{
			sendTimeout:     time.Second,
			retryBuffer:     20,
			retryMaxAge:     time.Minute,
			retryBackoffMax: 10 * time.Millisecond,
		},
	}, f.now)
	f.sender = s
	ctx, cancel := context.WithCancel(context.Background())
	defer func() { s.shutdown(0, cancel) }()

	var down atomic.Bool
	down.Store(true)
	var mu sync.Mutex
	counts := map[string]int{}

	for _, id := range []string{"b1", "b2", "b3"} {
		s.tick(ctx, id, func(_ context.Context, target string) sendResult {
			if down.Load() {
				return sendResult{status: http.StatusServiceUnavailable}
			}
			mu.Lock()
			counts[target]++
			mu.Unlock()
			return sendResult{status: http.StatusAccepted}
		})
	}

	time.Sleep(30 * time.Millisecond)
	down.Store(false)

	deadline := time.Now().Add(2 * time.Second)
	for {
		mu.Lock()
		ok := counts["http://t1"] == 3 && counts["http://t2"] == 3
		mu.Unlock()
		if ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("counts=%v", counts)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestDeliveryFleetZstdCompression(t *testing.T) {
	zr, err := zstd.NewReader(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer zr.Close()

	received := make(chan *pb.EventBatch, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Content-Encoding") != "zstd" {
			t.Errorf("Content-Encoding=%q want zstd", r.Header.Get("Content-Encoding"))
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		wire, _ := io.ReadAll(r.Body)
		raw, err := zr.DecodeAll(wire, nil)
		if err != nil {
			t.Errorf("zstd decode failed: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var b pb.EventBatch
		if err := proto.Unmarshal(raw, &b); err != nil {
			t.Errorf("proto unmarshal failed: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		select {
		case received <- &b:
		default:
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	cfg := fleetConfig{
		ids:        testIDs,
		targets:    []string{srv.URL},
		listen:     "127.0.0.1:0",
		interval:   time.Hour,
		compress:   "zstd",
		producerID: "solarsim",
		deliveryConfig: deliveryConfig{
			sendTimeout: time.Second,
		},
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
	case b := <-received:
		if b.ProducerId != "solarsim" || len(b.Events) != len(testIDs) {
			t.Fatalf("unexpected batch: %+v", b)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("did not receive zstd batch")
	}
}

func TestDeliveryFailureLogRateLimit(t *testing.T) {
	c := newClock()
	s := newFleetSender(fleetConfig{targets: []string{"http://t1"}}, c.now)

	var buf bytes.Buffer
	log.SetOutput(&buf)
	defer log.SetOutput(os.Stderr)

	s.mu.Lock()
	for range 5 {
		s.recordFailLogLocked("t1", "503", "b1", time.Second, 1, c.now())
		c.add(5 * time.Second)
	}
	linesBefore := strings.Count(buf.String(), "solarsim send failed")
	if linesBefore != 1 {
		s.mu.Unlock()
		t.Fatalf("expected 1 rate-limited log line, got %d:\n%s", linesBefore, buf.String())
	}
	c.add(60 * time.Second)
	s.recordFailLogLocked("t1", "503", "b1", time.Second, 1, c.now())
	s.mu.Unlock()

	out := buf.String()
	if strings.Count(out, "solarsim send failed") != 2 || !strings.Contains(out, "suppressed=4") {
		t.Fatalf("expected 2 log lines with suppressed=4, got:\n%s", out)
	}
}

func TestDeliveryShutdownDropsRemaining(t *testing.T) {
	f := newFleet(testIDs, time.Now)
	s := newFleetSender(fleetConfig{
		targets: []string{"http://t1"},
		deliveryConfig: deliveryConfig{
			sendTimeout:     20 * time.Millisecond,
			retryBackoffMax: time.Second,
		},
	}, f.now)
	f.sender = s
	ctx, cancel := context.WithCancel(context.Background())

	s.tick(ctx, "b1", func(context.Context, string) sendResult {
		return sendResult{status: http.StatusServiceUnavailable}
	})
	s.tick(ctx, "b2", func(context.Context, string) sendResult {
		return sendResult{status: http.StatusServiceUnavailable}
	})
	waitForLanesIdle(t, s)

	s.shutdown(20*time.Millisecond, cancel)
	m := metricsString(f)
	if !strings.Contains(m, `jammy_solarsim_batches_dropped_total{target="t1",reason="shutdown"} 2`) {
		t.Fatalf("expected shutdown=2, got:\n%s", m)
	}
}

func TestDeliveryMetricsSetLabelOnLastSuccess(t *testing.T) {
	f := newFleet(testIDs, time.Now)
	s := newFleetSender(fleetConfig{
		targets: []string{"http://p1:8080"},
		deliveryConfig: deliveryConfig{
			fallback:    []string{"http://f1:8080"},
			sendTimeout: time.Second,
		},
	}, f.now)
	f.sender = s

	m := metricsString(f)
	if !strings.Contains(m, `jammy_solarsim_last_success_timestamp_seconds{target="p1:8080",set="primary"} 0`) ||
		!strings.Contains(m, `jammy_solarsim_last_success_timestamp_seconds{target="f1:8080",set="fallback"} 0`) {
		t.Fatalf("expected set label on last_success_timestamp_seconds, got:\n%s", m)
	}
}

func TestFleetRejectsDuplicateTargetHosts(t *testing.T) {
	cases := []struct {
		name     string
		targets  []string
		fallback []string
		wantErr  string
	}{
		{
			name:     "primary and fallback same host different scheme",
			targets:  []string{"http://a:8080"},
			fallback: []string{"https://a:8080"},
			wantErr:  `duplicate target host "a:8080"`,
		},
		{
			name:     "primary and fallback same host different path",
			targets:  []string{"http://a:8080/p1"},
			fallback: []string{"http://a:8080/p2"},
			wantErr:  `duplicate target host "a:8080"`,
		},
		{
			name:    "duplicate host within primary",
			targets: []string{"http://a:8080/p1", "https://a:8080/p2"},
			wantErr: `duplicate target host "a:8080"`,
		},
		{
			name:     "duplicate host within fallback",
			targets:  []string{"http://a:8080"},
			fallback: []string{"http://b:8080/p1", "https://b:8080/p2"},
			wantErr:  `duplicate target host "b:8080"`,
		},
		{
			name:     "distinct hosts",
			targets:  []string{"http://a:8080", "http://b:8080"},
			fallback: []string{"http://c:8080"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := fleetConfig{
				targets:        tc.targets,
				listen:         "127.0.0.1:0",
				interval:       time.Hour,
				deliveryConfig: deliveryConfig{fallback: tc.fallback},
			}
			err := validateFleetTargets(cfg)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("validateFleetTargets error = %v, want %q", err, tc.wantErr)
			}

			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			if runErr := runFleet(ctx, cfg); runErr == nil || !strings.Contains(runErr.Error(), tc.wantErr) {
				t.Fatalf("runFleet error = %v, want %q", runErr, tc.wantErr)
			}
		})
	}
}
