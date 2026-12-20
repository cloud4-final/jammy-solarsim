package main

import (
	"context"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestFleetFailoverConfirmationRechecksAndUsesExistingBatch(t *testing.T) {
	const a1, a2, b = "http://a1", "http://a2", "http://backup"
	for _, recovered := range []bool{true, false} {
		name := "continued-outage"
		if recovered {
			name = "primary-recovered"
		}
		t.Run(name, func(t *testing.T) {
			cfg := alternateConfig([]string{a1, a2}, nil, time.Hour)
			cfg.confirmFailover = true
			cfg.failoverAfter = 1
			cfg.retryBackoffMax = 500 * time.Millisecond
			s := newFleetSender(cfg, time.Now)
			ctx, cancel := context.WithCancel(context.Background())
			defer s.shutdown(0, cancel)
			var mu sync.Mutex
			calls := map[string]int{}
			s.tick(ctx, "existing-batch", func(_ context.Context, target string) sendResult {
				mu.Lock()
				defer mu.Unlock()
				calls[target]++
				switch {
				case target == b:
					return sendResult{status: http.StatusAccepted}
				case target == a1 && recovered && calls[target] > 1:
					return sendResult{status: http.StatusAccepted}
				default:
					return sendResult{status: http.StatusServiceUnavailable}
				}
			})
			if recovered {
				waitFor(t, "accepted confirmation or retry without switching", func() bool {
					s.mu.Lock()
					defer s.mu.Unlock()
					return !s.failoverChecking && s.consecutiveFailures[a1] == 0 && len(s.lanes[0].queue) == 0
				})
				mu.Lock()
				if calls[b] != 0 || calls[a1] < 2 || calls[a2] < 2 {
					t.Errorf("recovered primary: unexpected calls %v", calls)
				}
				mu.Unlock()
				if s.activeSet() != "primary" {
					t.Fatal("recovered primary should be retained")
				}
			} else {
				waitFor(t, "fallback queue to drain", func() bool {
					return s.activeSet() == "fallback" && queuedCount(s, 0) == 0 && queuedCount(s, 1) == 0
				})
				mu.Lock()
				defer mu.Unlock()
				if calls[a1] != 2 || calls[a2] != 2 || calls[b] != 2 {
					t.Fatalf("want first attempt and recheck on each primary, then both fallback lanes: %v", calls)
				}
			}
		})
	}
}

func TestFleetFailoverConfirmationSeparatesThrottleAndRejection(t *testing.T) {
	const a1, a2 = "http://a1", "http://a2"
	cfg := alternateConfig([]string{a1, a2}, nil, time.Hour)
	cfg.confirmFailover = true
	cfg.failoverAfter = 1
	s := newFleetSender(cfg, time.Now)
	ctx, cancel := context.WithCancel(context.Background())
	defer s.shutdown(0, cancel)
	s.tick(ctx, "rejected-or-throttled", func(_ context.Context, target string) sendResult {
		if target == a1 {
			return sendResult{status: http.StatusBadRequest}
		}
		if target != a2 {
			t.Error("throttle or input rejection should not trigger fallback")
		}
		return sendResult{status: http.StatusTooManyRequests, retryAfter: time.Minute}
	})
	waitForLanesIdle(t, s)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active != "primary" || s.failoverChecking || s.consecutiveFailures[a1] != 0 ||
		s.consecutiveFailures[a2] != 0 || len(s.lanes[0].queue) != 0 || len(s.lanes[1].queue) != 1 {
		t.Fatal("permanent rejection or rate limiting was treated as a site outage")
	}
}

func TestFleetFailoverConfirmationKeepsSlowPrimaryWithAlternate(t *testing.T) {
	const a, alt = "http://a1", "http://a1-alt"
	cfg := alternateConfig([]string{a}, [][]string{{alt}}, time.Hour)
	cfg.confirmFailover = true
	cfg.failoverAfter = 1
	cfg.sendTimeout = 400 * time.Millisecond
	cfg.retryBackoffMax = time.Hour
	s := newFleetSender(cfg, time.Now)
	ctx, cancel := context.WithCancel(context.Background())
	defer s.shutdown(0, cancel)
	var mu sync.Mutex
	calls := 0
	s.tick(ctx, "slow-primary", func(request context.Context, _ string) sendResult {
		mu.Lock()
		calls++
		first := calls == 1
		mu.Unlock()
		if first {
			return sendResult{status: http.StatusServiceUnavailable}
		}
		select {
		case <-time.After(300 * time.Millisecond):
			return sendResult{status: http.StatusAccepted}
		case <-request.Done():
			return sendResult{timeout: true}
		}
	})
	waitFor(t, "confirmation to finish", func() bool {
		mu.Lock()
		rechecked := calls >= 2
		mu.Unlock()
		s.mu.Lock()
		defer s.mu.Unlock()
		return rechecked && !s.failoverChecking
	})
	if s.activeSet() != "primary" {
		t.Fatal("slow but alive primary should be retained")
	}
}

func TestFleetStaleThrottleKeepsRetryAfter(t *testing.T) {
	for _, confirm := range []bool{false, true} {
		name := "confirm-off"
		if confirm {
			name = "confirm-on"
		}
		t.Run(name, func(t *testing.T) {
			cfg := alternateConfig([]string{"http://a1"}, nil, time.Hour)
			cfg.confirmFailover = confirm
			s := newFleetSender(cfg, time.Now)
			ctx, cancel := context.WithCancel(context.Background())
			defer s.shutdown(0, cancel)
			started := make(chan struct{})
			release := make(chan struct{})
			var once sync.Once
			var calls atomic.Int32
			s.tick(ctx, "stale-throttle", func(context.Context, string) sendResult {
				calls.Add(1)
				once.Do(func() { close(started) })
				<-release
				return sendResult{status: http.StatusTooManyRequests, retryAfter: time.Minute}
			})
			<-started
			s.mu.Lock()
			s.transition("fallback")
			s.mu.Unlock()
			close(release)
			waitForLanesIdle(t, s)
			s.mu.Lock()
			defer s.mu.Unlock()
			if wait := time.Until(s.lanes[0].queue[0].nextAt); wait < 30*time.Second {
				t.Fatalf("stale 429 lost Retry-After: next retry in %s", wait)
			}
			if got := calls.Load(); got != 1 {
				t.Fatalf("stale 429 was resent immediately: calls=%d", got)
			}
		})
	}
}
