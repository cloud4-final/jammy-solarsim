package main

import (
	"context"
	"net/http"
	"sync"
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
