package main

import (
	"context"
	"log"
	"net/http"
	"time"
)

func primaryOutage(status int) bool {
	return status == 0 || status == http.StatusRequestTimeout || status >= 500
}

func (s *fleetSender) enoughPrimaryFailuresLocked() bool {
	for _, primary := range s.cfg.targets {
		if s.consecutiveFailures[primary] < s.cfg.failoverAfter {
			return false
		}
	}
	return true
}

func (s *fleetSender) observePrimaryResultLocked(ctx context.Context, target string, status int, generation uint64, primary bool, trigger *queuedBatch) {
	if !primary || s.active != "primary" || generation != s.generation || s.closed ||
		ctx.Err() != nil || len(s.cfg.fallback) == 0 {
		return
	}
	if status == http.StatusAccepted || (s.cfg.confirmFailover && !primaryOutage(status)) {
		s.consecutiveFailures[target] = 0
		return
	}
	s.consecutiveFailures[target]++
	if !s.enoughPrimaryFailuresLocked() {
		return
	}
	if !s.cfg.confirmFailover {
		s.transition("fallback")
		return
	}
	if !s.failoverChecking {
		s.beginFailoverConfirmationLocked(ctx, trigger)
	}
}

type primaryConfirmation struct {
	primary string
	targets []string
	send    func(context.Context, string) sendResult
}

func (s *fleetSender) beginFailoverConfirmationLocked(ctx context.Context, trigger *queuedBatch) {
	checks := make([]primaryConfirmation, 0, len(s.lanes))
	now := s.now()
	for _, lane := range s.lanes {
		item := trigger
		if len(lane.queue) > 0 {
			item = lane.queue[0]
		}
		checks = append(checks, primaryConfirmation{lane.primary, s.attemptTargetsLocked(lane, now), item.send})
	}
	s.failoverChecking = true
	s.work.Add(1)
	go s.confirmPrimary(ctx, s.generation, checks)
}

func (s *fleetSender) confirmPrimary(ctx context.Context, generation uint64, checks []primaryConfirmation) {
	defer s.work.Done()
	started := time.Now()
	round, cancel := context.WithTimeout(ctx, s.cfg.sendTimeout)
	defer cancel()
	type result struct {
		primary string
		status  int
	}
	results := make(chan result, len(checks))
	for _, check := range checks {
		go func(check primaryConfirmation) {
			status := 0
			perAddress := max(time.Nanosecond, s.cfg.sendTimeout/time.Duration(len(check.targets)))
			for _, target := range check.targets {
				request, stop := context.WithTimeout(round, perAddress)
				status = check.send(request, target).status
				stop()
				if !primaryOutage(status) || round.Err() != nil {
					break
				}
			}
			results <- result{check.primary, status}
		}(check)
	}
	statuses := make(map[string]int, len(checks))
	for range checks {
		result := <-results
		statuses[result.primary] = result.status
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.active != "primary" || generation != s.generation || ctx.Err() != nil {
		return
	}
	s.failoverChecking = false
	for target, status := range statuses {
		if !primaryOutage(status) {
			s.consecutiveFailures[target] = 0
		}
	}
	elapsed := time.Since(started).Round(time.Millisecond)
	if !s.enoughPrimaryFailuresLocked() {
		log.Printf("solarsim failover confirmation retained primary elapsed=%s", elapsed)
		return
	}
	log.Printf("solarsim failover confirmation found primary unavailable elapsed=%s", elapsed)
	s.transition("fallback")
	now := s.now()
	for _, lane := range s.lanes {
		s.kickLaneLocked(ctx, lane, now)
	}
}
