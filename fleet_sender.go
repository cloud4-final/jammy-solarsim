package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"
)

var sendResults = []string{"accepted", "rejected", "error", "skipped"}

type targetStats struct {
	counts      map[string]int
	lastSuccess time.Time
}

type sendRound struct {
	pending  int
	accepted bool
}

type sendAttempt struct {
	rounds []*sendRound
}

type fleetSender struct {
	mu        sync.Mutex
	work      sync.WaitGroup
	cfg       fleetConfig
	now       func() time.Time
	active    string
	streak    int
	nextProbe time.Time
	rounds    []*sendRound
	inflight  map[string]*sendAttempt
	hosts     map[string]string
	stats     map[string]*targetStats
}

func newFleetSender(cfg fleetConfig, now func() time.Time) *fleetSender {
	s := &fleetSender{cfg: cfg, now: now, active: "primary", inflight: map[string]*sendAttempt{}, hosts: map[string]string{}, stats: map[string]*targetStats{}}
	for _, group := range [][]string{cfg.targets, cfg.fallback} {
		for _, target := range group {
			u, _ := url.Parse(target) // Targets are validated during configuration.
			s.hosts[target] = u.Host
			s.stats[u.Host] = &targetStats{counts: map[string]int{}}
		}
	}
	return s
}

func (s *fleetSender) activeSet() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.active
}

func (s *fleetSender) tick(ctx context.Context, send func(context.Context, string) int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active == "primary" {
		if len(s.cfg.fallback) == 0 {
			s.dispatch(ctx, s.cfg.targets, nil, send)
		} else {
			s.startRound(ctx, send)
		}
		return
	}

	// Probe first so a URL present in both sets sends only once on probe ticks.
	if now := s.now(); !now.Before(s.nextProbe) {
		s.nextProbe = now.Add(s.cfg.probeInterval)
		s.startRound(ctx, send)
		for _, target := range s.cfg.fallback {
			if !containsTarget(s.cfg.targets, target) {
				s.dispatch(ctx, []string{target}, nil, send)
			}
		}
		return
	}
	s.dispatch(ctx, s.cfg.fallback, nil, send)
}

func containsTarget(targets []string, target string) bool {
	for _, candidate := range targets {
		if candidate == target {
			return true
		}
	}
	return false
}

func (s *fleetSender) startRound(ctx context.Context, send func(context.Context, string) int) {
	round := &sendRound{}
	s.rounds = append(s.rounds, round)
	s.dispatch(ctx, s.cfg.targets, round, send)
	s.evaluateRounds()
}

// dispatch runs with mu held. An outstanding primary attempt supplies its
// eventual result to the ticks that skipped it. A probe only counts a fresh 202.
func (s *fleetSender) dispatch(ctx context.Context, targets []string, round *sendRound, send func(context.Context, string) int) {
	for _, target := range targets {
		metrics := s.stats[s.hosts[target]]
		if attempt := s.inflight[target]; attempt != nil {
			metrics.counts["skipped"]++
			if round != nil && s.active == "primary" {
				round.pending++
				attempt.rounds = append(attempt.rounds, round)
			}
			continue
		}
		attempt := &sendAttempt{}
		if round != nil {
			round.pending++
			attempt.rounds = append(attempt.rounds, round)
		}
		s.inflight[target] = attempt
		s.work.Add(1)
		go func() {
			defer s.work.Done()
			reqCtx, cancel := context.WithTimeout(ctx, s.cfg.sendTimeout)
			status := send(reqCtx, target)
			cancel()
			s.mu.Lock()
			defer s.mu.Unlock()
			delete(s.inflight, target)
			switch status {
			case http.StatusAccepted:
				metrics.counts["accepted"]++
				metrics.lastSuccess = s.now()
			case 0:
				metrics.counts["error"]++
			default:
				metrics.counts["rejected"]++
			}
			for _, round := range attempt.rounds {
				round.pending--
				round.accepted = round.accepted || status == http.StatusAccepted
			}
			s.evaluateRounds()
		}()
	}
}

// Evaluate completed ticks in emission order, even when requests finish out of order.
func (s *fleetSender) evaluateRounds() {
	for len(s.rounds) > 0 {
		round := s.rounds[0]
		if round.pending > 0 && !round.accepted {
			return
		}
		s.rounds[0] = nil
		s.rounds = s.rounds[1:]
		next := ""
		if s.active == "primary" {
			if round.accepted {
				s.streak = 0
			} else {
				s.streak++
				if s.streak >= s.cfg.failoverAfter {
					next = "fallback"
				}
			}
		} else if !round.accepted {
			s.streak = 0
		} else {
			s.streak++
			if s.streak >= 2 {
				next = "primary"
			}
		}
		if next != "" {
			log.Printf("fleet target set changed from %s to %s", s.active, next)
			s.active, s.streak, s.rounds = next, 0, nil
			s.nextProbe = s.now().Add(s.cfg.probeInterval)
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
	b.WriteString("# TYPE jammy_solarsim_send_total counter\n")
	b.WriteString("# TYPE jammy_solarsim_last_success_timestamp_seconds gauge\n")
	b.WriteString("# TYPE jammy_solarsim_active_set gauge\n")
	hosts := make([]string, 0, len(s.stats))
	for host := range s.stats {
		hosts = append(hosts, host)
	}
	sort.Strings(hosts)
	for _, host := range hosts {
		metrics := s.stats[host]
		for _, result := range sendResults {
			fmt.Fprintf(b, "jammy_solarsim_send_total{target=%q,result=%q} %d\n", host, result, metrics.counts[result])
		}
		var timestamp int64
		if !metrics.lastSuccess.IsZero() {
			timestamp = metrics.lastSuccess.Unix()
		}
		fmt.Fprintf(b, "jammy_solarsim_last_success_timestamp_seconds{target=%q} %d\n", host, timestamp)
	}
	for _, set := range []string{"primary", "fallback"} {
		active := 0
		if set == s.active {
			active = 1
		}
		fmt.Fprintf(b, "jammy_solarsim_active_set{set=%q} %d\n", set, active)
	}
}
