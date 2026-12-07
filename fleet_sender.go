package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
)

func sendFleetBatch(ctx context.Context, client *http.Client, target string, wire []byte) int {
	req, err := newBatchRequest(ctx, target, "none", wire)
	if err != nil {
		return 0
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0
	}
	defer resp.Body.Close()
	if _, err := io.Copy(io.Discard, resp.Body); err != nil || ctx.Err() != nil {
		return 0
	}
	return resp.StatusCode
}

var sendResults = []string{"accepted", "rejected", "error", "skipped"}

type targetStats struct {
	counts      map[string]int
	lastSuccess time.Time
}

type probeCycle struct {
	pending  int
	accepted bool
}

type fleetSender struct {
	mu                  sync.Mutex
	work                sync.WaitGroup
	cfg                 fleetConfig
	now                 func() time.Time
	active              string
	generation          uint64
	consecutiveFailures map[string]int
	probeSuccesses      int
	probes              []*probeCycle
	inflight            map[string]bool
	hosts               map[string]string
	stats               map[string]*targetStats
}

func newFleetSender(cfg fleetConfig, now func() time.Time) *fleetSender {
	s := &fleetSender{
		cfg: cfg, now: now, active: "primary",
		consecutiveFailures: map[string]int{},
		inflight:            map[string]bool{},
		hosts:               map[string]string{},
		stats:               map[string]*targetStats{},
	}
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
			generation := s.generation
			s.dispatch(ctx, s.cfg.targets, func(target string, status int) {
				// Requests can outlive a transition. Their metrics still count.
				if generation == s.generation {
					s.recordPrimaryResult(target, status)
				}
			}, send)
		}
		return
	}

	s.dispatch(ctx, s.cfg.fallback, nil, send)
}

func validateFleetTargets(cfg fleetConfig) error {
	for _, target := range cfg.fallback {
		if slices.Contains(cfg.targets, target) {
			return fmt.Errorf("an ingest URL appears in both -targets and -fallback-targets")
		}
	}
	return nil
}

func (s *fleetSender) probe(ctx context.Context, send func(context.Context, string) int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active != "fallback" {
		return
	}

	probe := &probeCycle{}
	probe.pending = s.dispatch(ctx, s.cfg.targets, func(_ string, status int) {
		probe.pending--
		probe.accepted = probe.accepted || status == http.StatusAccepted
		s.evaluateProbes()
	}, send)
	if probe.pending > 0 {
		s.probes = append(s.probes, probe)
	}
}

// dispatch and its completion callback run with mu held.
func (s *fleetSender) dispatch(ctx context.Context, targets []string, complete func(string, int), send func(context.Context, string) int) int {
	started := 0
	for _, target := range targets {
		metrics := s.stats[s.hosts[target]]
		if s.inflight[target] {
			metrics.counts["skipped"]++
			continue
		}
		started++
		s.inflight[target] = true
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
			if complete != nil {
				complete(target, status)
			}
		}()
	}
	return started
}

func (s *fleetSender) recordPrimaryResult(target string, status int) {
	if status == http.StatusAccepted {
		s.consecutiveFailures[target] = 0
		return
	}
	s.consecutiveFailures[target]++
	for _, primary := range s.cfg.targets {
		if s.consecutiveFailures[primary] < s.cfg.failoverAfter {
			return
		}
	}
	s.transition("fallback")
}

// Evaluate probe outcomes in dispatch order, even when requests finish out of order.
func (s *fleetSender) evaluateProbes() {
	for len(s.probes) > 0 {
		probe := s.probes[0]
		if probe.pending > 0 && !probe.accepted {
			return
		}
		s.probes[0] = nil
		s.probes = s.probes[1:]
		if !probe.accepted {
			s.probeSuccesses = 0
			continue
		}
		s.probeSuccesses++
		if s.probeSuccesses >= 2 {
			s.transition("primary")
			return
		}
	}
}

func (s *fleetSender) transition(next string) {
	log.Printf("fleet target set changed from %s to %s", s.active, next)
	s.active = next
	s.generation++
	clear(s.consecutiveFailures)
	s.probeSuccesses = 0
	s.probes = nil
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
