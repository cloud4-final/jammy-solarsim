package main

import (
	"fmt"
	"math"
	"strings"
	"time"
)

type fleetConfig struct {
	ids                []string
	targets            []string
	alternates         [][]string
	listen             string
	interval           time.Duration
	compress           string
	producerID         string
	resources          []resource
	resourcesOnly      bool
	resourcesFailover  bool
	resourcesStateFile string
	modelConfig
	deliveryConfig
	commandConfig
}

func parseIDs(raw string) ([]string, error) {
	var out []string
	seen := map[string]bool{}
	for _, item := range strings.Split(raw, ",") {
		id := strings.TrimSpace(item)
		if id == "" || seen[id] {
			return nil, fmt.Errorf("invalid -plant-ids %q: empty or duplicate id", raw)
		}
		seen[id] = true
		out = append(out, id)
	}
	return out, nil
}

func parseFleetFlags(cfg *fleetConfig, plantIDsRaw string) error {
	var err error
	if !cfg.resourcesOnly {
		cfg.ids, err = parseIDs(plantIDsRaw)
		if err != nil {
			return err
		}
	}
	cfg.fallback, err = parseTargets(cfg.fallbackCSV)
	if err != nil {
		return err
	}
	if cfg.resourcesFailover && (!cfg.resourcesOnly || len(cfg.fallback) == 0 || cfg.retrySpoolDir == "") {
		return fmt.Errorf("resource failover requires resource-only mode, fallback targets and a durable retry spool")
	}
	if cfg.resourcesOnly && len(cfg.fallback) != 0 && !cfg.resourcesFailover {
		return fmt.Errorf("resource-only fleet does not permit fallback targets without -resources-failover")
	}
	if cfg.resourcesStateFile != "" && !cfg.resourcesOnly {
		return fmt.Errorf("-resources-state-file is available only with -resources-only")
	}
	if cfg.targetTracking && (cfg.resourcesOnly || !cfg.commands) {
		return fmt.Errorf("curtailment target tracking requires solar command handling")
	}
	if cfg.interval <= 0 || cfg.interval > time.Duration(math.MaxInt64/3) || cfg.sendTimeout <= 0 || cfg.failoverAfter < 1 || cfg.probeInterval <= 0 {
		return fmt.Errorf("fleet requires positive -interval, -send-timeout, -failover-after and -probe-interval")
	}
	if cfg.retrySpoolDir != "" && (cfg.retrySpoolBytes <= 0 || cfg.retrySpoolBytes > 1<<40) {
		return fmt.Errorf("fleet requires -retry-spool-bytes between 1 and 1 TiB")
	}
	return nil
}
