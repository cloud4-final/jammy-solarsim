// Command solarsim streams real solar plant EventBatch telemetry (Profile="solar", zstd+protobuf)
// to JAMMY ingest endpoints for realistic load and compression testing.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

var version = "dev"

func randHex(nBytes int) string {
	b := make([]byte, nBytes)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func parseTargets(raw string) ([]string, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	var out []string
	seen := make(map[string]bool)
	for item := range strings.SplitSeq(raw, ",") {
		addr := strings.TrimRight(strings.TrimSpace(item), "/")
		u, err := url.Parse(addr)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || seen[addr] {
			return nil, fmt.Errorf("invalid or duplicate target URL at position %d", len(out)+1)
		}
		seen[addr] = true
		out = append(out, addr)
	}
	return out, nil
}

func parseEnvFlags(fs *flag.FlagSet, args []string) error {
	if err := fs.Parse(args); err != nil {
		return err
	}
	explicit := map[string]bool{}
	fs.Visit(func(fl *flag.Flag) { explicit[fl.Name] = true })
	setFromEnv := func(name string) error {
		if explicit[name] {
			return nil
		}
		key := "SOLARSIM_" + strings.ToUpper(strings.ReplaceAll(name, "-", "_"))
		if value, ok := os.LookupEnv(key); ok {
			if err := fs.Set(name, value); err != nil {
				return fmt.Errorf("invalid value for %s", key)
			}
		}
		return nil
	}

	fleetMode := false
	if mode := fs.Lookup("mode"); mode != nil {
		if err := setFromEnv(mode.Name); err != nil {
			return err
		}
		fleetMode = mode.Value.String() == "fleet"
	}
	var envErr error
	fs.VisitAll(func(fl *flag.Flag) {
		if fl.Name == "mode" || envErr != nil {
			return
		}
		if !fleetMode {
			switch fl.Name {
			case "plant-ids", "listen", "commands", "fallback-targets",
				"send-timeout", "failover-after", "probe-interval", "state-file":
				return
			}
		}
		envErr = setFromEnv(fl.Name)
	})
	return envErr
}

func main() {
	var cfg config
	var targetCSV string
	flag.StringVar(&cfg.mode, "mode", "rate", "simulation mode: rate or plant")
	flag.StringVar(&cfg.compress, "compress", "none", "HTTP body encoding: none (raw protobuf) or zstd")
	flag.StringVar(&targetCSV, "targets", "", "comma-separated ingest base URLs (required unless -dry-run)")
	flag.StringVar(&cfg.csvPath, "csv", "", "optional external solar CSV path (default: embedded real Plant_1 dataset)")
	flag.Float64Var(&cfg.wireMBs, "wire-mb-s", 10.0, "target compressed MB/s per target (rate mode)")
	flag.IntVar(&cfg.plants, "plants", 5000, "simulated solar inverters per interval (plant mode)")
	flag.DurationVar(&cfg.interval, "interval", time.Second, "telemetry emission interval (plant mode)")
	flag.DurationVar(&cfg.warmup, "warmup", 5*time.Second, "warmup duration")
	flag.DurationVar(&cfg.duration, "duration", 30*time.Second, "measurement duration")
	flag.DurationVar(&cfg.grace, "grace", 15*time.Second, "grace period for in-flight HTTP requests")
	flag.IntVar(&cfg.eventsPerBatch, "events-per-batch", 1000, "events per EventBatch (1..10000)")
	flag.IntVar(&cfg.assets, "assets", 22, "number of distinct asset IDs")
	flag.StringVar(&cfg.assetPrefix, "asset-prefix", "solar", "routing_key/asset_id prefix (<prefix>-000001..)")
	flag.IntVar(&cfg.maxInFlight, "max-in-flight", 64, "max concurrent requests per target")
	flag.BoolVar(&cfg.dryRun, "dry-run", false, "generate batches locally and print zstd compression stats without HTTP")
	flag.IntVar(&cfg.dryRunBatches, "dry-run-batches", 50, "number of batches for -dry-run")
	var plantIDsRaw string
	var fleetCfg fleetConfig
	flag.StringVar(&plantIDsRaw, "plant-ids", "plant-test-01,plant-test-02,plant-test-03", "comma-separated plant IDs (fleet mode)")
	flag.StringVar(&fleetCfg.listen, "listen", ":8080", "comma-separated command/metrics listen addresses (fleet mode)")
	registerModelFlags(flag.CommandLine, &fleetCfg.modelConfig)
	registerDeliveryFlags(flag.CommandLine, &fleetCfg.deliveryConfig)
	registerCommandFlags(flag.CommandLine, &fleetCfg.commandConfig)
	if err := parseEnvFlags(flag.CommandLine, os.Args[1:]); err != nil {
		log.Fatal(err)
	}
	intervalSet := false
	flag.Visit(func(fl *flag.Flag) {
		if fl.Name == "interval" {
			intervalSet = true
		}
	})

	if cfg.mode != "rate" && cfg.mode != "plant" && cfg.mode != "fleet" {
		log.Fatalf("invalid -mode %q: want rate, plant or fleet", cfg.mode)
	}
	if cfg.mode == "fleet" && cfg.dryRun {
		fmt.Fprintln(os.Stderr, "-dry-run is not supported with -mode fleet")
		os.Exit(2)
	}
	if cfg.compress != "none" && cfg.compress != "zstd" {
		log.Fatalf("invalid -compress %q: want none or zstd", cfg.compress)
	}
	if cfg.eventsPerBatch < 1 || cfg.eventsPerBatch > 10000 || cfg.assets < 1 {
		log.Fatal("-events-per-batch must be in 1..10000 and -assets >= 1")
	}
	tgts, err := parseTargets(targetCSV)
	if err != nil {
		log.Fatal(err)
	}
	if !cfg.dryRun && len(tgts) == 0 {
		log.Fatal("-targets is required unless -dry-run is set")
	}
	cfg.targets = tgts

	if cfg.mode == "fleet" {
		if !intervalSet {
			cfg.interval = 5 * time.Second
		}
		fleetCfg.targets, fleetCfg.interval = cfg.targets, cfg.interval
		fleetCfg.csvPath, fleetCfg.compress, fleetCfg.producerID = cfg.csvPath, cfg.compress, "solarsim"
		if err := parseFleetFlags(&fleetCfg, plantIDsRaw); err != nil {
			// Preserve the CLI's CSV error precedence when both inputs are invalid.
			if _, csvErr := loadReadings(cfg.csvPath); csvErr != nil {
				log.Fatal(csvErr)
			}
			log.Fatal(err)
		}
		err = runFleet(context.Background(), fleetCfg)
		if err != nil {
			log.Fatal(err)
		}
		return
	}
	readings, err := loadReadings(cfg.csvPath)
	if err != nil {
		log.Fatal(err)
	}
	var sum *summary
	if cfg.dryRun {
		sum, err = runDry(readings, cfg)
	} else {
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		sum, err = runLive(ctx, readings, cfg)
	}
	if err != nil {
		log.Fatal(err)
	}
	out, err := json.MarshalIndent(sum, "", "  ")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(string(out))
}
