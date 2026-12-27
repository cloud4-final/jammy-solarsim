// Command solarsim sends fleet telemetry and bulk load to JAMMY ingest.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/url"
	"os"
	"os/signal"
	"runtime/debug"
	"strings"
	"syscall"
	"time"
)

var version = "dev"

const defaultListenAddr = ":8080"

func randHex(nBytes int) string {
	b := make([]byte, nBytes)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func parseTargetURL(item string) (string, bool) {
	addr := strings.TrimRight(strings.TrimSpace(item), "/")
	u, err := url.Parse(addr)
	if err != nil || strings.Contains(addr, "|") || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
		return "", false
	}
	return addr, true
}

func parseTargets(raw string) ([]string, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	var out []string
	seen := make(map[string]bool)
	for item := range strings.SplitSeq(raw, ",") {
		addr, ok := parseTargetURL(item)
		if !ok || seen[addr] {
			return nil, fmt.Errorf("invalid or duplicate target URL at position %d", len(out)+1)
		}
		seen[addr] = true
		out = append(out, addr)
	}
	return out, nil
}

func parseFleetTargets(raw string) ([]string, [][]string, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil, nil
	}
	var primaries []string
	var alternates [][]string
	seenPrimary := make(map[string]bool)
	for item := range strings.SplitSeq(raw, ",") {
		var alts []string
		own := make(map[string]bool)
		for i, part := range strings.Split(item, "|") {
			addr, ok := parseTargetURL(part)
			if !ok || own[addr] || (i == 0 && seenPrimary[addr]) {
				return nil, nil, fmt.Errorf("invalid or duplicate target URL at position %d", len(primaries)+1)
			}
			own[addr] = true
			if i == 0 {
				seenPrimary[addr] = true
				primaries = append(primaries, addr)
			} else {
				alts = append(alts, addr)
			}
		}
		alternates = append(alternates, alts)
	}
	return primaries, alternates, nil
}

var modeFlags = map[string]string{
	"mode": "", "targets": "", "compress": "", "producer-id": "", "version": "",
	"wire-mb-s": "rate", "raw-mb-s": "rate", "events-s": "rate", "assets": "rate",
	"plants": "plant", "interval": "plant fleet",
	"profile": "rate plant", "asset-prefix": "rate plant", "events-per-batch": "rate plant",
	"csv": "rate plant", "duration": "rate plant", "warmup": "rate plant",
	"grace": "rate plant", "max-in-flight": "rate plant", "dry-run": "rate plant",
	"dry-run-batches": "rate plant", "synth-blob-bytes": "rate plant",
	"batch-attempts-jsonl": "rate plant",

	"resources-file": "fleet", "plant-ids": "fleet", "plant-capacity-kw": "fleet", "plant-lat": "fleet", "plant-lon": "fleet",
	"resources-only": "fleet", "resources-failover": "fleet",
	"resources-state-file": "fleet",
	"weather-seed":         "fleet", "sky": "fleet", "listen": "fleet", "commands": "fleet", "state-file": "fleet",
	"fallback-targets": "fleet", "send-timeout": "fleet", "failover-after": "fleet", "probe-interval": "fleet", "confirm-failover": "fleet",
	"retry-buffer": "fleet", "retry-max-age": "fleet", "retry-backoff-max": "fleet",
	"retry-spool-dir": "fleet", "retry-spool-bytes": "fleet",
	"curtail-ramp-pct-s": "fleet", "curtail-delay": "fleet", "curtail-target-tracking": "fleet",
}

func flagEnv(name string) string {
	return "SOLARSIM_" + strings.ToUpper(strings.ReplaceAll(name, "-", "_"))
}

// Defer value validation until the mode has been resolved so unsupported
// flags get the same error for CLI and env, including malformed values.
type pendingFlag struct {
	flag.Value
	values []string
}

func (v *pendingFlag) Set(value string) error {
	v.values = append(v.values, value)
	return nil
}

func (v *pendingFlag) IsBoolFlag() bool {
	b, ok := v.Value.(interface{ IsBoolFlag() bool })
	return ok && b.IsBoolFlag()
}

func parseEnvFlags(fs *flag.FlagSet, args []string) error {
	pending := make(map[string]*pendingFlag)
	fs.VisitAll(func(fl *flag.Flag) {
		p := &pendingFlag{Value: fl.Value}
		pending[fl.Name] = p
		fl.Value = p
	})
	restore := func() {
		fs.VisitAll(func(fl *flag.Flag) { fl.Value = pending[fl.Name].Value })
	}
	usage := fs.Usage
	if usage != nil {
		fs.Usage = func() {
			restore()
			usage()
		}
	}
	err := fs.Parse(args)
	fs.Usage = usage
	restore()
	if err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("unexpected positional arguments")
	}

	set := func(name string) error {
		if len(pending[name].values) > 0 {
			for _, value := range pending[name].values {
				if err := fs.Set(name, value); err != nil {
					return fmt.Errorf("invalid value for -%s", name)
				}
			}
		} else if value, ok := os.LookupEnv(flagEnv(name)); ok {
			if err := fs.Set(name, value); err != nil {
				return fmt.Errorf("invalid value for %s", flagEnv(name))
			}
		}
		return nil
	}

	if err := set("mode"); err != nil {
		return err
	}
	mode := fs.Lookup("mode").Value.String()
	switch mode {
	case "rate", "plant", "fleet":
	default:
		return fmt.Errorf("invalid -mode %q: want rate, plant or fleet", mode)
	}
	fs.VisitAll(func(fl *flag.Flag) {
		name := fl.Name
		if err != nil || name == "mode" {
			return
		}
		_, inEnv := os.LookupEnv(flagEnv(name))
		if !inEnv && len(pending[name].values) == 0 {
			return
		}
		if allowed := modeFlags[name]; allowed != "" && !strings.Contains(allowed, mode) {
			err = fmt.Errorf("flag -%s is not used by -mode %s", name, mode)
			return
		}
	})
	if err == nil {
		fs.VisitAll(func(fl *flag.Flag) {
			if err == nil && fl.Name != "mode" {
				err = set(fl.Name)
			}
		})
	}
	return err
}

func printVersion() {
	revision, modified := "unknown", "unknown"
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, setting := range info.Settings {
			switch setting.Key {
			case "vcs.revision":
				revision = setting.Value
			case "vcs.modified":
				modified = setting.Value
			}
		}
	}
	fmt.Printf("solarsim version=%s revision=%s modified=%s\n", version, revision, modified)
}

func usageError(err error) {
	fmt.Fprintln(os.Stderr, err)
	os.Exit(2)
}

func main() {
	var cfg config
	var targetCSV string
	var showVersion bool
	flag.BoolVar(&showVersion, "version", false, "print build version, Git revision and modified status")
	flag.StringVar(&cfg.mode, "mode", "rate", "simulation mode: rate, plant or fleet")
	flag.StringVar(&cfg.compress, "compress", "none", "HTTP body encoding: none (raw protobuf) or zstd")
	flag.StringVar(&targetCSV, "targets", "", "comma-separated ingest base URLs (required unless -dry-run)")
	flag.StringVar(&cfg.csvPath, "csv", "", "optional external solar CSV path (default: embedded real Plant_1 dataset)")
	flag.Float64Var(&cfg.wireMBs, "wire-mb-s", 0, "HTTP body MB/s per target, after compression if enabled (rate mode)")
	flag.Float64Var(&cfg.rawMBs, "raw-mb-s", 0, "protobuf MB/s per target before compression (rate mode)")
	flag.Float64Var(&cfg.eventsS, "events-s", 0, "events/s per target (rate mode)")
	flag.StringVar(&cfg.profile, "profile", "synth-small", "bulk profile: solar, synth-small or synth-large")
	flag.StringVar(&cfg.producerID, "producer-id", "", "batch producer ID (default: solarsim-bulk for bulk, solarsim for fleet)")
	flag.IntVar(&cfg.synthBlobBytes, "synth-blob-bytes", 4096, fmt.Sprintf("payload blob bytes for synth-large (1..%d)", maxSynthBlobBytes))
	flag.IntVar(&cfg.plants, "plants", 5000, "simulated plant assets per interval (plant mode)")
	flag.DurationVar(&cfg.interval, "interval", time.Second, "telemetry emission interval (plant mode)")
	flag.DurationVar(&cfg.warmup, "warmup", 5*time.Second, "warmup duration")
	flag.DurationVar(&cfg.duration, "duration", 30*time.Second, "measurement duration (0: run until interrupted)")
	flag.DurationVar(&cfg.grace, "grace", 15*time.Second, "grace period for in-flight HTTP requests")
	flag.IntVar(&cfg.eventsPerBatch, "events-per-batch", 1000, fmt.Sprintf("events per EventBatch (1..%d)", maxEventsPerBatch))
	flag.IntVar(&cfg.assets, "assets", 22, "number of distinct asset IDs")
	flag.StringVar(&cfg.assetPrefix, "asset-prefix", "bulk", "routing_key/asset_id prefix (<prefix>-000001 in rate, <prefix>-1 in plant)")
	flag.IntVar(&cfg.maxInFlight, "max-in-flight", 32, "max concurrent requests per target")
	flag.BoolVar(&cfg.dryRun, "dry-run", false, "generate batches locally and print zstd compression stats without HTTP")
	flag.IntVar(&cfg.dryRunBatches, "dry-run-batches", 50, "number of batches for -dry-run")
	flag.StringVar(&cfg.batchAttemptsJSONL, "batch-attempts-jsonl", "", "append live bulk HTTP attempts to a JSONL file")
	var plantIDsRaw, resourcesFile string
	var fleetCfg fleetConfig
	flag.StringVar(&plantIDsRaw, "plant-ids", "plant-test-01,plant-test-02,plant-test-03", "comma-separated plant IDs (fleet mode)")
	flag.StringVar(&resourcesFile, "resources-file", "", "JSON day profile of storage and datacenter assets added after solar in each batch (fleet mode)")
	flag.BoolVar(&fleetCfg.resourcesOnly, "resources-only", false, "send only storage and datacenter metering without command listeners")
	flag.StringVar(&fleetCfg.resourcesStateFile, "resources-state-file", "", "approved virtual resource state snapshot from the local scheduler")
	flag.BoolVar(&fleetCfg.resourcesFailover, "resources-failover", false, "allow B metering fallback with a durable retry spool in resource-only mode")
	flag.StringVar(&fleetCfg.listen, "listen", defaultListenAddr, "comma-separated command/metrics listen addresses (fleet mode)")
	registerModelFlags(flag.CommandLine, &fleetCfg.modelConfig)
	registerDeliveryFlags(flag.CommandLine, &fleetCfg.deliveryConfig)
	registerCommandFlags(flag.CommandLine, &fleetCfg.commandConfig)
	if err := parseEnvFlags(flag.CommandLine, os.Args[1:]); err != nil {
		usageError(err)
	}
	if showVersion {
		printVersion()
		return
	}
	set := make(map[string]bool)
	flag.Visit(func(fl *flag.Flag) { set[fl.Name] = true })
	if cfg.compress != "none" && cfg.compress != "zstd" {
		usageError(fmt.Errorf("invalid -compress %q: want none or zstd", cfg.compress))
	}
	if set["producer-id"] && strings.TrimSpace(cfg.producerID) == "" {
		usageError(fmt.Errorf("-producer-id must be nonempty"))
	}
	if cfg.mode != "fleet" {
		if !set["producer-id"] {
			cfg.producerID = "solarsim-bulk"
		}
		if err := validateBulk(&cfg, set); err != nil {
			usageError(err)
		}
	}
	var tgts []string
	var alternates [][]string
	var err error
	if cfg.mode == "fleet" {
		tgts, alternates, err = parseFleetTargets(targetCSV)
	} else {
		tgts, err = parseTargets(targetCSV)
	}
	if err != nil {
		log.Fatal(err)
	}
	if !cfg.dryRun && len(tgts) == 0 {
		log.Fatal("-targets is required unless -dry-run is set")
	}
	cfg.targets = tgts

	if cfg.mode == "fleet" {
		if !set["interval"] {
			cfg.interval = 5 * time.Second
		}
		fleetCfg.targets, fleetCfg.alternates, fleetCfg.interval = cfg.targets, alternates, cfg.interval
		fleetCfg.compress, fleetCfg.producerID = cfg.compress, cfg.producerID
		if !set["producer-id"] {
			fleetCfg.producerID = "solarsim"
		}
		if fleetCfg.resourcesOnly && (resourcesFile == "" || !set["producer-id"] ||
			fleetCfg.producerID == "solarsim" || set["plant-ids"] || set["listen"] ||
			set["state-file"] || set["commands"]) {
			usageError(fmt.Errorf("resource-only fleet requires a resource file and distinct producer ID, with no solar or command options"))
		}
		if err := parseFleetFlags(&fleetCfg, plantIDsRaw); err != nil {
			usageError(err)
		}
		// Solar metering must keep running when the optional resource file is unusable.
		fleetCfg.resources, err = loadResources(resourcesFile, fleetCfg.ids)
		if fleetCfg.resourcesOnly && (err != nil || len(fleetCfg.resources) == 0) {
			usageError(fmt.Errorf("resource-only fleet requires a valid, nonempty resource profile: %v", err))
		}
		if err != nil {
			log.Printf("fleet resources disabled: %v", err)
		} else if resourcesFile != "" {
			log.Printf("fleet resources enabled: %d", len(fleetCfg.resources))
		}
		err = runFleet(context.Background(), fleetCfg)
		if errors.Is(err, errModelConfig) {
			usageError(err)
		}
		var stateErr *stateFileError
		if errors.As(err, &stateErr) {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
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
