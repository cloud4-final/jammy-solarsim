# jammy-solarsim

Standalone solar plant telemetry load simulator for JAMMY (`POST /v1/batches`, `Profile="solar"`).

- Embedded dataset: `data/plant1_solar.csv` (68,778 real grid-scale inverter telemetry rows across 22 inverters)
- Default HTTP encoding: `-compress none` (uncompressed `application/x-protobuf` -> `80+ MB/s` sustained even on 4 vCPU VMs)
- Optional `-compress zstd` (`~89.3%` wire compression)

## Quick Start (Linux amd64 / jammy-load)

```bash
# Download release binary or build from source:
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -o solarsim .

# 1) Fixed wire rate benchmark (e.g. 40 MB/s total = 20 per target; supports 20~80+ MB/s)
./solarsim -mode rate -wire-mb-s 20 -events-per-batch 5000 -warmup 15s -duration 45s \
  -targets http://10.11.20.2:31801,http://10.11.30.2:31802

# 2) Plant fleet mode (e.g. 5,000 inverters every 1s)
./solarsim -mode plant -plants 5000 -interval 1s -duration 60s \
  -targets http://10.11.20.2:31801,http://10.11.30.2:31802
```

## Fleet mode

`-mode fleet` sends telemetry for a fixed set of plants with the current time and obeys curtailment commands from the dispatcher.

```
solarsim -mode fleet -csv testdata/fleet_test.csv \
  -targets http://<ingest-a1>:31801,http://<ingest-a2>:31802 \
  -plant-ids plant-test-01,plant-test-02,plant-test-03 \
  -listen :8080 -interval 5s
```

Flags: `-plant-ids` (default `plant-test-01,plant-test-02,plant-test-03`), `-listen` (default `:8080`), `-commands` (default `true`; `false` disables `/v1/commands`), `-interval` (default `5s` in fleet mode), `-csv` (rows per plant index, base power in kW), `-targets` (required). `-dry-run` is not supported with `-mode fleet`.

Command endpoint `POST /v1/commands` (same contract as the in-cluster plantsim):

- `200 {"status":"acked"}`: accepted; the plant's reported power drops by `reduction_kw` until `valid_until` (never below 0).
- `409 {"status":"stale_epoch"}`: `epoch` is lower than the highest epoch seen for that asset; output is unchanged.
- `400 {"status":"invalid_body"}`: malformed JSON, missing fields, negative epoch, zero `valid_until`, or a `reduction_kw` that is not a finite non-negative number.
- A repeated `command_id` returns its first result.

Metrics: `GET /metrics` exposes `jammy_plantsim_commands_total{result="acked"|"stale_epoch"|"error"}`. Health: `GET /livez`.
