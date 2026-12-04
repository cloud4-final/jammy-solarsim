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
