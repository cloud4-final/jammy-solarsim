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

## Fleet install (systemd user unit)

Build from the repository root for Linux amd64:

```bash
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -o solarsim .
```

On the destination host, install the binary and fleet CSV under
`/home/<user>/solarsim` as the service account. Run these commands from the
repository root with the compiled binary available. If replacing an existing
installation, save the current unit, binary, and CSV first.

```bash
install -D -m 0755 solarsim "$HOME/solarsim/solarsim"
install -D -m 0644 testdata/fleet_test.csv "$HOME/solarsim/fleet_test.csv"
install -D -m 0644 deploy/systemd/solarsim-fleet.service \
  "$HOME/.config/systemd/user/solarsim-fleet.service"
```

If an administrator provides a shared bundle under `/srv/jammy-solarsim`, use
its `solarsim` and `fleet_test.csv` as the source paths in the first two
commands. The service still runs the copies in the service account's home.

Edit the installed unit and replace `<INGEST_A1_URL>` and `<INGEST_A2_URL>`
with the two ingest base URLs, including scheme and port. Replace
`<LISTEN_ADDR>` with the interface address reachable by the dispatcher.

```bash
sudo loginctl enable-linger "$USER"
systemctl --user daemon-reload
systemctl --user enable --now solarsim-fleet.service
systemctl --user status solarsim-fleet.service
```

Set `METRICS_HOST` to the actual listen address before checking the counters.
For a wildcard bind, use an address of the host that the listener accepts.

```bash
curl -fsS "http://${METRICS_HOST}:8080/metrics" | grep '^jammy_plantsim_commands_total{'
```

The endpoint reports `acked`, `stale_epoch`, and `error` counters. The
`acked` counter should increase when the simulator accepts a new command.

To revert a new installation:

```bash
systemctl --user disable --now solarsim-fleet.service
rm "$HOME/.config/systemd/user/solarsim-fleet.service"
systemctl --user daemon-reload
```

Remove the home-directory binary and CSV if they were created for this
installation. If replacing an existing installation, restore the saved files
before reloading and restore the previous enablement and running state.
Disable linger with `sudo loginctl disable-linger "$USER"` only if this
installation enabled it and the account has no other services that need it.
