# Task 14 Step 2 Evidence

Branch: `dataflow-fleet`
Base: `66b9623`
Feature commits: `9302cfb`, `d88601d`, `8c74a19`

Every Go command below was run after setting the requested toolchain path:

```sh
export PATH=$HOME/.cache/jammy-tools/go/bin:$HOME/.cache/jammy-tools/bp-data-go-otel-lint/bin:$HOME/.cache/jammy-tools/bin:$PATH
```

## Test-first compile failure

Added `fleet_test.go` and `testdata/fleet_test.csv` before `fleet.go`, then ran:

```sh
go test ./...
```

Expected compile failure (exit 1):

```text
# github.com/cloud4-final/jammy-solarsim [github.com/cloud4-final/jammy-solarsim.test]
./fleet_test.go:28:28: undefined: fleet
./fleet_test.go:66:7: undefined: newFleet
./fleet_test.go:120:12: undefined: buildFleetBatch
FAIL	github.com/cloud4-final/jammy-solarsim [build failed]
?   	github.com/cloud4-final/jammy-solarsim/pb/jammyv1	[no test files]
FAIL
```

## Commit-unit checks

Each feature commit was checked with `go test ./...` and `go build` before committing.

- `9302cfb feat(fleet): serve POST /v1/commands with epoch fencing and metrics`
  - `go test ./...` → `ok  github.com/cloud4-final/jammy-solarsim 1.255s`; `pb/jammyv1` had no test files.
  - `go build -o "$TMPDIR/solarsim-step1" .` → exit 0.
- `d88601d feat(fleet): telemetry for fixed plant IDs with real time and curtailment`
  - `go test ./...` → `ok  github.com/cloud4-final/jammy-solarsim 1.306s`; `pb/jammyv1` had no test files.
  - `go build -o "$TMPDIR/solarsim-step2" .` → exit 0.
- `8c74a19 docs: fleet mode`
  - `go test ./...` → `ok  github.com/cloud4-final/jammy-solarsim (cached)`; `pb/jammyv1` had no test files.
  - `go build -o "$TMPDIR/solarsim-step3" .` → exit 0.
- Evidence-commit preparation after adding this file: `go test ./...` → `ok  github.com/cloud4-final/jammy-solarsim (cached)`; `pb/jammyv1` had no test files. `go build -o "$TMPDIR/solarsim-evidence" .` → exit 0.

## Design verification block

Ran:

```sh
go vet ./... && go test -race -count=1 ./...
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -o "$TMPDIR/solarsim-linux-amd64" .
go build -o "$TMPDIR/solarsim" .
```

Observed final test output (exit 0):

```text
ok  	github.com/cloud4-final/jammy-solarsim	2.836s
?   	github.com/cloud4-final/jammy-solarsim/pb/jammyv1	[no test files]
```

Both builds exited 0 with no output. The dry-run guard command:

```sh
"$TMPDIR/solarsim" -mode fleet -dry-run
```

printed `-dry-run is not supported with -mode fleet` and exited 2.

## Manual HTTP smoke check

Started the native binary with the design's local target and listener:

```sh
"$TMPDIR/solarsim" -mode fleet -csv testdata/fleet_test.csv -targets http://127.0.0.1:9 -listen 127.0.0.1:18080 >"$smoke_log" 2>&1 &
sim_pid=$!
```

Posted a valid command and read metrics:

```sh
curl -sS -XPOST 127.0.0.1:18080/v1/commands -d '{"command_id":"smoke-1","instruction_id":"smoke-instruction","asset_id":"plant-test-01","reduction_kw":"2.000","generation":1,"epoch":1,"valid_until":"2030-01-01T00:00:00Z"}'
curl -sS 127.0.0.1:18080/metrics | grep commands_total
```

Observed:

```text
{"status":"acked"}
# TYPE jammy_plantsim_commands_total counter
jammy_plantsim_commands_total{result="acked"} 1
jammy_plantsim_commands_total{result="stale_epoch"} 0
jammy_plantsim_commands_total{result="error"} 0
2026/12/06 23:14:23 fleet send http://127.0.0.1:9 batch=solarsim-f0702393-fleet-000001 status=0
```

The smoke process was stopped using `kill "$sim_pid"` followed by `wait "$sim_pid"`; the endpoint remained responsive after the expected failed send to port 9.
