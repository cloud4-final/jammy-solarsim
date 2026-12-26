# jammy-solarsim

JAMMY 수집기로 태양광 텔레메트리를 보냅니다. `rate`와 `plant`는 인버터 22대의 실측 CSV로 부하를 생성합니다. `fleet`은 고정된 발전소 ID에 태양 위치와 날씨를 반영하고 출력 제한 명령을 적용합니다.

## 빠른 시작

`make build`로 현재 OS용 `./solarsim`을 빌드합니다. Linux amd64용 배포본은 해당 커밋의 CI artifact `solarsim-linux-amd64`를 사용합니다. 예제에서 `<ingest-a1-url>` 같은 값은 접속 가능한 HTTP(S) 주소로 바꿉니다.

| 시나리오 | 실행 |
| --- | --- |
| Fleet 텔레메트리만 전송 | `./solarsim -mode fleet -targets '<ingest-a1-url>,<ingest-a2-url>' -commands=false` |
| 출력 제한 명령 한 건 | Fleet에서 `-commands=true`를 사용합니다. 아래 `curl`을 실행합니다. |
| HA 장애 테스트용 부하 | `./solarsim -mode rate -wire-mb-s 20 -events-per-batch 5000 -warmup 15s -duration 45s -targets '<ingest-a1-url>,<ingest-a2-url>'` |
| HA/DR 전환 훈련 | `./solarsim -mode fleet -targets '<ingest-a1-url>,<ingest-a2-url>' -fallback-targets '<ingest-b-url>' -listen '<site-a-listen-address>:8080,<site-b-listen-address>:8080' -state-file ./fleet-state.json` |

부하 테스트는 대상 2개에 각각 20 MB/s를 요청하므로 목표 합계는 40 MB/s입니다. `-wire-mb-s 40`으로 다시 실행하면 대상당 40 MB/s, 합계 80 MB/s가 목표입니다. 실제 전송량은 결과 JSON에서 확인합니다.

### Bulk 부하

`rate`에서는 아래 설정 중 정확히 하나를 지정합니다. 이전의 암묵적인 10 MB/s 기본값을 사용하던 스크립트에는 `-wire-mb-s 10`을 추가합니다.

| 플래그 | 대상당 목표 |
| --- | --- |
| `-wire-mb-s` | HTTP body MB/s (10⁶ B/s). zstd를 사용하면 압축 후 크기 |
| `-raw-mb-s` | 압축 전 protobuf MB/s (10⁶ B/s) |
| `-events-s` | 초당 이벤트 수 |

Scheduler는 대상별로 직전 배치의 실제 크기나 이벤트 수에 맞춰 간격을 조정합니다. Worker는 ticket을 받은 시각을 배치의 모든 `event_time`에 쓰고 바로 전송합니다. 대상별 `-max-in-flight` 기본값은 32입니다. 전송 슬롯이 모두 사용 중인 시점에는 `not_sent`를 집계합니다. `-duration 0`이면 SIGINT 또는 SIGTERM까지 실행되고 60초마다 JSON 진행 요약을 출력합니다. 종료 요약에는 HTTP 응답 상태, 전송량과 고정 bucket 기반 지연 분위수가 포함됩니다.

`rate`와 `plant`는 기본적으로 `profile=synth-small`, `producer_id=solarsim-bulk`, `asset-prefix=bulk`를 사용합니다. `synth-small`은 최대 256 B의 solar protobuf를 pad로 사용합니다. `-profile synth-large`의 `-synth-blob-bytes`는 1–65536 B이며 기본은 4096 B입니다. 배치가 ingest 크기 제한에 가까워지면 synth-large의 배치당 최대 이벤트 수를 낮춥니다. `-profile solar`로 실제 solar payload 부하를 보낼 수 있습니다.

`plant`는 `-plants N`개의 `<prefix>-1`부터 `<prefix>-N`까지의 asset을 대상에 나눠 보내며, asset마다 CSV 인버터 하나를 사용합니다. 각 `-interval` 동안 각 asset에 한 이벤트를 생성합니다.

기본 zstd 설정(`SpeedFastest`)으로 같은 내장 CSV에서 50배치 × 1,000이벤트를 전송 없이 생성했습니다.

| 명령 | Raw bytes | Wire bytes | 절감률 |
| --- | ---: | ---: | ---: |
| `./solarsim -dry-run -events-s 20000 -compress zstd -profile solar` | 5,495,602 | 429,602 | 92.18% |
| `./solarsim -dry-run -events-s 20000 -compress zstd` | 6,164,618 | 605,248 | 90.18% |

### 출력 제한 명령

`<fleet-url>`, `<command-id>`, `<instruction-id>`, `<plant-id>`를 바꿉니다. `epoch`는 현재 dispatch epoch를 사용합니다. Linux에서 아래 명령은 5분 뒤 만료되는 2.500 kW 출력 제한을 전송합니다.

```bash
valid_until=$(date -u -d '+5 minutes' +%Y-%m-%dT%H:%M:%SZ)
curl -i -X POST '<fleet-url>/v1/commands' \
  -H 'Content-Type: application/json' \
  -d '{"command_id":"<command-id>","instruction_id":"<instruction-id>","asset_id":"<plant-id>","reduction_kw":"2.500","generation":1,"epoch":5,"valid_until":"'"$valid_until"'"}'
```

- `200 acked`이면 출력 제한을 적용합니다. 같은 `instruction_id`의 새 명령은 이전 목표를 대체하며, 서로 다른 instruction은 합산합니다. 적용과 해제에는 기본 `-curtail-ramp-pct-s 10`이 적용됩니다. `0`을 지정하면 즉시 적용합니다.
- `404 unknown_asset`이면 `-plant-ids`에 등록된 ID를 확인합니다.
- `409 stale_epoch`이면 해당 발전소에 기록된 값보다 낮은 `epoch`입니다.
- `400 invalid_body`이면 JSON과 필수 필드를 확인합니다. `reduction_kw`는 0 이상의 유한한 수를 담은 문자열입니다.
- 명령 결과의 재응답 기한은 `valid_until + 1h`입니다. 기한 전까지 같은 `command_id`에는 첫 결과를 반환하고, 기한이 지나면 새 요청으로 평가합니다. 만료된 결과를 정리한 뒤에도 유효한 결과가 100,000건이면 기존 결과를 보존하고 새 ID에는 재시도 가능한 HTTP 500과 `{"status":"capacity"}`를 반환합니다. 상한으로 처음 거절할 때 프로세스당 한 번 WARN 로그를 남깁니다. 슬롯이 비면 새 ID를 다시 받을 수 있습니다.
- `-state-file`을 지정하면 명령 결과, 발전소별 최고 epoch, 활성 출력 제한을 재시작 후 복원합니다. 파일 저장에 실패하면 `500 error`를 반환하며 같은 ID로 재시도할 수 있습니다. 재시작 때 파일을 읽었거나 파일 교체 후 상위 디렉터리 동기화에 실패했으면 명령 요청을 처리하기 전에 상위 디렉터리를 동기화합니다. 동기화가 실패하는 동안에는 새 ID와 기존 ID 모두 `500 error`를 받습니다. 동기화에 성공하면 재응답 기한(`valid_until + 1h`) 전까지 저장된 결과를 반환합니다.

### 태양광 출력 목표 추종 시험

출력 목표 추종을 검증하는 태양광 시험 fleet에는 `-curtail-target-tracking`을 추가합니다. 지시를 받을 때 30초 이내의 발전 가능 출력에서 요청 감축량을 빼 목표 출력을 저장합니다. 이후 발전 가능 출력이 떨어지면 적용 감축량을 줄이고, 출력이 이미 목표 아래면 추가 감축하지 않습니다. 일사가 강해져도 적용 감축량은 해당 지시량 이내입니다.

같은 설비의 서로 다른 지시는 앞 지시가 해제될 때까지 재시도 응답을 받습니다. 같은 지시의 재전송은 저장된 응답을 재사용하고 변경 지시는 기존 기준 출력을 유지합니다. 기준값과 목표는 명령 상태 파일에 보존합니다. 기존 활성 지시를 마친 시점에 시험 모드를 켭니다. `jammy_solarsim_plant_target_output_kw`를 실제 출력 및 적용 감축량과 같은 시각에 읽어 목표 편차와 제어 효과를 분리합니다.

### HA/DR 전환 확인

Fleet은 primary 대상마다 전송 lane을 두고 같은 배치를 보냅니다. HTTP 202 응답 본문을 `-send-timeout` 안에 끝까지 읽으면 성공으로 집계합니다. 재시도 시 같은 `batch_id`와 body를 사용하고 전환 뒤에도 lane의 queue를 유지합니다.

| 구성 | 정상 시 전송 | 장애 시 전환 |
| --- | --- | --- |
| `-targets '<ingest-a1-url>,<ingest-a2-url>'` | 두 대상에 같은 배치 전송. 두 경로에서 저장될 수 있음 | fallback 목록을 비워 두면 각 기본 대상에서 재시도 |
| `-targets '<ingest-a1-url>' -fallback-targets '<ingest-a2-url>'` | 한 대상에 전송 | 기본 대상에서 연속 실패 기준(기본 3회)에 도달하면 fallback으로 전환 |
| `-targets '<ingest-a1-url>\|<alternate-url>[\|<alternate-url2>],<ingest-a2-url>'` (fleet 전용) | 대상마다 `\|`로 대체 주소를 지정. 같은 배치는 대상당 한 주소로만 전송 | 연결 수준 오류(dial·timeout·no route)가 나면 같은 시도 안에서 같은 대상의 나머지 주소를 한 번씩 바로 시도(각각 `-send-timeout` 적용)하고, 모두 실패해야 실패 1회로 셈. 성공한 주소를 다음 시도의 시작점으로 쓰며 `-probe-interval`이 지난 뒤의 시도는 첫 주소부터 시작. HTTP 5xx는 주소를 바꾸지 않음. 중복 검사는 대상 간 첫 주소(primary)끼리만 적용하고, 대체 주소는 다른 대상의 대체 주소·첫 주소와 같아도 되지만 자기 대상 안에서는 중복될 수 없음(교차 구성 `http://A:31801\|http://B:31801,http://B:31802\|http://A:31802` 허용, B는 두 대상의 배치를 각각 한 번씩 받음). 어느 주소로든 202를 받으면 연속 실패 횟수를 초기화하고, fallback 중 probe는 주소를 번갈아 시도 |

`-send-timeout` 기본값은 `5s`, `-failover-after`는 `3`, `-probe-interval`은 `15s`입니다. 재시도도 연속 실패 횟수에 포함합니다. Probe가 연속 두 번 성공하면 primary로 복귀합니다. `-compress zstd`는 fleet에도 적용됩니다.

fleet에서 `-retry-spool-dir=/path/to/private-dir`를 지정하면 배치와 전송할 대상 목록을 디스크에 기록한 뒤 요청합니다. 같은 경로에서 다시 시작하면 마지막 활성 거점을 유지하고, 아직 완료되지 않은 대상에 기존 ID와 전송 본문 그대로 보냅니다. 디렉터리 권한은 0700이며 부모 디렉터리는 미리 준비합니다. 본문 크기를 포함한 대기 파일 상한은 기본 64 MiB(`-retry-spool-bytes`)입니다. 디스크에는 파일 갱신용 여유 공간도 필요합니다.

`-mode=fleet -resources-only`는 ESS·데이터센터 계량 전용 송신입니다. `-resources-file`과 별도 `-producer-id`가 필요합니다. 이 모드에서 태양광 이벤트와 명령 HTTP 리스너는 꺼져 있습니다. 기존 태양광과 다른 스풀 디렉터리를 쓰고, 해당 거점으로 승인된 주소만 `-targets`에 지정합니다. 프로필의 결측 슬롯은 그대로 유지하며 발행할 계량이 없으면 배치를 건너뜁니다.

ESS·데이터센터의 거점 전환이 승인된 환경에서는 `-resources-failover`, `-fallback-targets`, `-retry-spool-dir`를 함께 지정합니다. `-confirm-failover`로 기본 거점의 재확인을 켤 수 있습니다. 수신 주소와 전용 스풀의 대기 건수를 먼저 확인하고, systemd의 IP 허용 목록에도 승인된 대체 주소를 추가합니다. 대기 중인 배치는 같은 ID와 본문으로 대체 거점에 전송됩니다.

JAMMY 운영용 설정은 [B 대체 거점 systemd drop-in](deploy/site-b/jammy-a-resource-metering.service.d/fallback.conf)에 있습니다. A 전용 송신기를 중지한 뒤 기존 스풀이 비었는지 확인하고, 별도 경로 `spool-b-fallback`을 서비스 계정 소유·0700으로 준비합니다. 두 경로에 배치 파일이 있으면 해당 스풀의 설정으로 송신을 끝낸 뒤 전환하거나 원복합니다.

- 디스크 모드에서는 대기 건수나 바이트 상한에 닿으면 기존 저장분을 보존하고 새 배치를 받지 않습니다. `jammy_solarsim_retry_spool_blocked_total`에서 제외된 생성 시도를 확인합니다. 디스크 모드의 대기분에는 메모리 큐의 최대 보관 시간과 종료 시 삭제를 적용하지 않습니다.
- HTTP 202 및 최종 거절은 해당 대상의 대기를 종료합니다. 최종 거절은 배치 ID와 상태 코드를 로그에 기록합니다. 수신 뒤 완료 기록 전에 프로세스가 멈추면 같은 배치가 다시 전송될 수 있어 수신기의 중복 처리가 필요합니다.
- 기존 대기분이 있으면 송신자·대상 순서·대체 주소·압축 설정을 바꾸기 전에 큐를 처리합니다. 설정이 다른 프로세스와 동시 실행을 거부합니다. 이 설정을 생략한 fleet은 기존 메모리 큐를 사용합니다.

## 설정과 설치

모든 플래그는 `SOLARSIM_<FLAG_UPPER_SNAKE>` 환경 변수로 설정할 수 있습니다. 예를 들어 `-send-timeout`은 `SOLARSIM_SEND_TIMEOUT`입니다. 명령줄 플래그가 환경 변수보다 우선합니다. fleet 전용 플래그는 해당 모드에서만 사용할 수 있습니다. 허용되지 않는 CLI 플래그나 환경 변수를 지정하면 exit 2로 종료합니다.

Fleet의 `-resources-file`은 태양광과 같은 배치에 ESS·데이터센터 시험 계량을 넣습니다. Schema v1은 `step_minutes`와 하루를 빠짐없이 채운 `power_kw` 배열을 사용합니다. ESS 항목에는 `capacity_kwh`와 같은 길이의 `soc_pct` 배열이 필요합니다. Schema v2에서 ESS의 두 배열이 같은 위치에 `null`이면 그 재생 구간에는 ESS 이벤트를 만들지 않습니다. 유효한 0 kW·0%는 값으로 전송합니다. 값은 한국 시각 기준으로 재생됩니다. 파일을 생략하면 기존 태양광 배치를 전송합니다. 운영에서는 A·B 수신·저장·재주입의 새 프로필 호환을 확인한 뒤 설정합니다.

| 적용 범위 | 플래그 |
| --- | --- |
| 모든 모드 | `mode`, `targets`, `compress`, `producer-id`, `version` |
| `rate` | `wire-mb-s`, `raw-mb-s`, `events-s`, `assets` |
| `plant` | `plants` |
| `plant`, `fleet` | `interval` |
| `rate`, `plant` | `profile`, `asset-prefix`, `events-per-batch`, `csv`, `duration`, `warmup`, `grace`, `max-in-flight`, `dry-run`, `dry-run-batches`, `batch-attempts-jsonl`, `synth-blob-bytes` (`synth-large` 전용) |
| `fleet` | `plant-ids`, `plant-capacity-kw`, `plant-lat`, `plant-lon`, `weather-seed`, `sky`, `listen`, `commands`, `state-file`, `fallback-targets`, `send-timeout`, `failover-after`, `probe-interval`, `retry-buffer`, `retry-max-age`, `retry-backoff-max`, `retry-spool-dir`, `retry-spool-bytes`, `curtail-ramp-pct-s`, `curtail-delay` |

Fleet 기본 주기는 `5s`, 기본 listen은 `:8080`입니다. `-plant-ids` 기본값은 `plant-test-01,plant-test-02,plant-test-03`입니다. `-plant-capacity-kw`, `-plant-lat`, `-plant-lon`에는 전체 발전소의 공통값 하나 또는 발전소 ID 순서에 맞춘 쉼표 목록을 지정할 수 있습니다. Fleet은 `solar` 프로필과 기본 producer ID `solarsim`을 사용합니다.

**명령 API 노출 주의.** 기본 `:8080`은 모든 인터페이스에서 수신하며 명령 API에는 인증이 없습니다. 운영 환경에서는 `-listen`을 사이트 NIC 주소에만 바인드하세요. 명령 대상은 `-plant-ids`에 등록한 발전소로 제한합니다.

Linux 호스트에서 서비스 계정으로 실행합니다.

```bash
deploy/install.sh ./solarsim-linux-amd64
# Edit ~/.config/solarsim/fleet.env
systemctl --user daemon-reload
systemctl --user enable --now solarsim-fleet.service
systemctl --user status solarsim-fleet.service
```

`solarsim -version`은 `version`, `revision`, `modified`를 출력합니다. 설치기는 Git 정보가 있는 artifact를 검사하고 `modified=true`이면 거부합니다. 로컬 테스트에서만 `--allow-dirty`로 우회할 수 있습니다. 설치기는 기존 env를 유지합니다. 설치 파일은 출력된 타임스탬프 백업 디렉터리에 보관합니다. 복원하려면 서비스를 중지하고 `deploy/install.sh --revert '<backup-dir>'`를 실행한 뒤 `systemctl --user daemon-reload`를 실행합니다. 첫 설치를 되돌릴 때는 중지 전에 `systemctl --user disable solarsim-fleet.service`를 실행합니다. 이전 서비스를 복원했다면 필요에 따라 다시 시작합니다. 복원 시 `fleet-state.json`도 백업 시점으로 돌아갑니다. 서비스가 백업 이후 받은 명령 상태는 복원본에 포함되지 않습니다. 기존 `fleet_test.csv`는 백업에 포함됩니다.

Bulk는 `~/.config/solarsim/bulk-example.env`를 `bulk-<이름>.env`로 복사해 모드, 대상, 압축과 볼륨을 설정합니다. `systemctl --user start solarsim-bulk@<이름>`으로 실행하고 `systemctl --user stop solarsim-bulk@<이름>`으로 종료합니다. 요약은 `journalctl --user -u solarsim-bulk@<이름>`에서 확인합니다. Bulk unit은 `CPUQuota=150%`와 `Nice=10`을 적용합니다.

### Bulk 배치 전송 기록

`-batch-attempts-jsonl /절대경로/attempts.jsonl`을 지정하면 `rate`, `plant`에서 배치 전송 시도마다 한 줄을 파일에 추가합니다. systemd에서는 `~/.config/solarsim/bulk-<이름>.env`에 `SOLARSIM_BATCH_ATTEMPTS_JSONL=/절대경로/attempts.jsonl`을 추가하고 해당 인스턴스를 시작하거나 재시작합니다. 서비스 계정이 쓸 수 있는 기존 디렉터리에 인스턴스별 파일을 지정하세요. 새 파일은 권한 `0600`으로 생성합니다. 옵션의 기본값은 빈 문자열이며 `-dry-run`은 파일을 열지 않습니다.

- `batch_id`와 `send_started_at`(UTC RFC 3339)를 기록합니다. 줄 순서는 완료 순서에 따라 달라질 수 있습니다. `measured=false`는 워밍업 구간입니다.
- `target_index`는 `SOLARSIM_TARGETS` 또는 `-targets`에 지정한 순서의 1부터 시작하는 번호입니다. JSONL에는 URL과 원본 네트워크 오류 문자열이 들어가지 않습니다.
- `http_status=0`은 응답 헤더를 받기 전에 실패했다는 뜻입니다. `transport_failure`에는 `timeout`, `canceled`, `transport_error`, `request_error` 중 해당 값이 들어갑니다. 응답 본문을 읽다가 실패하면 HTTP 상태와 실패 유형을 함께 기록합니다.
- 배치 ID가 일치하는 202 응답의 `receipt`에는 `batch_id`, `accepted`, `rejected`, `duplicate`가 들어갑니다. 503이나 타임아웃 뒤의 저장 여부는 별도 확인이 필요합니다.

기록 파일을 열거나 쓰는 데 실패하면 실행을 중단합니다. 종료 시 파일을 동기화하고 오류를 종료 상태에 반영합니다. 장시간 실행에서는 파일 크기와 여유 디스크를 확인하세요.

로그아웃 후에도 서비스가 필요하면 관리자에게 `sudo loginctl enable-linger "$USER"`를 요청합니다.

## 상태와 문제 해결

| 확인 항목 | 조치 |
| --- | --- |
| `GET /livez` | 프로세스가 HTTP 요청에 응답하는지 확인합니다. |
| `GET /readyz`가 503 | 현재 시각 기준으로 최근 `3 × interval` 동안 어느 대상으로도 전송에 성공하지 못했습니다. 주소와 연결 상태를 확인하고 `/metrics`에서 전송 실패와 재시도 queue를 확인합니다. |
| `stale_epoch` | `GET /v1/state`에서 발전소별 `max_epoch`를 확인하고 현재 dispatch epoch를 사용합니다. |
| Port in use | `ss -ltnp`로 포트를 확인합니다. `-listen` 또는 `SOLARSIM_LISTEN`의 주소 중 하나라도 바인드에 실패하면 시작에 실패합니다. |
| `GET /v1/state` | 발전소 ID, 현재 대상 세트, 최고 epoch, 만료 전 출력 제한을 확인합니다. |

### `GET /metrics`

- `jammy_solarsim_send_attempts_total{target,result,code}`와 `jammy_solarsim_batches_delivered_total{target}`에서 전송 결과를 확인합니다.
- `jammy_solarsim_batches_dropped_total{target,reason}`과 `jammy_solarsim_retry_queue_batches{target}`에서 재시도 대기와 유실을 확인합니다.
- `jammy_solarsim_last_success_timestamp_seconds{target,set}`는 마지막 전송 성공 시각을 Unix 초로 표시합니다. 성공 이력이 없으면 0입니다.
- `jammy_solarsim_active_set{set}`은 활성 세트 `primary` 또는 `fallback`에 1을 표시합니다.
- `jammy_solarsim_plant_available_kw`, `jammy_solarsim_plant_output_kw`, `jammy_solarsim_plant_curtailment_kw`는 발전소별 가용 출력, 실제 출력, 감축량입니다.
- `jammy_plantsim_commands_total{result}`는 명령 응답을, `jammy_solarsim_build_info{version,revision}`는 빌드 정보를 표시합니다.

`target` 라벨에는 URL의 host와 명시된 포트만 포함합니다.

### Fleet 거점 전환 재확인

fleet에서 `-confirm-failover`를 선택하면 네트워크 실패, 408 및 5xx만 거점 장애 횟수로 셉니다. 입력 거절과 429는 거점 장애 횟수를 초기화하며, 429의 재시도에는 기존 `Retry-After` 규칙을 사용합니다. 모든 primary 차선이 실패 기준에 도달하면 한 회차를 병렬로 더 확인합니다. 이 확인은 이미 대기 중인 같은 배치를 사용하고 primary와 대체 주소를 주소마다 `-send-timeout`으로 확인하므로, 확인 시간은 최대 `-send-timeout` × 주소 수입니다. 하나라도 수신 가능하면 primary를 유지합니다. 확인 요청과 이후 재시도는 같은 ID를 사용할 수 있으므로 수신 중복 처리가 필요합니다. 설정을 생략하면 기존 전환 기준을 사용합니다.
