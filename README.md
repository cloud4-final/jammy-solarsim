# jammy-solarsim

JAMMY 수집기로 태양광 텔레메트리를 보냅니다. 기본 CSV에는 인버터 22대의 실측 데이터가 들어 있습니다. `fleet` 모드는 고정된 발전소 ID를 사용하고 출력 제한 명령을 반영합니다.

## 빠른 시작

`make build`로 현재 OS용 `./solarsim`을 빌드합니다. Linux amd64용 파일은 `make dist`로 빌드합니다. 예제에서 `<ingest-a1-url>` 같은 값은 접속 가능한 HTTP(S) 주소로 바꿉니다.

| 시나리오 | 실행 |
| --- | --- |
| Fleet 텔레메트리만 전송 | `./solarsim -mode fleet -csv testdata/fleet_test.csv -targets '<ingest-a1-url>,<ingest-a2-url>' -commands=false` |
| 출력 제한 명령 한 건 | Fleet에서 `-commands=true`를 사용합니다. 아래 `curl`을 실행합니다. |
| HA 장애 테스트용 부하 | `./solarsim -mode rate -wire-mb-s 20 -events-per-batch 5000 -warmup 15s -duration 45s -targets '<ingest-a1-url>,<ingest-a2-url>'` |
| HA/DR 전환 훈련 | `./solarsim -mode fleet -csv testdata/fleet_test.csv -targets '<ingest-a1-url>,<ingest-a2-url>' -fallback-targets '<ingest-b-url>' -listen '<site-a-listen-address>:8080,<site-b-listen-address>:8080' -state-file ./fleet-state.json` |

부하 테스트는 대상 2개에 각각 20 MB/s를 요청하므로 목표 합계는 40 MB/s입니다. `-wire-mb-s 40`으로 다시 실행하면 대상당 40 MB/s, 합계 80 MB/s가 목표입니다. 실제 전송량은 결과 JSON에서 확인합니다.

### 출력 제한 명령

`<fleet-url>`, `<command-id>`, `<instruction-id>`, `<plant-id>`를 바꿉니다. `epoch`는 현재 dispatch epoch를 사용합니다. Linux에서 아래 명령은 5분 뒤 만료되는 2.500 kW 출력 제한을 전송합니다.

```bash
valid_until=$(date -u -d '+5 minutes' +%Y-%m-%dT%H:%M:%SZ)
curl -i -X POST '<fleet-url>/v1/commands' \
  -H 'Content-Type: application/json' \
  -d '{"command_id":"<command-id>","instruction_id":"<instruction-id>","asset_id":"<plant-id>","reduction_kw":"2.500","generation":1,"epoch":5,"valid_until":"'"$valid_until"'"}'
```

- `200 acked`이면 만료 시각까지 출력 제한을 반영합니다. 제한을 합산하며 출력의 하한은 0 kW입니다.
- `409 stale_epoch`이면 해당 발전소에 기록된 값보다 낮은 `epoch`입니다.
- `400 invalid_body`이면 JSON과 필수 필드를 확인합니다. `reduction_kw`는 0 이상의 유한한 수를 담은 문자열입니다.
- 명령 결과의 재응답 기한은 `valid_until + 1h`입니다. 기한 전까지 같은 `command_id`에는 첫 결과를 반환하고, 기한이 지나면 새 요청으로 평가합니다. 만료된 결과를 정리한 뒤에도 유효한 결과가 100,000건이면 기존 결과를 보존하고 새 ID에는 재시도 가능한 HTTP 500과 `{"status":"capacity"}`를 반환합니다. 상한으로 처음 거절할 때 프로세스당 한 번 WARN 로그를 남깁니다. 슬롯이 비면 새 ID를 다시 받을 수 있습니다.
- `-state-file`을 지정하면 명령 결과, 발전소별 최고 epoch, 활성 출력 제한을 재시작 후 복원합니다. 파일 저장에 실패하면 `500 error`를 반환하며 같은 ID로 재시도할 수 있습니다. 재시작 때 파일을 읽었거나 파일 교체 후 상위 디렉터리 동기화에 실패했으면 명령 요청을 처리하기 전에 상위 디렉터리를 동기화합니다. 동기화가 실패하는 동안에는 새 ID와 기존 ID 모두 `500 error`를 받습니다. 동기화에 성공하면 재응답 기한(`valid_until + 1h`) 전까지 저장된 결과를 반환합니다.

### HA/DR 전환 확인

fleet 전송과 probe는 HTTP 202 응답 본문을 `-send-timeout` 안에 끝까지 읽은 경우에만 성공으로 집계합니다.

1. 기본 대상 중 하나를 중단합니다. 다른 대상으로 전송이 성공하면 `primary`를 유지합니다.
2. 기본 대상을 모두 중단합니다. 모든 기본 URL이 각자 완료한 요청에서 연속 실패 기준(기본 3회)에 도달하면 다음 fleet 틱부터 `fallback`으로 보냅니다. 전송에 성공하면 해당 URL의 연속 실패 횟수를 0으로 되돌립니다. 진행 중인 요청 때문에 건너뛴 틱은 `skipped`로 기록하며 연속 실패 횟수는 그대로 유지합니다. 타임아웃은 해당 요청의 실패로 한 번 집계합니다.
3. 기본 대상을 복구합니다. fleet 전송 주기와 별개로 기본 15초마다 기본 대상에 probe 배치를 보냅니다. 연속 두 probe 틱에서 각각 기본 대상 하나 이상에서 probe가 성공하면 `primary`로 돌아옵니다.

`-send-timeout` 기본값은 `3s`, `-failover-after`는 `3`, `-probe-interval`은 `15s`입니다. `-fallback-targets`를 비워 두면 자동 전환이 꺼집니다. 두 대상 목록에 동일한 URL이 있으면 시작 시 오류를 반환합니다.

## 설정과 설치

모든 플래그는 `SOLARSIM_<FLAG_UPPER_SNAKE>` 환경 변수로 설정할 수 있습니다. 예를 들어 `-send-timeout`은 `SOLARSIM_SEND_TIMEOUT`입니다. 명령줄 플래그가 환경 변수보다 우선합니다. fleet 전용 플래그의 환경 변수는 `-mode fleet`에서만 적용합니다.

Fleet 기본 주기는 `5s`, 기본 listen은 `:8080`입니다. `-plant-ids` 기본값은 `plant-test-01,plant-test-02,plant-test-03`입니다. CSV 인버터 인덱스와 발전소 ID 순서를 맞춥니다. 샘플 CSV에서 네 번째 발전소를 사용하려면 `-plant-ids plant-test-01,plant-test-02,plant-test-03,pv-smoke-01`을 지정합니다. `pv-smoke-01`의 기본 출력은 60 kW입니다.

**명령 API 노출 주의.** 기본 `:8080`은 모든 인터페이스에서 수신하며 명령 API에는 인증이 없습니다. 운영 환경에서는 `-listen`을 사이트 NIC 주소에만 바인드하세요. 명령에 임의의 `asset_id`를 사용하면 상태 파일에 저장되는 발전소별 최고 epoch 항목이 늘어날 수 있습니다.

Linux 호스트에서 서비스 계정으로 실행합니다.

```bash
make dist
deploy/install.sh
# Edit ~/.config/solarsim/fleet.env
systemctl --user daemon-reload
systemctl --user enable --now solarsim-fleet.service
systemctl --user status solarsim-fleet.service
```

설치기는 기존 env를 유지합니다. 설치 파일은 출력된 타임스탬프 백업 디렉터리에 보관합니다. 복원하려면 서비스를 중지하고 `deploy/install.sh --revert '<backup-dir>'`를 실행한 뒤 `systemctl --user daemon-reload`를 실행합니다. 첫 설치를 되돌릴 때는 중지 전에 `systemctl --user disable solarsim-fleet.service`를 실행합니다. 이전 서비스를 복원했다면 필요에 따라 다시 시작합니다. 명령 상태 파일은 설치와 복원 과정에서 유지됩니다.

로그아웃 후에도 서비스가 필요하면 관리자에게 `sudo loginctl enable-linger "$USER"`를 요청합니다.

## 상태와 문제 해결

| 확인 항목 | 조치 |
| --- | --- |
| `GET /livez` | 프로세스가 HTTP 요청에 응답하는지 확인합니다. |
| `GET /readyz`가 503 | 현재 시각 기준으로 최근 `3 × interval` 동안 어느 대상으로도 전송에 성공하지 못했습니다. 대상 주소와 연결 상태를 확인하고 `/metrics`에서 `rejected`, `error`, `skipped`를 봅니다. |
| `stale_epoch` | `GET /v1/state`에서 발전소별 `max_epoch`를 확인하고 현재 dispatch epoch를 사용합니다. |
| Port in use | `ss -ltnp`로 포트를 확인합니다. `-listen` 또는 `SOLARSIM_LISTEN`의 주소 중 하나라도 바인드에 실패하면 시작에 실패합니다. |
| `GET /v1/state` | 발전소 ID, 현재 대상 세트, 최고 epoch, 만료 전 출력 제한을 확인합니다. |

### `GET /metrics`

- `jammy_solarsim_send_total{target,result}`은 `accepted`, `rejected`, `error`, `skipped`를 집계합니다.
- `jammy_solarsim_last_success_timestamp_seconds{target}`는 마지막 전송 성공 시각을 Unix 초로 표시합니다. 성공 이력이 없으면 0입니다.
- `jammy_solarsim_active_set{set}`은 활성 세트 `primary` 또는 `fallback`에 1을 표시합니다.
- `jammy_plantsim_commands_total{result}`는 `acked`, `stale_epoch`, `error`를 집계합니다.

`target` 라벨에는 URL의 host와 명시된 포트만 포함합니다.
