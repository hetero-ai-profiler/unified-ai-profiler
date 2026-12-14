# Mobilint NPU 측정기 (SNU) — 전달본 20261117

`example_measurer.py` 를 Mobilint SDK(mbltml · qbruntime)로 바꾼 측정기입니다. `tests/` 확인 시험 9개(11-12 수정본)를 통과합니다 (결과는 §5).

- 대상: Mobilint ARIES (MLA100 / MLA400), Ubuntu 22.04 · Python 3.10
- SDK: mbltml · mobilint-qb-runtime 1.2.0 · vllm-mblt 0.2.0 (vLLM 0.11.2)
- 1030 전달본 이후 바뀐 것: 계약 §6d 실패 처리 · `request.*` 의 `device.id` · MLA400 보드 전력 표시 (§5)

## 1. 회신 — 지원 Kind · 필수 4개

| Kind | 지원 | 출처 |
|---|---|---|
| poll | ✓ | mbltml (온도 · 전력 · 클럭 · 메모리 · 활용률) |
| callback | ✓ | vLLM-mblt 서빙 프로세스 안 qbruntime trace + 요청 기록 (주입기 `mblt_inject/`) → `kernel` · `copy` · `sync` · `api` · `request.*` |
| file | ✓ | qbruntime 세션 trace JSON (`samples/qbruntime_trace_yolov8s.json`) |

| 필수 4개 | 지원 | 출처 |
|---|---|---|
| 연산 시작 시각 · 끝 시각 | ✓ | qbruntime trace 의 `run npu` 구간. ts 는 호스트 CLOCK_MONOTONIC µs → `offset_a = 0`, ns 로 ×1000 |
| `process.id` | ✓ | trace 의 pid |
| `device.id` | ✓ | trace 에 장치 번호가 없어 pid 로 카드를 찾음 — ① mbltml `mbltmlGetProcessInfos`(폴링 때 카드별 사용 프로세스) ② 그것으로 없거나 여러 장이면 `/proc/<pid>/fd` 에서 그 프로세스가 연 `/dev/ariesN`. 한 장으로 정해질 때만 싣고, 아니면 버리고 `profiler.device.unresolved` 로 셈 |

- 장치 식별: mbltml 에 uuid 가 없어 인벤토리에 **bdf** 를 싣습니다.

## 2. 파일

| 파일 | 내용 |
|---|---|
| `mobilint_measurer.py` | 측정기 |
| `xsc_transport.py` | 제노스큐브 전송 모듈 (10-30 과 같음, 수정 없이 import) |
| `mblt_inject/sitecustomize.py` | 서빙 프로세스용 주입기 (서빙 코드 수정 없음, `PYTHONPATH` 로 주입) |
| `collector_stub_v10.py` · `validate.py` · `schema.json` | 11-09 kit 원본 |
| `tests/` 9개 | 11-12 수정본. 측정기 실행 줄만 `mobilint_measurer.py` 로 바꿈. `t_spool_cap.sh` 는 전체 상한 옵션을 `--spool-disk-max-mb` 로, 판정이 평문 스풀을 읽어 `--spool-compress none` 을 붙이고 로그 확인 글자도 맞춤 |
| `samples/qbruntime_trace_yolov8s.json` | 세션 결과 파일 샘플 |
| `samples/measurer_poll_board_1117.ndjson` | 11-17 측정기 봉투 + 한 회차 poll (MLA400 보드 전력 표시 포함) |
| `samples/request_bundle_device_id_1117.ndjson` | 통합 테스트(11-12, Qwen3-4B · 카드 0)의 요청 하나 — `device.id` 100 |
| `samples/measurer_spool_sample.ndjson.zst` · `measurer_output_excerpt.ndjson` · `inject_raw/` | 10-30 샘플 (vLLM-mblt 요청 4개 · 주입기 원본). 11-09 이후 바뀐 키(`request.*` 의 `device.id` 등)는 없음 |

## 3. 실행

```bash
python3 collector_stub_v10.py 15317 20                                  # 수집기 스텁
python3 mobilint_measurer.py <host> <port> [rounds] [node.id] [옵션]     # rounds 음수 = Ctrl+C · SIGTERM 까지
```

| 옵션 | 내용 | 기본 |
|---|---|---|
| `--kinds poll,callback,file` | 수집 범위 | 전부 |
| `--interval 초` | 폴링 주기 | 1.0 |
| `--trace-dir DIR` | callback 조각 디렉터리 (주입기와 같은 경로) | /tmp/xsc-mblt |
| `--trace-file A,B` | file Kind 로 읽을 trace (글롭 허용) | 없음 |
| `--spool 폴더` | 스풀 폴더 (`<run.id>.ndjson.zst`, 분할되면 `<run.id>.ndjson.<NNN>.zst`) | ./spool |
| `--spool-max-mb` · `--spool-keep` · `--spool-compress zstd\|none` | 파일 분할 상한 · 보관 개수(ack 된 것만 삭제) · 압축 | 1024 · 10 · zstd |
| `--reconnect 초` · `--linger 초` | 재연결 간격 · 끝난 뒤 ack 대기 (ack 가 멈춘 뒤부터 셈) | 2 · 30 |
| `--ack-stall 초` · `--send-timeout 초` | ack 정체 시 재연결 · 보내기 한 번 시간 제한 | 30 · 15 |
| `--giveup 초` | ack 정체 시 수집 끊김 선언 (0 = 끔) | 300 |
| `--spool-disk-max-mb MB` | 스풀 파일 합 상한, 넘으면 측정 종료 (0 = 없음). `--spool-max-mb` 는 파일 하나의 분할 크기 | 51200 |

종료 코드 (계약 §6d): 0 정상 · 1 측정기 뼈대 오류 (스풀 · seq · 전송 · 봉투) · 2 인자 잘못 · 3 수집 끊김을 선언했고 끝까지 다 보내지 못함 · 4 스풀 합 상한으로 측정 종료.

시험용 실패 스위치: `XSC_FAKE_FAIL=sdk|value|callback|file|spool` (평소에는 비워 둠).

callback (vLLM-mblt 서빙) — 측정기를 먼저 띄우고 서빙을 띄웁니다. 끝낼 때는 측정기를 먼저 (Ctrl+C **한 번**, 요약 줄이 나올 때까지 기다림), 그다음 서빙.

```bash
python3 mobilint_measurer.py <host> <port> -1 <node.id> --kinds poll,callback --trace-dir /tmp/xsc-mblt
PYTHONPATH=$PWD/mblt_inject XSC_MBLT_TRACE_DIR=/tmp/xsc-mblt \
  vllm serve mobilint/Qwen3-4B --trust-remote-code --port 8000 \
  --model-loader-extra-config '{"dev_no":0}'
```

- 주입기는 측정기가 callback 을 모으는 동안만 trace 를 켭니다. 켜져 있는 동안 1초마다 trace 를 끊어 파일로 쓰며, 그 순간 추론이 약 30 ms 기다립니다 (yolov8s 연속 추론 처리량 약 −3%, vLLM-mblt 토큰 간격 변화 0.5% 미만).

## 4. 알아 두실 것

- **확장 metric** (스키마에 없음 — 스키마 항목 추가 제안): `accel.core.utilization`(로컬 코어 `core.id` 0~7), `accel.cluster.utilization`(클러스터 `cluster.id` 0 · 1 = 그 클러스터에서 가장 바쁜 코어), `accel.process.utilization` · `accel.process.infer.count`(`process.id`). `accel.utilization` 은 SDK 전체 값 = 로컬 코어 8개 평균이라, 코어를 고르게 쓰지 않는 모델에서는 trace 점유율보다 낮게 나옵니다.
- **`correlation.id` 는 측정기가 유도**합니다 (SDK 미제공): 프로세스 안 infer 순번을 `api` 에 붙이고, 실제 NPU 작업은 qbruntime 작업 스레드가 처리하므로 작업 스레드의 copy to npu ~ copy from npu 를 작업 하나로 묶어 그 안의 kernel · copy · sync 에 그 작업을 맡긴 infer 의 번호를 붙입니다 (1:N). 단서가 없거나 후보가 여럿이면 짝을 지어내지 않고 2^40 이상 번호(조인 안 됨)를 주어 `profiler.correlation.unmatched` / `.ambiguous` 로 셉니다 (실측 짝 99.5~100%, 틀린 짝 0).
- **`device.id` 를 정할 수 없는 사건은 버리고 셉니다** (`profiler.device.unresolved`): 한 프로세스가 여러 카드를 쓰는 경우, 종료된 프로세스의 trace 를 file 로 읽는 경우.
- **`copy` 크기(`copy.size`)는 낼 수 없습니다**: qbruntime trace 이벤트에는 name · cat · ph · pid · tid · ts 만 있고 크기 칸이 없습니다 (trace 4개, 최대 42만 이벤트 확인).
- **칩 전력 `accel.power.npu`**: mbltml 의 '선택된 전원 줄' 값이라, 다른 도구가 선택을 바꾸면(실측: 통합 테스트 중 1 · 2 · 3 으로 바뀜) 그동안은 내지 않고 `profiler.power_npu.skipped` 로 셉니다.
- 스풀이 디스크 부족으로 쓰이지 않으면 그 회차를 버리고 `profiler.record.dropped` 로 셉니다 (seq 를 주지 않아 번호에 빈칸 없음).

## 5. 11-09 · 11-12 회신

### 5.1 계약 §6d 실패 상황별 처리

| 상황 | 측정기 동작 |
|---|---|
| S1 SDK 열기 실패 | SDK 가 필요한 poll 만 끄고 계속 — 봉투 · 시계 응답 · 회차마다 `profiler.clock.offset`. 사유 `SDK 사용 불가 (…)`. `devices[]` 는 sysfs 로 채움 |
| S5 고른 Kind 를 못 씀 | callback: trace 폴더를 만들 수 있고 쓸 수 있는지 시작 전에 확인, 안 되면 callback 만 끄고 사유 `이 환경에서 못 씀 (경로 · 주인 · 이유)`. file: 결과 파일이 생길 폴더만 확인 |
| R1 값 하나 실패 | 그 값만 빼고 계속. 로그는 값마다 '실패 시작' · '회복' 한 줄씩, 누계는 장치별 `profiler.poll.errors` (ext, `xsc.of`) |
| R2 회차 전체 실패 | 그 회차만 건너뛰고 다음 회차에 다시 |
| E3 뼈대 오류 | 스풀을 닫고 요약을 남긴 뒤 종료 코드 1. `try` 는 값 읽기만 감싸고 스풀 쓰기는 밖에 둠 |
| S6 인자 잘못 | 종료 코드 2 |

스위치 없이 실제 상황으로도 확인했습니다: 쓰기 권한 없는 trace 폴더 → callback 만 꺼지고 종료 코드 0 · mbltml 을 못 찾게 한 실행(`python3 -s`) → `SDK 사용 불가 (mbltml import 실패 …)` · 끝까지 · 검수 위반 0.

### 5.2 `request.*` 줄마다 `device.id`

요청 기록은 vLLM API 서버가 남기지만 카드는 그 자식 EngineCore 가 엽니다. 그래서 줄마다 이 순서로 정합니다.

1. API 서버의 자식 프로세스가 실제로 연 카드가 하나면 그것
2. 못 찾으면 서빙 인자 `--model-loader-extra-config` 의 `dev_no` (계약 §4: 100 + dev_no). 주입기가 인자에서 읽어 단서(`xsc.dev_no`)로 넘기고, 측정기는 쓰고 나서 떼어 냄
3. 카드가 여럿이거나 둘 다 없으면 넣지 않고 `profiler.device.unresolved` 로 셈

봉투 `adapters.diagnostics.mobilint.requests.device.id` 에 규칙, 측정기 종료 요약에 `request.* device.id — 실제 카드 N줄 · dev_no N줄 · 못 정함 N줄`.

| 확인 | 결과 |
|---|---|
| vLLM 서빙 (Llama-3.2-1B, 카드 1, 수집기 kill -9 · SIGSTOP 포함) | request.* 429줄 모두 `device.id` 101 (1번 방식), 23,690건 빠짐 0 · 검수 위반 0 |
| 통합 테스트 (11-12, Qwen3-4B, 카드 0) | request.* 374줄 모두 `device.id` 100 |

### 5.3 MLA400 보드 전력

MLA400 은 칩 4개(PCIe 스위치 하나 아래)가 한 카드이고, 보드 전력 · 전압 · 전류는 그중 칩 하나(mario: aries2)에만 보드 전체 값이 찍히고 나머지 칩은 0 입니다 (aries3 에만 부하 → aries2 의 보드 전력 23.6 → 33.5 W, aries3 은 0 그대로).

- 같은 PCIe 스위치 아래 칩끼리 한 보드로 묶고, 보드 전압이 0 보다 큰 칩을 값이 찍히는 칩으로 정합니다 (칩 번호를 코드에 두지 않음)
- 값이 찍히는 칩: `accel.power.draw` · `accel.voltage` · `accel.current` 에 `"xsc.board_sum": true, "xsc.board_chips": [102, 103, 104, 105]`
- 나머지 칩: 이 세 값을 내지 않음 (0 대신 없음). 사유는 봉투 `adapters.diagnostics.mobilint.board_power`, `devices[]` 의 `xsc.board_chips` · `xsc.board_power_on`
- 칩별 전력은 `accel.power.npu` (102~105 모두 냄)
- 요청은 `accel.power.draw` 였고, `accel.voltage` · `accel.current`(ext)도 같은 보드 값이라 함께 적용

### 5.4 시험 9개 (11-12 수정본, 기본 zstd 스풀)

| 시험 | 결과 |
|---|---|
| `t_normal` | ✓ 형식 위반 없음 · ✓ 1번부터 빠짐 없음 |
| `t_restart` | ✓ 형식 위반 없음 · ✓ 1번부터 빠짐 없음 |
| `t_late_slow` | ✓ 형식 위반 없음 · ✓ 1번부터 빠짐 없음 (두 경우) |
| `t_stall` | ✓ ack 정체를 알아채고 다시 붙음 |
| `t_giveup` | ✓ 수집 끊김 선언 → 수집기가 돌아오자 다시 붙어 빠짐 없이 채움 (종료 코드 0) |
| `t_spool_cap` | ✓ 스풀 상한에서 측정을 끝냄 (종료 코드 4) |
| `t_sdk_fail` | ✓ SDK 실패에도 끝까지 돌고 사유를 알림 (종료 코드 0) |
| `t_value_fail` | ✓ 값 하나 실패 — 그 값만 빼고 계속, 누계 알림. power.draw 장치별 `{100: 30, 101: 30, 102: 30, 106: 30}` (103~105 는 §5.3 으로 미발행) |
| `t_kind_unusable` | ✓ 못 쓰는 Kind(callback)만 끄고 계속 |
