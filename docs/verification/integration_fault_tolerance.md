# 9종 내결함성 및 3사 통합 실증 검증 결과서

## 1. 검증 개요
* **검증 일자:** 2026년 11월 ~ 12월
* **검증 환경:**
  * Furiosa RNGD 서버 (`zebra-furiosa`, `npu0`, Firmware `2026.1.0`, `furiosa-smi 2026.1.0-3`)
  * Mobilint NPU 환경 (`mario-snu`, `mblt_inject` + `mobilint_measurer.py`)
  * HyperAccel LPU (`hyperaccel-live`) 및 NVIDIA GPU (`zebra/device0, 1`)
  * 표준 수집기 스텁(`collector_stub_v10.py`) 및 스키마 검증기(`validate.py`)

---

## 2. 9종 내결함성(Fault Tolerance) 테스트 결과
통신 단절, 수집기 비정상 종료, SDK 초기화 실패, 일부 센서 읽기 오류 등 9가지 장애 시나리오에 대해 Furiosa 및 Mobilint 측정기 모두 **전 항목 통과(9/9 Pass)** 및 **시퀀스(`seq`) 무결성(누락 0건, 중복 0건)**을 검증하였다.

| 구분 | 테스트 스크립트 | 장애 시나리오 및 검증 조건 | Furiosa 실측 결과 (`zebra`) | Mobilint 실측 결과 (`mario`) | 판정 |
| :---: | :--- | :--- | :--- | :--- | :---: |
| **기본 1** | `tests/t_normal.sh` | 정상 연결 유지 상태 연속 수집 | 15,437건 수신, 누락·위반 0건 | 4,237건 수신, 누락·위반 0건 | **PASS** |
| **기본 2** | `tests/t_restart.sh` | 수집기 강제 종료(`kill -9`) 후 2초 뒤 재기동 | 16,347건(302~16,347 이어받기) 무결성 복구 | 13,834건 전량 무결성 복구 (누락 0건) | **PASS** |
| **기본 3** | `tests/t_late_slow.sh` | 수집기 지연 기동(2초) 및 느린 수신(20ms 지연) | 지연 15,827건 / 느림 15,567건 전량 `ack` 확인 | 지연 8,436건 / 느림 5,647건 전량 `ack` 확인 | **PASS** |
| **기본 4** | `tests/t_stall.sh` | 수집기 6초 정지(`SIGSTOP`, Half-open 모사) | `ack` 정체(2초) 감지 후 17,647건 전량 복구 | `ack` 정체 감지·재연결 후 28,179건 전량 복구 | **PASS** |
| **기본 5** | `tests/t_giveup.sh` | 수집기 장시간 중단(`--giveup 4초` 초과) 후 복구 | 262번~ 스풀 기록 후 재기동 시 22,847건 복구 | 3,809번~ 스풀 기록 후 재기동 시 누락 0건 복구 | **PASS** |
| **기본 6** | `tests/t_spool_cap.sh` | 수집기 부재 중 스풀 상한(`--spool-max-mb 0.05`) 초과 | 260건(52,522 Bytes) 도달 시 안전 종료 (`exit 4`) | 282건 도달 시 상한 감지 및 안전 종료 (`exit 4`) | **PASS** |
| **실패 7** | `tests/t_sdk_fail.sh` | 벤더 SDK 열기 실패 (`XSC_FAKE_FAIL=sdk`) | `poll` 비활성화 사유 기록 후 15,087건 완주 (`exit 0`) | SDK 실패 사유 기록 후 정상 완주 (`exit 0`) | **PASS** |
| **실패 8** | `tests/t_value_fail.sh` | 특정 메트릭(`accel.memory.usage`) 매 회차 읽기 실패 | 실패 지표 제외, 나머지 30회 수집 (`poll.errors=30`) | 실패 지표 제외, 나머지 30회 수집 (`poll.errors=30`) | **PASS** |
| **실패 9** | `tests/t_kind_unusable.sh` | 특정 수집 경로(`file` 또는 `callback`) 사용 불가 | `file` 비활성화 후 `poll` 단독 390건 완주 (`exit 0`) | `callback` 비활성화 후 `poll` 단독 정상 완주 (`exit 0`) | **PASS** |

---

## 3. 3사 이종 가속기 통합 실증 검증 결과
* **실증 구성:** 단일 Grafana 대시보드(`xsc-overview`) 및 통합 수집기(`http://127.0.0.1:15318`) 환경에서 **NVIDIA GPU**, **Mobilint NPU**, **Furiosa NPU**, **HyperAccel LPU**의 실시간 전력(`accel.power.draw`) 및 텔레메트리 동시 수집 검증 완료.
* **장비별 텔레메트리 수집 현황:**
  * **NVIDIA GPU (`zebra/device0, 1`):** 47 / 49개 지표 수집 (실시간 전력 246W 피크 관측)
  * **Mobilint NPU (`mario-snu/device100~106`):** 34 / 49개 지표 수집
  * **Furiosa NPU (`zebra-furiosa/device100`):** 29 / 49개 지표 수집 (실시간 전력 86W 관측)
  * **HyperAccel LPU (`hyperaccel-live/device100~101`):** 5 / 49개 지표 수집 (실시간 전력 21W~35W 관측)