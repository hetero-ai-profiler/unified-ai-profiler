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

| 구분 | 테스트 스크립트 | 장애 시나리오 및 검증 조건 | 실측 검증 결과 (레코드·무결성) | 판정 |
| :---: | :--- | :--- | :--- | :---: |
| **기본 1** | `tests/t_normal.sh` | 정상 연결 유지 상태 연속 수집 (`poll` + `file`) | 15,437건 (Furiosa) / 4,237건 (Mobilint) 수신, 누락 0건, 스키마 위반 0건 | **PASS** |
| **기본 2** | `tests/t_restart.sh` | 수집기 프로세스 강제 종료(`kill -9`) 후 2초 뒤 재기동 | 단절 구간(302~16,347번) 로컬 스풀 보존 후 재연결 시 16,347건 전량 무결성 복구 | **PASS** |
| **기본 3** | `tests/t_late_slow.sh` | 수집기 지연 기동(2초 후 실행) 및 느린 수신(레코드당 20ms 지연) | 지연 기동 15,827건 / 느린 수신 15,567건 전량 `ack` 확인, 측정 주기 지연 없음 | **PASS** |
| **기본 4** | `tests/t_stall.sh` | 수집기 프로세스 6초 정지(`SIGSTOP`, Half-open 연결 모사) | `ack` 정체(2초) 감지 후 자동 재연결, 총 17,647건(690~17,647 이어받기) 누락 0건 | **PASS** |
| **기본 5** | `tests/t_giveup.sh` | 수집기 장시간 중단(`--giveup 4초` 초과) 후 10초 뒤 재기동 | 수집 끊김 선언 후 로컬 스풀(262번~) 지속 기록, 재기동 시 22,847건 전량 복구 (`exit 0`) | **PASS** |
| **기본 6** | `tests/t_spool_cap.sh` | 수집기 부재 상태에서 로컬 스풀 상한(`--spool-max-mb 0.05`) 초과 | 52,522 Bytes(260건) 도달 시 디스크 보호를 위해 안전 종료 (`exit 4`), 번호 빠짐 0건 | **PASS** |
| **실패 7** | `tests/t_sdk_fail.sh` | 벤더 SDK 열기 실패 (`XSC_FAKE_FAIL=sdk`) | `poll` 비활성화 사유 기록 후 측정기 크래시 없이 15,087건 완주 (`exit 0`) | **PASS** |
| **실패 8** | `tests/t_value_fail.sh` | 특정 메트릭(`accel.memory.usage`) 매 회차 읽기 실패 (`XSC_FAKE_FAIL=value`) | 실패 메트릭 0건 제외, 나머지 메트릭 30회 정상 수집, `poll.errors=30` 누계 및 1회 경고 로그 출력 | **PASS** |
| **실패 9** | `tests/t_kind_unusable.sh` | 특정 수집 경로(`file` 또는 `callback`) 사용 불가 (`XSC_FAKE_FAIL`) | 불가 Kind만 비활성화(`disabled` 사유 명시)하고 `poll` 경로만으로 정상 완주 (`exit 0`) | **PASS** |

---

## 3. 3사 이종 가속기 통합 실증 검증 결과
* **실증 구성:** 단일 Grafana 대시보드(`xsc-overview`) 및 통합 수집기(`http://127.0.0.1:15318`) 환경에서 **NVIDIA GPU**, **Mobilint NPU**, **Furiosa NPU**, **HyperAccel LPU**의 실시간 전력(`accel.power.draw`) 및 텔레메트리 동시 수집 검증 완료.
* **장비별 텔레메트리 수집 현황:**
  * **NVIDIA GPU (`zebra/device0, 1`):** 47 / 49개 지표 수집 (실시간 전력 246W 피크 관측)
  * **Mobilint NPU (`mario-snu/device100~106`):** 34 / 49개 지표 수집
  * **Furiosa NPU (`zebra-furiosa/device100`):** 29 / 49개 지표 수집 (실시간 전력 86W 관측)
  * **HyperAccel LPU (`hyperaccel-live/device100~101`):** 5 / 49개 지표 수집 (실시간 전력 21W~35W 관측)