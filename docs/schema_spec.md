# Unified AI Profiling Schema Specification (v1.0)

`unified-ai-profiler`는 이종 AI 반도체(NPU, LPU, GPU) 간 연산 성능 및 전력 효율을 일관된 기준으로 비교하기 위한 **Equivalence-Aware Unified Profiling Schema**를 정의합니다.

## 1. 최상위 필드 구조 (Top-Level Fields)

| 필드명 | 타입 | 필수 여부 | 설명 |
| :--- | :--- | :---: | :--- |
| `schema_version` | `string` | 필수 | 스키마 규격 버전 (예: `"1.0.0"`) |
| `trace_id` | `string` | 필수 | 프로파일링 세션 및 이벤트 고유 식별자 |
| `device` | `object` | 필수 | 실행 가속기 벤더, 모델명, 아키텍처 유형(`NPU`, `LPU`, `GPU`, `CPU`) |
| `workload` | `object` | 필수 | 모델명, 정밀도(`INT8`, `FP16` 등), 배치 크기, 입출력 토큰 길이 |
| `metrics` | `object` | 필수 | 타임스탬프(ns), 실행 지연시간(us), TTFT, TPOT, 소비전력(W), 메모리 점유량(MB) |

## 2. 이종 가속기 간 등가성(Equivalence) 기준
* **시간 축 정렬:** 호스트 기준 단조 증가 시계열(`timestamp_ns`)을 기준으로 다중 디바이스 이벤트를 동기화합니다.
* **워크로드 정규화:** 동일 모델·시퀀스 길이·정밀도 조건에서 연산 단위별 지연시간과 전력 소모량을 매핑합니다.