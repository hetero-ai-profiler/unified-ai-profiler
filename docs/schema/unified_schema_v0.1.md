# Unified Profiling Schema v0.1 — 필수 49개 Telemetry 정의서

본 문서는 이종 AI 가속기(NVIDIA GPU, Furiosa RNGD, Mobilint, HyperAccel LPU)의 성능 및 상태 지표를 공통 포맷으로 수집하기 위한 **49개 필수 Telemetry 항목**과 벤더별 수집 경로 매핑을 정의한다.

## 1. 카테고리별 필수 Telemetry 명세 (총 49개)

| 카테고리 | Metric 명 | 단위 | 수집 방식 | Furiosa | Mobilint | NVIDIA GPU |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: |
| **accel** (7) | `accel.clock.core` | `MHz` | Poll | O (`furiosa_smi`) | O (`mbltml`) | O |
| | `accel.io` | `By` | Poll | X | X | O |
| | `accel.memory.bandwidth.utilization` | `1` (비율) | Poll | X | O | O |
| | `accel.memory.limit` | `By` | Poll | O (`furiosa_smi`) | O (`mbltml`) | O |
| | `accel.memory.usage` | `By` | Poll | O (`furiosa_smi`) | O (`mbltml`) | O |
| | `accel.power.draw` | `W` | Poll | O (`furiosa_smi`) | O (`mbltml`) | O |
| | `accel.temperature` | `Cel` | Poll | O (`furiosa_smi`) | O (`mbltml`) | O |
| **alloc** (6) | `alloc.start` | `ns` | Trace/CB | X | X | O |
| | `alloc.end` | `ns` | Trace/CB | X | X | O |
| | `alloc.operation` | `enum` | Trace/CB | X | X | O |
| | `alloc.size` | `By` | Trace/CB | X | X | O |
| | `alloc.device.id` | `id` | Trace/CB | X | X | O |
| | `alloc.correlation.id` | `id` | Trace/CB | X | X | O |
| **api** (4) | `api.start` | `ns` | Trace/CB | O (`Trace json`) | O | O |
| | `api.end` | `ns` | Trace/CB | O (`Trace json`) | O | O |
| | `api.thread.id` | `id` | Trace/CB | O (`Trace json`) | O | O |
| | `api.correlation.id` | `id` | Trace/CB | X | O | O |
| **copy** (10) | `copy.queue.id` | `id` | Trace/CB | O (`Trace json`) | O | O |
| | `copy.device.source.id` | `id` | Trace/CB | O (`Trace json`) | O | O |
| | `copy.device.destination.id` | `id` | Trace/CB | O (`Trace json`) | O | O |
| | `copy.correlation.id` | `id` | Trace/CB | O (`Trace json`) | O | O |
| | `copy.size` | `By` | Trace/CB | O (`Trace json`) | O | O |
| | `copy.direction` | `enum` | Trace/CB | O (`Trace json`) | O | O |
| | `copy.start` | `ns` | Trace/CB | O (`Trace json`) | O | O |
| | `copy.end` | `ns` | Trace/CB | O (`Trace json`) | O | O |
| | `copy.process.id` | `id` | Trace/CB | O (`Trace json`) | O | O |
| | `copy.device.id` | `id` | Trace/CB | O (`Trace json`) | O | O |
| **kernel** (7) | `kernel.queue.id` | `id` | Trace/CB | O (`Trace json`) | O | O |
| | `kernel.correlation.id` | `id` | Trace/CB | O (`Trace json`) | O | O |
| | `kernel.name.full` | `string` | Trace/CB | O (`Trace json`) | O | O |
| | `kernel.start` | `ns` | Trace/CB | O (`Trace json`) | O | O |
| | `kernel.end` | `ns` | Trace/CB | O (`Trace json`) | O | O |
| | `kernel.device.id` | `id` | Trace/CB | O (`Trace json`) | O | O |
| | `kernel.process.id` | `id` | Trace/CB | O (`Trace json`) | O | O |
| **profiler** (3) | `profiler.clock.offset` | `ns` | System | O | O | O |
| | `profiler.record.dropped` | `record` | System | O | O | O |
| | `profiler.poll.errors` | `count` | System | O | O | O |
| **request** (7) | `request.id` | `id` | Post-proc | O (`make_request_recs`) | O (`mblt_inject`) | O |
| | `request.phase` | `enum` | Post-proc | O (`prefill`/`decode`) | O | O |
| | `request.arrival` | `ns` | Post-proc | O | O | O |
| | `request.first_token` | `ns` | Post-proc | O | O | O |
| | `request.last_token` | `ns` | Post-proc | O | O | O |
| | `request.queue.duration` | `ns` | Post-proc | O | O | O |
| | `request.token.count` | `token` | Post-proc | O | O | O |
| **sync** (5) | `sync.start` | `ns` | Trace/CB | X | O | O |
| | `sync.end` | `ns` | Trace/CB | X | O | O |
| | `sync.process.id` | `id` | Trace/CB | X | O | O |
| | `sync.queue.id` | `id` | Trace/CB | X | O | O |
| | `sync.correlation.id` | `id` | Trace/CB | X | O | O |

## 2. 벤더별 구현 커버리지 요약
* **NVIDIA GPU:** 47 / 49 항목 수집 확인
* **Mobilint NPU:** 34 / 49 항목 수집 확인
* **Furiosa RNGD NPU:** 29 / 49 항목 수집 확인 (폴링 5종 + 파일 파싱 24종 + 프로파일러 상태 지표)