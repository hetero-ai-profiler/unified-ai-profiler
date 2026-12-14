# 이기종 통합 프로파일러 플랫폼 전체 계층형 아키텍처 설계서 (v0.1)

## 1. 시스템 개요 및 계층 구조 (5-Layer Pipeline)
본 플랫폼은 GPU(NVIDIA) 및 이종 NPU/LPU(Furiosa RNGD, Mobilint, HyperAccel) 환경에서 서빙 프로세스(vLLM, SGLang, Furiosa-LLM)의 성능 및 하드웨어 상태를 단일 규격으로 수집·분석하기 위해 **수집(Collection) – 변환(Normalization) – 동기화(Synchronization) – 전송(Transport) – 분석(Analysis)**의 5계층 파이프라인 구조를 채택한다.

```mermaid
graph TD
    subgraph L1["1. 수집 계층 (Collection Layer)"]
        F_SMI["Furiosa SMI (read_poll)"]
        F_TRACE["Perfetto JSON Trace (read_file)"]
        M_ML["mbltml (read_poll)"]
        M_INJ["qbruntime + mblt_inject (callback)"]
        G_CUPTI["CUPTI Sensing / Shared Memory Ring"]
    end

    subgraph L2["2. 변환 계층 (Vendor Adapter & Normalization)"]
        F_ADP["Furiosa Adapter (make_request_recs)"]
        M_ADP["Mobilint Adapter"]
        G_ADP["CUPTI Reader Adapter"]
        SCHEMA["공통 Record 규격 (Unified Schema v0.1)"]
    end

    subgraph L3["3. 동기화 계층 (Clock & Offset Sync)"]
        SYNC["ts_offset 보정 (Span vs Monotonic Clock)"]
    end

    subgraph L4["4. 전송 및 내결함성 계층 (Transport & Spool)"]
        QUEUE["NDJSON 포맷터 및 메모리 큐"]
        TCP["TCP 스트리밍 전송"]
        SPOOL["로컬 스풀 (Disk Spool & Seq Ack)"]
    end

    subgraph L5["5. 분석 계층 (Analysis & Visualization)"]
        COLL["참조 수집기 / 분석기"]
        DASH["Grafana 통합 대시보드 (49개 텔레메트리)"]
    end

    F_SMI --> F_ADP
    F_TRACE --> F_ADP
    M_ML --> M_ADP
    M_INJ --> M_ADP
    G_CUPTI --> G_ADP

    F_ADP --> SCHEMA
    M_ADP --> SCHEMA
    G_ADP --> SCHEMA

    SCHEMA --> SYNC
    SYNC --> QUEUE

    QUEUE -->|정상 연결| TCP
    TCP --> COLL
    QUEUE -->|단절·지연 시| SPOOL
    SPOOL -.->|재연결 후 누락분 복구| COLL
    COLL --> DASH
```

---

## 2. 계층별 상세 설계 및 모듈 구성

### 2.1 수집 계층 (Collection Layer)
각 가속기 벤더가 제공하는 런타임 및 시스템 인터페이스를 비침습적(Non-intrusive)으로 연동한다.
* **Furiosa NPU (`npu0`, RNGD):**
  * `read_poll`: `furiosa-smi` Python API를 주기적(Interval)으로 호출하여 `accel.clock.core`, `accel.memory.limit`, `accel.memory.usage`, `accel.power.draw`, `accel.temperature` 5종 실시간 폴링.
  * `read_file`: 추론 완료 후 생성되는 Perfetto JSON Trace 파일을 파싱하여 `api.*`, `copy.*`, `kernel.*`, `request.*` 24종 이벤트 추출 (총 29종 메트릭 지원).
* **Mobilint NPU:**
  * `mbltml` 기반 보드 인벤토리 및 폴링 수집(`read_poll`)과 `sitecustomize.py` 기반 무수정 주입기(`mblt_inject`)를 통한 `qbruntime` 콜백/트레이스 수집(총 34종 메트릭 지원).
* **NVIDIA GPU:**
  * CUPTI 센싱기 및 공유 메모리 링을 통한 커널·메모리·API 이벤트 수집(총 47종 메트릭 지원).

### 2.2 변환 계층 (Normalization Layer)
* 벤더별로 상이한 단위와 필드명을 **공통 Record 규격(Unified Profile Schema v0.1)**으로 정규화한다.
* **결측치 처리 원칙:** 특정 메트릭 읽기 실패 시 `0`으로 대체하지 않고 해당 레코드 생성을 생략하며, `profiler.poll.errors` 누적 카운터만 증가시킨다.
* **후처리(`make_request_recs`):** 서빙 엔진의 `sample_arrived`와 `sample_completed` 이벤트를 매칭하여 `request.phase`(prefill/decode), `request.arrival`, `request.first_token`, `request.last_token`, `request.queue.duration`, `request.token.count`를 산출한다.

### 2.3 동기화 계층 (Synchronization Layer)
* 디바이스 트레이스 타임스탬프($ts_{\text{trace}}$)와 호스트 단조 시계($ts_{\text{monotonic}}$) 간의 기준점 오차를 보정하기 위해 `NPU` 카테고리 이벤트의 `span_start`와 `ts` 차이 평균값(`ts_offset`)을 계산하여 전 레코드의 시각을 나노초($\text{ns}$) 단위로 정렬한다.
* 수집기와의 왕복 지연시간(RTT) 표본 중 상위 이상치를 제외한 중앙값(`offset_b`)을 산출하여 다중 노드 간 시계를 동기화한다.

### 2.4 전송 및 내결함성 계층 (Transport & Spool Layer)
* **NDJSON 직렬화:** 모든 레코드에 단조 증가하는 시퀀스 번호(`seq`)를 부여한다.
* **로컬 스풀링(Disk Spool):** 수집기 프로세스 강제 종료(`kill -9`), 네트워크 정체(`SIGSTOP`), 지연 응답 시에도 측정을 중단하지 않고 로컬 스풀 파일에 기록하며, 재연결 시 수집기가 마지막으로 확인(`ack`)한 `seq` 다음 번호부터 중복·누락 없이 재전송한다.
* **자원 보호 상한:** `--spool-max-mb` 임계치 초과 시 안전 종료 코드(`exit 4`)를 반환하여 디스크 고갈을 방지한다.

### 2.5 분석 계층 (Analysis & Visualization Layer)
전송 계층으로부터 수신된 NDJSON 레코드 및 스풀 복구 데이터를 검증·적재하고, 이종 가속기 간 성능·전력 지표와 병목 구간을 시각화한다.
* **참조 수집기 및 스키마 검증기 (`collector_stub` / `validate`):**
  * TCP 스트림 및 로컬 스풀 재전송 레코드를 수신하여 시퀀스 번호(`seq`) 연속성(누락·중복 여부), 봉투(Envelope) 메타데이터 정합성, 49개 표준 텔레메트리 규격 준수 여부를 자동 검수한다.
  * 측정기와의 왕복 지연시간(RTT) 중앙값 기반 시계 오프셋(`offset_b`)을 적용하여 이종 노드 간 타임라인을 정렬한다.
* **분석 엔진 (Analyzer HTTP, 포트 `15320`):**
  * 적재된 시계열 DB에서 실행 세션(`run_id`) 및 프로세스(`pid`) 단위로 Prefill·Decode 구간을 매핑하여 TTFT, TPOT, 대기 지연시간(`request.queue.duration`)을 산출하고 임계치 초과 요청(예: 느린 요청 경고)을 탐지한다.
* **통합 대시보드 (`Grafana xsc-overview`):**
  * NVIDIA GPU, Furiosa RNGD, Mobilint NPU, HyperAccel LPU 등 다중 디바이스의 실시간 소비전력(`accel.power.draw`), 온도, 메모리 점유율 및 **49개 텔레메트리 대비 장비별 수집 커버리지**를 단일 화면에서 비교·모니터링한다.