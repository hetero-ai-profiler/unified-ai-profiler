# 이기종 LLM 추론 워크로드 병목 분석 방법론 초안 (v0.1)

## 1. 분석 목적 및 적용 범위
본 방법론은 `Unified Profiling Schema v0.1`에서 정의한 `request.*`, `kernel.*`, `copy.*`, `accel.*` 텔레메트리를 활용하여, 이종 AI 반도체(Furiosa RNGD, Mobilint NPU, HyperAccel LPU, NVIDIA GPU) 환경에서 수행되는 LLM 추론 워크로드의 **단계별 지연(Prefill vs. Decode)** 및 **연산·대기 구간(Compute vs. Queue/Host Stall)**을 정량적으로 분리·진단하는 절차를 정의한다.

---

## 2. 스키마 v0.1 기반 LLM 추론 구간 분해 모델

### 2.1 요청 단위 지연시간 분해 ($T_{\text{E2E}}$)
서빙 프레임워크에서 수집된 `request.*` 레코드(`phase=0`: Prefill, `phase=1`: Decode)의 나노초($\text{ns}$) 타임스탬프를 이용하여 전체 응답 시간을 다음과 같이 분해한다.

* **큐 대기 시간 ($T_{\text{queue}}$):** 요청 인입 후 디바이스 실행 큐에 디스패치되기까지의 대기 시간 (`request.queue.duration`)

$$T_{\text{queue}} = \text{request.queue.duration}$$

* **첫 토큰 생성 지연시간 ($T_{\text{TTFT}}$):** 요청 도착(`request.arrival`)부터 첫 번째 토큰 생성(`request.first_token`)까지의 시간

$$T_{\text{TTFT}} = \text{request.first-token} - \text{request.arrival} = T_{\text{queue}} + T_{\text{prefill}} + T_{\text{host}}$$

* **토큰당 평균 생성 시간 ($T_{\text{TPOT}}$):** 디코딩 구간에서 후속 토큰 1개를 생성하는 데 소요되는 평균 시간

$$T_{\text{TPOT}} = \frac{\text{request.last-token} - \text{request.first-token}}{\text{request.token.count}_{\text{decode}} - 1}$$

### 2.2 연산·전송·대기 구간 분리
동일 요청(`process.id`, `request.id`)의 시간 창 $[\text{request.arrival}, \text{request.last-token}]$ 내에 발생한 하위 하드웨어 이벤트를 매핑하여 순수 디바이스 점유 구간을 분리한다.

* **순수 연산 구간 ($T_{\text{compute}}$):** 병합된 커널 실행 구간 합계

$$T_{\text{compute}} = \sum (\text{kernel.end} - \text{kernel.start})$$

* **메모리 전송 구간 ($T_{\text{copy}}$):** H2D/D2H/P2P 데이터 이동 시간 합계

$$T_{\text{copy}} = \sum (\text{copy.end} - \text{copy.start})$$

* **비연산 대기·스케줄링 구간 ($T_{\text{stall}}$):** 전체 응답 시간에서 실제 연산 및 메모리 전송 시간을 제외한 호스트·런타임 대기 시간

$$T_{\text{stall}} = T_{\text{E2E}} - (T_{\text{compute}} \cup T_{\text{copy}})$$

---

## 3. 정량적 병목 판별 지표 및 분류 기준

| 병목 유형 | 판별 수식 및 임계 조건 | 주요 원인 및 하드웨어/런타임 현상 |
| :--- | :--- | :--- |
| **1. Queue / Scheduling-Bound** | $T_{\text{queue}} / T_{\text{TTFT}} > 0.25$ | 다중 요청 유입 시 서빙 엔진 스케줄러 대기 또는 동적 배칭 지연 (예: 8-request 연속 부하 시 `queue.duration` 급증 구간) |
| **2. Prefill Compute-Bound** | $T_{\text{compute, prefill}} / (T_{\text{TTFT}} - T_{\text{queue}}) \ge 0.75$ 및 $\Delta P \approx P_{\text{max}}$ | 긴 프롬프트 입력 시 NPU/GPU 행렬 연산 유닛(MAC/Tensor Core) 포화 및 피크 소비전력 도달 |
| **3. Decode Memory-Bound** | $T_{\text{TPOT}}$ 지배적 및 `accel.memory.bandwidth.utilization` 포화 | 자기회귀 디코딩 단계에서 가중치 및 KV-Cache 대역폭 한계로 연산 유닛 유휴 발생 |
| **4. Host / Launch-Bound** | $T_{\text{stall, decode}} / (T_{\text{last}} - T_{\text{first}}) > 0.40$ | 개별 토큰 연산(`Composed` 커널)은 수백 $\mu\text{s}$로 짧으나 호스트 토크나이저·런타임 동기화(`api.*`, `sync.*`)가 지배적 |

---

## 4. Furiosa RNGD 실측 기반 검증 기준선 (Reference Baseline)
1차년도 실증 실험에서 도출된 `Trace parsing` 후처리 결과와 서빙 엔진 골든 데이터(`Metrics endpoint`) 간 오차 검증 기준은 다음과 같다.

* **다중 요청 부하(8 requests, 3분 유지) 검증 결과:**
  * Average TTFT: `79.32 ms` (Golden `79.50 ms` 대비 오차 `0.23%`)
  * Average TPOT: `9.97 ms` (Golden `9.97 ms` 대비 오차 `0.00%`)
* **단일 요청 샘플(`Llama-3.1-8B-Instruct`, 출력 627~807 토큰) 실측 구간 분포:**
  * `request.queue.duration`: `3.98 ms` (`3,975,112 ns`)
  * `TTFT`: `24.40 ms ~ 48.61 ms` (중앙값 `35.36 ms`)
  * `TPOT`: `19.18 ms ~ 19.73 ms` (중앙값 `19.50 ms`)