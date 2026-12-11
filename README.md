# Unified AI Profiler

**Unified AI Profiler**는 이종 AI 반도체(NPU, LPU, GPU) 환경에서 실행되는 LLM 및 멀티모달 워크로드의 성능·전력·메모리 지표를 단일 규격으로 수집하고 비교하기 위한 오픈소스 프로파일링 프레임워크입니다.

## Key Features
* **Equivalence-Aware Unified Schema:** 가속기 벤더와 런타임에 관계없이 동일한 JSON 스키마(`schema_version: 1.0.0`)로 실행 이력을 정규화합니다.
* **Cross-Accelerator Telemetry:** 지연시간(Duration, TTFT, TPOT), 소비전력(W), 메모리 점유량(MB)을 단일 시계열 축(`timestamp_ns`)으로 정렬합니다.
* **Lightweight Analysis CLI:** 별도 서버 구축 없이 JSON 트레이스 로그에서 디바이스별 요약 통계를 즉시 산출합니다.

## Repository Structure
```text
unified-ai-profiler/
├── configs/             # 기본 프로파일링 설정 템플릿 (YAML)
├── docs/                # 스키마 명세, 설치 및 CLI 사용 가이드
├── examples/            # 이종 가속기 표준 샘플 트레이스 데이터
├── scripts/             # 트레이스 요약 통계 및 리포트 생성 유틸리티
└── tests/               # 스키마·파서·예외 처리 단위 테스트 (pytest)
