# Contributing to Unified AI Profiler

`hetero-ai-profiler/unified-ai-profiler` 프로젝트의 코드 품질과 커밋 이력 관리를 위해 아래 협업 규칙을 준수합니다.

## 1. 브랜치 및 병합 정책 (Merge Policy)
* 모든 기능 개발 및 문서 수정은 `main`에서 분기한 `feat/<기능명>`, `docs/<문서명>`, `test/<테스트명>` 브랜치에서 진행합니다.
* Pull Request 병합 시 개별 작업 이력이 보존되도록 **Create a merge commit (`--no-ff`)** 방식을 사용합니다. (`Squash and merge` 지양)

## 2. 커밋 메시지 규격 (Conventional Commits)
* `feat:` 새로운 프로파일러 수집기, 파서, 스키마 기능 추가
* `docs:` 아키텍처, 스키마 명세, 설치 및 사용 가이드 문서화
* `test:` 단위 테스트 및 회귀 검증 케이스 추가
* `ci:` GitHub Actions 워크플로우 및 정적 분석 자동화 구성
* `refactor:` 기능 변경 없는 코드 구조 개선 및 포매팅