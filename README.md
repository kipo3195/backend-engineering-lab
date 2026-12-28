# backend-engineering-lab

시스템 안정성, 동시성, 데이터 정합성 및 성능을 중심으로, Java와 Spring을 주로 활용하여 구현하고 검증한 실무 중심의 백엔드 엔지니어링 사례 모음입니다.

## Purpose

단순한 기술 사용법이나 기능 구현을 넘어 다음과 같은 엔지니어링 과정을 기록합니다.

- 시스템 환경과 특성에 따른 기술적 문제 정의
- 문제 해결을 위한 설계 및 대안 비교
- 설계 의도와 기술적 보장 사항 검증
- 정량적 측정을 통한 설계 선택의 타당성 확인
- 설계의 한계 및 개선 가능성 분석

## Engineering Cases

### Concurrency

| Case | Description | Status |
|---|---|---|
| [Immutable Snapshot](./concurrency/immutable-snapshot/README.md) | 정책 갱신과 조회가 동시에 발생하는 환경에서 데이터 일관성 보장 및 조회 지연 최소화 | Completed |

### Distributed Systems

| Case | Description | Status |
|---|---|---|
| [Async Task Lifecycle](./distributed-systems/async-task-lifecycle/README.md) | 장시간 작업이 발생하는 분산 서비스 환경에서 요청과 실행의 분리, 작업 상태 관리 및 미완료 작업 복구 | Completed |
| [Admission Control](./distributed-systems/admission-control/README.md) | 분산 환경에서 제한된 처리 자원을 보호하기 위한 요청 수용 제어의 동작 원리, 정합성, 성능 및 장애 복구 검증 | In Progress |

### Parallel Processing

| Case | Description | Status |
|---|---|---|
| [Pipeline Processing](./parallel-processing/pipeline-processing/README.md) | 다단계 작업 처리 환경에서 Pipeline 구조를 통한 처리 성능 개선 효과, 단계별 병목 및 설계적 한계 검증 | Completed |

## Engineering Methodology

각 기술 사례는 다음의 공통 구조를 기반으로 작성합니다.

| Section | Description |
|---|---|
| Problem | 기술적 문제 및 영향 |
| Design | 문제 해결을 위한 설계 |
| Trade-off | 대안 비교 및 설계 선택의 근거 |
| Verification | 설계 의도 및 기술적 보장 사항 검증 |
| Measurement | 정량적 효과 측정 |
| Limitation | 설계의 한계 및 적용 범위 |
| Summary | 설계 선택과 검증·측정 결과에 대한 종합적 결론 |

세부 문서 작성 기준은 [Document Guidelines](./docs/DOCUMENT_GUIDELINES.md)를 참고합니다.