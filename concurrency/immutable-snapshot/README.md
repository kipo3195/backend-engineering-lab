# immutable-snapshot

## Overview
> AI Orchestrator는 AI Service를 호출하기 전에 정책을 조회합니다. 정책은 global -> feature의 범위로 on/off 여부를 확인하는데, 정책을 조회하는 도중 갱신이 발생하면 정책을 판단할 때 서로 다른 버전의 데이터가 혼재하여, 정책 조회의 일관성이 깨질 수 있습니다. 또한 정책 조회는 매 요청마다 수행되는 반면 갱신은 주기적으로 발생하는데, 일관된 상태를 유지하기 위해 조회와 갱신에 공통 Lock을 적용하게 된다면 갱신에 따른 조회 지연이 발생할 수 있습니다. 이러한 기술적 문제를 해결하기 위해 immutable-snapshot 구조로 설계하여 정책 조회의 일관성을 보장하고, 정책 갱신이 조회 성능에 미치는 영향을 최소화하고자 하였습니다. 이 문서는 설계의 상세 내용과 추가 고려사항 및 대안을 함께 다루고 있습니다.

## Problem

- 정책 조회와 갱신이 동시에 수행될 경우 변경 전, 후의 정책 상태가 혼재하여 관리자가 의도하지 않은 정책이 적용될 수 있는 문제가 발생할 수 있습니다. 예를 들어 global의 정책과 feature 정책을 각각 조회했는데 global 조회시 정책이 V1(global:on, feature:off)이였고, feature을 조회하는 상황에서 V2(global:off, feature:on)로 변경되었을때 V1, V2 모두 의도는 DENY이지만 V1의 global:on과 V2의 feature:on이 혼재된 상태에서 조회 되어 global:on, feature:on 즉, 최종 판단 결과가 ALLOW가 되어 의도하지 않은 AI 기능 실행이 허용될 수 있습니다. 
- 정책 조회 과정에서 일관성을 보장하기 위해 Lock 기반의 동시성 제어를 적용할 수 있습니다. ReadWriteLock을 사용하면 동시 조회는 허용되지만, 정책 조회와 갱신 간에는 상호 배제가 필요하므로 갱신 작업에 따른 조회 대기가 발생할 수 있습니다. 그 결과 쓰기가 락을 반환하기 전까지 읽기는 대기하므로 조회 로직에서 지연이 발생할 수 있습니다. 정책 갱신(쓰기)은 주기적으로 수행되는 반면, 정책 조회(읽기)는 AI 기능마다 수행되는 읽기 중심의 환경인데 갱신 작업으로 인한 Lock 대기는 다수의 조회 요청에 영향을 주어 조회 성능을 저하 시킬 수 있습니다.

## Design

- 정책 교체 시 기존 snapshot 객체의 상태를 변경하는 것이 아닌 신규 snapshot 객체를 생성하여 참조를 교체하는 방식으로 설계하였습니다. snapshot 내부 정책 데이터 역시 불변으로 구성하여, 생성 이후 상태가 변경되지 않도록 하였습니다.
- 정책 판단 시작 시 획득한 snapshot 객체의 참조를 정책 판단이 완료 될때까지 유지하도록 설계하였습니다. 이를 통해 조회 도중 정책이 갱신되더라도 동일한 버전의 정책을 기준으로 판단 할 수 있도록 하였습니다.
- AtomicReference 타입을 사용하여 snapshot 객체 참조를 원자적으로 교체하고 변경된 참조에 대한 가시성을 보장하도록 설계하였습니다. 이를 통해 조회와 갱신 작업 간 상호 배제를 위한 Lock을 사용하지 않고도 정책 상태의 일관성을 보장할 수 있도록 하였습니다. 

## Trade-off

- 정책의 일관성을 보장하기 위한 선택 : Lock 방식과 Immutable Snapshot 방식의 비교 
    - AI Orchestrator는 정책의 갱신보다 조회가 빈번하게 발생합니다. 정책 갱신시 신규 객체를 생성하는 비용보다 다수의 조회 요청에서 발생할 수 있는 Lock 대기를 제거하는 것이 중요하다고 판단했습니다. 따라서 신규 snapshot 객체 생성 및 일시적인 메모리 증가 비용을 감수하고 Immutable Snapshot 방식을 선택하였습니다.
- Snapshot 참조를 안전하게 공유하기 위한 선택 : 객체 참조의 원자적 교체를 위한 volatile과 AtomicReference 비교
    - volatile과 AtomicReference 모두 객체 참조 교체의 원자성과 변경된 참조에 대한 가시성을 보장할 수 있습니다. 현재 설계에서는 단순 참조 교체만으로 요구사항을 충족할 수 있으므로 volatile을 사용하는 것도 가능합니다. 다만 향후 다중 갱신 주체에 의한 조건부 참조 교체가 필요한 경우를 고려하여 CAS 연산을 지원하는 AtomicReference를 선택하였습니다.

## Verification

핵심 검증 3건을 통해 Snapshot의 불변성,
기존 참조 유지 및 신규 참조 관측 여부를 확인하였습니다.

- [TC-001] [Snapshot 참조 교체 중에도 기존 조회 요청이 최초 참조한 Snapshot을 유지하는지 검증](./verification/TC-001.md)
- [TC-002] [Snapshot 생성 이후 외부의 데이터 변경 시도에도 Snapshot 내부 상태가 유지되는지 검증](./verification/TC-002.md)
- [TC-003] [Snapshot 참조 교체 이후 다른 스레드의 신규 조회 요청이 변경된 Snapshot을 참조하는지 검증](./verification/TC-003.md)

## Measurement

Lock 방식과 Immutable Snapshot 방식의
조회 성능을 세 가지 조건에서 비교하였습니다.

- [MS-001] [경합이 없는 환경에서 Lock 방식과 Immutable Snapshot 방식의 정책 조회 성능 비교](./measurement/MS-001.md)
- [MS-002] [동시 조회 스레드 증가에 따른 Lock 방식과 Immutable Snapshot 방식의 정책 조회 확장성 비교](./measurement/MS-002.md)
- [MS-003] [동시 조회, 주기적 갱신 상황에서 조회와 갱신 간 상호 배제에 따른 성능 영향 확인](./measurement/MS-003.md)

## Limitation
- Immutable Snapshot은 하나의 정책 판단 과정에서 동일한 버전의 정책 사용을 보장하지만, 이미 이전 Snapshot을 참조하고 있는 요청에 최신 정책이 즉시 반영되는 것을 보장하지 않는다.
- Snapshot 참조의 원자적 교체는 Snapshot을 구성하기 위해 DB에서 조회하는 원천 데이터의 일관성까지 보장하지 않는다.
- 정책 갱신 시 신규 Snapshot 객체를 생성하고 기존 조회 요청이 이전 Snapshot의 참조를 유지하므로, 정책 데이터의 크기, 갱신 빈도 및 조회 요청의 수행 시간에 따라 메모리 사용량과 GC 비용이 증가할 수 있다.
- 신규 Snapshot 생성에 따른 메모리 할당 및 GC 비용은 이번 측정 범위에 포함하지 않았다.

## Summary

- Immutable Snapshot과 AtomicReference를 활용하여 조회와 갱신 간 Lock 대기 없이 정책 판단의 일관성을 보장하도록 설계하였다.
- 검증을 통해 Snapshot의 불변성, 기존 참조 유지 및 교체 이후 신규 요청의 변경된 Snapshot 참조를 확인하였다.
- Measurement에서 Lock 방식 대비 높은 조회 처리량과 동시 조회 확장성을 확인하였으나, 갱신에 따른 조회 지연 개선 효과는 확인하지 못하였다.
- 최신 정책의 즉시 반영 요구, 원천 데이터의 일관성, Snapshot 생성에 따른 메모리 및 GC 비용은 별도로 고려해야 한다.
