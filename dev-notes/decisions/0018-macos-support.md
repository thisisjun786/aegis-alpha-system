---
title: "macOS standby host support"
status: accepted
date: 2026-12-14
---

# macOS 대기 호스트 공식 지원

운영 기본 플랫폼은 Linux로 유지하고, Apple Silicon 기반 macOS를 완전 동작하는 대기(standby)
설치 지원 플랫폼으로 공식 채택한다. 이 결정은 [0013](0013-first-install-workspace.md)의 최초
로컬 Linux 지원 범위를 macOS 대기 호스트까지 확장한다. 저장소 격리와 복구 계약은
[0013](0013-first-install-workspace.md)과 [0014](0014-local-embedded-databases.md), 계산 할당
경계는 [0016](0016-maintenance-admission-budget.md), 데이터 수직 계약은
[0017](0017-data-vertical-contract.md)을 그대로 따른다.

## 플랫폼 역할과 지원 범위

Linux는 상시 운영과 기본 배포 플랫폼이다. Apple Silicon 기반 macOS는 대기 설치 호스트로서
핵심 유지보수와 복구 경로를 기능 건너뛰기 없이 실행한다.

- `aas maintain`, `aas db verify`(전체 및 `--since`), `aas db backup`, `aas db restore`는
  macOS에서도 모든 검증과 복구 단계를 대체 경로로 완수한다.
- Linux 전용 커널·운영 도구를 요구하는 기능은 macOS 대체 계약을 명시해 동일 불변식을
  보존한다. 대체 경로가 없는 상시 운영 도구만 Linux 전용으로 남긴다.

## Linux 전용 기능의 macOS 대체 계약

### 계산 예산

`src/aegis_alpha/compute_resources.py`는 플랫폼별 관측 백엔드를 분기한다. Linux의
cgroup v2·`sched_getaffinity`·`/proc/meminfo` 경로는 유지한다. macOS는 전체 호스트를
관측해 `os.process_cpu_count()`로 CPU를, `hw.memsize`로 전체 메모리를, `host_statistics64`의
`free + inactive` 페이지로 가용 메모리를 계산한다. speculative 페이지는 이미 `free`에
포함돼 있고 purgeable 페이지는 active·inactive 큐와 겹치므로 가산하지 않는다.

호스트 상한 환경 변수(`AAS_HOST_CPU_LIMIT`, `AAS_HOST_MEMORY_LIMIT_BYTES`) 필수 요구와
`min(호스트 상한, 관측치, 운영자 상한)` 계산 규칙은 Linux와 동일하다. macOS에서는 호출
프로세스 외 다른 PID의 용량 관측을 거부한다.

### Qveris 계정 잠금

Linux 전용 abstract `AF_UNIX` 소켓 대신 root 소유 sticky `/tmp` 아래 고정 경로 잠금
파일(`/tmp/aas-qveris-<계정 해시>.lock`)에 배타적 비차단 `flock(2)`을 유지한다
(`src/aegis_alpha/data/qveris_store.py`). 심볼릭 링크와 FIFO는 `O_NOFOLLOW`와
`O_NONBLOCK`으로 거부한다. 생성 직후 `fchmod` 0644로 권한을 고정해 같은 계정을 쓰는 다른
OS 사용자 사이에서도 상호 배제를 유지한다. 작업 전 경로가 여전히 잠긴 inode를 가리키는지
재확인하고, 해제 시 잠금을 보유한 상태에서 unlink한다.

### 로컬 파일시스템 검사

`src/aegis_alpha/storage/locks.py`는 Linux의 `/proc/self/mountinfo` 경로를 유지하고,
macOS에서는 열린 디렉터리 기술자에 `fstatfs`(`statfs` 계열)를 호출해 `MNT_LOCAL` 플래그를
확인한다. `MNT_LOCAL`이 없는 원격·네트워크 파일시스템은 거부한다.

대소문자 비구분 APFS 볼륨은 안전하게 수용한다. 저장 파일은 소문자 해시·고정 이름·배타
생성(`O_EXCL` 또는 원자적 `link`)으로 기록하고 기존 경로의 내용 불일치를 거부하므로 대소문자
충돌로 다른 내용이 덮어씌워지지 않는다. 대소문자만 다른 잠금 이름은 같은 잠금 파일로
귀결되므로 상호 배제가 유지된다.

### 내구성

macOS에서 일반 `fsync`는 드라이브 쓰기 캐시 플러시를 보장하지 않는다. 파일·디렉터리 플러시는
모두 `src/aegis_alpha/durability.py`의 `fsync`를 거친다. macOS에서는 `F_FULLFSYNC`를 쓰고,
파일시스템이 `F_FULLFSYNC`를 지원하지 않는다고 답할 때(`ENOTSUP`)만 일반 `fsync`로 대신한다.
그 밖의 오류는 그대로 올린다. Linux는 일반 `fsync`를 그대로 쓴다. SQLite 쓰기 연결(백업과 압축의
대상 연결 포함)에는 `PRAGMA fullfsync=ON`과 `PRAGMA checkpoint_fullfsync=ON`을 적용한다.

### 열린 파일 기술자 읽기

Linux의 `/proc/self/fd/N` 경로 대신 macOS에서는 `/dev/fd/N`으로 열린 파일 기술자를 읽는다.
`src/aegis_alpha/data/pinned_prices.py`와 관련 테스트가 이 경로를 쓴다.

### 검증 스크립트와 도구 이식

`scripts/verify*`는 macOS 기본 bash 3.2, `flock(1)`·`setsid(1)`·`timeout(1)` 부재, BSD `sha256sum`
차이를 수용하고 플랫폼별 도구 아카이브를 선택한다. 도구 버전과 체크섬 pin은 각 검증
스크립트와 lock 파일이 소유하며 이 문서에 복제하지 않는다.

macOS에는 `PR_SET_CHILD_SUBREAPER`가 없어 fresh-CLI 감독기
(`tests/engine/test_backtest_request.py`)가 새 세션 기반 프로세스 스캔으로 자손 누수를
검사한다. 이 방식으로는 세 가지 누수를 검출할 수 없다.

- 스스로 `setsid()`를 호출해 CLI 세션을 벗어난 자손 프로세스
- CLI가 `wait`하지 않고 종료돼 `launchd`가 먼저 수거한 자식 프로세스
- CLI 종료 직후 수 밀리초 안에 끝난 고아 프로세스

이 세 가지 자손 누수 검출은 Linux CI의 subreaper 경로가 계속 보장한다.

## Linux 운영 전용 범위

다음 기능은 Linux 운영 호스트 전용으로 유지하며 macOS 지원 대상에서 제외한다.

- `systemd`·`systemctl` 기반 컷오버, 유닛·타이머 설치와 활성화(`config/systemd/`)
- Docker 운영 호스트의 컨테이너 PID 기반 자원 검증

## CI policy

Amended on 2026-12-30 for the single-`main` workflow. The platform contracts above are unchanged.

When tests are selected, pull requests into `main` run the full database-free Linux
suite and one focused `macos-core` shard on GitHub-hosted Apple Silicon. This keeps
standby filesystem, durability, locking and CLI coverage on the fast path. The nightly
scheduled run, and a manual `workflow_dispatch` run with `full` on, test `main` with
the full database-free suite on both platforms, including all four macOS shards. Both
jobs use `scripts/verify-lane-test`. The [policy](../../POLICY.md) requires the
aggregator to reject one-sided selection. PostgreSQL regression stays on Linux.

## 구현 상태와 범위 밖

accepted는 설계 채택을 뜻하며 전체 구현 완료나 대기 호스트 운영 검증 완료를 뜻하지 않는다.

| 구분 | 항목 |
| --- | --- |
| 현재 구현 | 계산 예산 macOS 백엔드, Qveris 파일 `flock` 계정 잠금, `fstatfs` `MNT_LOCAL` 로컬 파일시스템 검사와 대소문자 비구분 APFS 수용, 검증 스크립트·도구 이식과 세션 기반 자손 누수 검사, macOS 내구성(`F_FULLFSYNC`, SQLite `PRAGMA fullfsync`/`checkpoint_fullfsync`), `/dev/fd/N` 열린 파일 기술자 읽기, GitHub-hosted `macos-15`(arm64) 비-DB CI lane |

실제 운영 데이터 복구, 공급자 키 배치, 비공개 전략 저장소 이전과 Intel macOS 지원은 이
결정의 범위 밖이다.
