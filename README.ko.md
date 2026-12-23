# Gabbro: 이산 사건 시뮬레이션 기반 Raft 합의 엔진 & 카오스 주입기

[English](README.md) | [변경 이력](CHANGELOG.md) | [라이선스](LICENSE)

Gabbro는 물리적 벽시계 시간(Wall-clock time)과 OS 네트워크 소켓을 완전히 분리하고, 결정론적 이산 사건 시뮬레이터(Discrete-Event Simulator)로 구동되는 순수 Go 기반의 Raft 분산 합의 프로토콜 엔진입니다.

실제 TCP 소켓이나 `time.Sleep` 대신 `(DeliveryTick, Seq)`로 정렬되는 가상 우선순위 큐를 통해 상태 머신 노드 간 RPC, 가상 타이머, 장애 이벤트를 교환합니다. 양방향/비대칭(단방향) 네트워크 분할, 패킷 유실, 지연 지터, 패킷 순서 뒤바뀜(Reorder), 패킷 중복(Duplicate), 노드별 가상 클럭 스큐(Clock Skew), 노드 크래시/복구, 로그 압축 및 스냅샷 전송(`InstallSnapshot`, Raft §7)이 64비트 PRNG 시드로 결정론적으로 제어되므로, 동일한 시드만으로 모든 실행 트레이스와 JSON 리포트를 바이트 단위로 재현할 수 있습니다 (실제 벽시계 측정값인 `duration_ms`, `throughput.ops_per_second`, `throughput.rpc_per_second` 세 필드는 제외).

## 아키텍처 개요

```
                      +-----------------------------------------+
                      |       중앙 이산 사건 우선순위 큐        |
                      |    (가상 모노토닉 틱, 시퀀스) 정렬      |
                      +-----------------------------------------+
                                    |             ^
                       이벤트 팝    |             | RPC / 타이머 / 장애 푸시
                                    v             |
+-----------------------------------------------------------------------------------+
| 64비트 PRNG 시드 카오스 & 가상 타이머 엔진                                        |
|   - 양방향 및 비대칭(단방향) 네트워크 파티션 격리                                 |
|   - 패킷 유실, 지연 지터, 패킷 순서 역전(Reorder), 패킷 중복(Duplicate) 주입      |
|   - 노드별 가상 클럭 스큐 및 결정론적 선거/하트비트 타이머                        |
|   - 스케줄된 노드 크래시/복구 및 로그 압축/스냅샷 전송 (InstallSnapshot RPC, §7)  |
+-----------------------------------------------------------------------------------+
          |                               |                               |
          v                               v                               v
+-------------------+           +-------------------+           +-------------------+
| 노드 0: Follower  |           | 노드 1: Candidate |           | 노드 2: Leader    |
| - Term / VotedFor |           | - Term / 쿼럼     |           | - NextIndex[]     |
| - 로그 및 스냅샷  |           | - 투표 중복 제거  |           | - MatchIndex[]    |
| - SHA-256 다이제스트 |        | - 선거 타이머     |           | - 하트비트 타이머 |
+-------------------+           +-------------------+           +-------------------+
                                          |
                                          v
                      +-----------------------------------------+
                      |   연속 5대 Raft 안전성 불변식 오라클    |
                      | Election / Append-Only / Log Matching / |
                      | Leader Completeness / State Machine     |
                      +-----------------------------------------+
```

## 운영 모드

### 1. 카오스 시뮬레이션 모드 (`--mode simulate`)
- 가상 선거/하트비트 타이머와 노드별 클럭 스큐(`--clock-skew`)로 클러스터를 구동합니다.
- 패킷 유실(`--drop-rate`), 지터(`--jitter`), 패킷 순서 역전(`--reorder-rate`), 중복(`--dup-rate`), 비대칭 파티션(`--asymmetric-partition`), 노드 크래시/복구(`--crash-node`), 자동 로그 압축(`--snapshot-threshold`)을 조합하여 모든 스텝마다 5대 Raft 안전성 불변식을 검증합니다.

### 2. 네트워크 분할 및 비대칭 장애 복구 모드 (`--mode partition`)
- 3대 이상의 클러스터에서 양방향 다수파/소수파 분할, 소수파 커밋 차단, 다수파 독립 합의 및 스냅샷 압축, 파티션 치유 후 로그/스냅샷 동기화, 리더 송신 단방향 차단(비대칭 파티션) 기반 리더 절체 및 최종 로그 수렴을 단계별로 검증합니다. 제한 시간 안에 한 단계라도 이루어지지 않으면 종료 코드 1로 실패합니다.

### 3. 고성능 벤치마크 모드 (`--mode benchmark`)
- 인위적 네트워크 장애를 비활성화하여 순수 인메모리 합의 처리량(`ops/sec`, `rpc/sec`)과 가상 커밋 지연시간을 측정하고, 실행 직후 전체 5대 불변식을 전수 검증합니다.

## 설치 및 빌드

```bash
git clone https://github.com/omakasekim/Gabbro.git
cd Gabbro
go build -o bin/gabbro ./cmd/gabbro
```

## CLI 사용법

```bash
# 5개 노드 클러스터 복합 카오스 시뮬레이션 (시드 4242)
./bin/gabbro \
  --mode simulate \
  --nodes 5 \
  --ops 200 \
  --drop-rate 0.10 \
  --reorder-rate 0.15 \
  --dup-rate 0.05 \
  --clock-skew 0.25 \
  --snapshot-threshold 40 \
  --asymmetric-partition \
  --crash-node \
  --seed 4242

# 양방향/비대칭 네트워크 파티션 및 스냅샷 복구 검증
./bin/gabbro --mode partition --nodes 5 --ops 150 --snapshot-threshold 30 --seed 1337

# 머신 리더블 JSON 리포트 출력 및 파일 저장
./bin/gabbro --mode benchmark --nodes 5 --ops 1000 --format json --out report.json
```

### 결과와 종료 코드

- `passed`는 안전성 불변식 위반이 없었다는 뜻이며, 모든 명령이 커밋되었다는 뜻은 아닙니다. `proposed_ops`와 `committed_ops`를 비교하세요.
- `converged`는 리더가 있고 실행 중인 모든 노드의 로그가 리더와 같은지를 나타냅니다. `partition` 모드에서는 필수 조건입니다.
- 종료 코드 0: 통과. 1: 불변식 위반, 리더 없음, 파티션 단계 실패 또는 리포트 쓰기 실패. 2: 잘못된 명령줄.
- 이 도구는 실행한 시나리오를 검사하는 테스트이며, 모든 실행에 대한 증명은 아닙니다.

## 테스트 및 보안 검증

```bash
go vet ./...
go test -v -race -cover ./...
go test -run '^$' -bench . -benchmem ./pkg/simulator
go test -run '^$' -fuzz FuzzScenarioSafety -fuzztime 60s ./pkg/simulator
go build ./...
python3 .github/scripts/repo_guard.py . --strict
```

## 라이선스

MIT License. Copyright (c) 2026 Jeong Hoon Kim (Aether Systems & Research Lab).
