# Gabbro: Discrete-Event Raft Engine & Seeded Chaos Simulator

[Korean](README.ko.md) | [Changelog](CHANGELOG.md) | [License](LICENSE)

Gabbro is a pure Go implementation of the Raft distributed consensus protocol decoupled from physical wall-clock time and OS networking, driven by a deterministic discrete-event simulator.

Instead of binding raw TCP sockets and relying on `time.Sleep` delays, Gabbro models a cluster of Raft state machines communicating over a strictly ordered virtual event queue (`(DeliveryTick, Seq)`). Network partitions (bidirectional and asymmetric), packet drops, latency jitter, packet reordering, packet duplication, per-node virtual clock skew, node crashes/recoveries, and log compaction (`InstallSnapshot`) are controlled by a 64-bit PRNG seed, allowing any failure sequence to be replayed with byte-for-byte determinism.

## Architectural Overview

```
                      +-----------------------------------------+
                      | Central Discrete-Event Priority Queue   |
                      | Ordered by (Virtual Monotonic Tick,Seq) |
                      +-----------------------------------------+
                                    |             ^
                       Pop Event    |             | Push RPC / Timer / Fault
                                    v             |
+-----------------------------------------------------------------------------------+
| Seeded Chaos & Virtual Timer Engine (64-bit PRNG Seed)                            |
|   - Bidirectional & Asymmetric (One-Way) Network Partitions                       |
|   - Packet Drop, Latency Jitter, Reorder Spikes, and Packet Duplication           |
|   - Per-Node Virtual Clock Skew & Deterministic Election/Heartbeat Timers         |
|   - Scheduled Node Crash/Recovery & Log Compaction (InstallSnapshot RPC, §7)      |
+-----------------------------------------------------------------------------------+
          |                               |                               |
          v                               v                               v
+-------------------+           +-------------------+           +-------------------+
| Node 0: Follower  |           | Node 1: Candidate |           | Node 2: Leader    |
| - Term / VotedFor |           | - Term / Quorum   |           | - NextIndex[]     |
| - Log & Snapshot  |           | - Voter Dedup Map |           | - MatchIndex[]    |
| - SHA-256 Digest  |           | - Election Timer  |           | - Heartbeat Timer |
+-------------------+           +-------------------+           +-------------------+
                                          |
                                          v
                      +-----------------------------------------+
                      | Continuous 5-Invariant Safety Oracle    |
                      | Election / Append-Only / Log Matching / |
                      | Leader Completeness / State Machine     |
                      +-----------------------------------------+
```

## Why Discrete-Event Consensus Verification

Distributed consensus bugs (split-brain elections, lost commits, stale-reply regressions, or log divergence under asymmetric partitions and snapshot transfers) occur in narrow interleaving windows. Physical network tests suffer from non-reproducible CI flakiness and slow wall-clock timeouts.

By replacing physical clocks and sockets with virtual discrete ticks:
- **Deterministic Replay**: Passing the same `--seed` and flags reproduces the exact message delivery order, timer firings, fault timeline, cryptographic state digests, and JSON report byte-for-byte, except for the three wall-clock measurements (`duration_ms`, `throughput.ops_per_second`, `throughput.rpc_per_second`).
- **Fast Fault Exploration**: Multi-fault chaos runs with hundreds of committed entries execute in tens of milliseconds.
- **Continuous Auditing**: An invariant oracle checks all five Raft Figure 3 safety properties on every simulation step rather than only inspecting final state. This tests the runs you make; it is not a proof for all runs. While a live log holds more than 256 entries, the per-step comparison of log pairs covers a window at the end of the logs, and the full comparison runs once at the end.

## Operational Modes

### 1. Chaos Simulation Mode (`--mode simulate`)
- Drives the cluster using virtual discrete-event election and heartbeat timers with configurable per-node clock skew (`--clock-skew`).
- Injects packet drops (`--drop-rate`), latency jitter (`--jitter`), packet reorder delay spikes (`--reorder-rate`, `--reorder-delay`), packet duplication (`--dup-rate`), optional scheduled asymmetric partitions (`--asymmetric-partition`), node crash/recovery (`--crash-node`), and automatic log compaction (`--snapshot-threshold`).
- Audits all five Raft safety invariants on every step and emits a text certificate or structured JSON report (`--format json`).

### 2. Partition Failover Verification Mode (`--mode partition`)
- Executes a deterministic multi-phase split-brain test on a cluster of 3+ nodes:
  1. Warmup replication across a healthy cluster.
  2. Bidirectional split isolating the current leader in a minority partition; verifies minority proposals never commit while the majority elects a higher-term leader.
  3. Partition heal and log/snapshot convergence (overwriting uncommitted minority entries and installing snapshots on lagging nodes if compaction occurred).
  4. Asymmetric one-way partition blocking the leader's outbound traffic while keeping inbound RPCs open; verifies that another node takes over with a higher term, and that all logs converge after the heal.
- Fails with exit code 1 if any of these does not happen within its time limit. With heavy packet loss that can also mean the network was too bad, not that Raft is wrong; the message says which step failed.

### 3. High-Throughput Benchmark Mode (`--mode benchmark`)
- Disables artificial fault injection (`drop=0`, `reorder=0`, `dup=0`, `jitter=1`) to measure raw in-memory Raft replication throughput (`ops/sec`, `rpc/sec`) and virtual commit latency, followed by an exhaustive post-run 5-invariant audit.

## Consensus Invariant Oracle

Gabbro's `InvariantOracle` continuously validates all five Raft Figure 3 safety invariants:

1. **Election Safety (§5.2)**: At most one leader can be elected in any given term across the entire run.
2. **Leader Append-Only (§5.3)**: A leader never overwrites or truncates entries in its own log during its term; snapshot anchors advance monotonically.
3. **Log Matching (§5.3)**: Across every pair of nodes, if two logs contain an entry with the same index and term, their entire overlapping prefix and snapshot boundaries match.
4. **Leader Completeness (§5.4.1)**: Every entry committed in term `T` is present in the log or committed snapshot of every leader in any term `>= T`.
5. **State Machine Safety (§5.4.3)**: Every node applying an entry at log index `i` applies the identical `(term, command)` and converges to the identical chained SHA-256 `AppliedDigest` (including nodes caught up via `InstallSnapshot`).

## Quickstart

### Build Binary
Compile using Go 1.23+:
```bash
go build -o bin/gabbro ./cmd/gabbro
```

### Run Full Chaos Simulation
Run a 5-node cluster with 200 commands, packet drops, reordering, duplication, clock skew, snapshots, asymmetric partition, and node crash/recovery:
```bash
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
```

### Run Partition & Asymmetric Failover Scenario
```bash
./bin/gabbro --mode partition --nodes 5 --ops 150 --snapshot-threshold 30 --seed 1337
```

### Emit Machine-Readable JSON Report
```bash
./bin/gabbro --mode simulate --nodes 5 --ops 200 --reorder-rate 0.15 --snapshot-threshold 50 --format json --seed 4242
./bin/gabbro --mode benchmark --nodes 5 --ops 1000 --format json --out report.json
```

### CLI Flags Reference

| Flag | Default | Description |
|------|---------|-------------|
| `--mode` | `simulate` | Execution mode: `simulate`, `partition`, or `benchmark` |
| `--nodes` | `5` | Number of Raft nodes in the cluster |
| `--seed` | `1337` | 64-bit PRNG seed for deterministic chaos replay |
| `--ops` | `200` | Number of state machine commands to propose |
| `--drop-rate` | `0.05` | Random packet drop probability (`0.0` to `1.0`) |
| `--jitter` | `4` | Maximum base virtual tick latency delay |
| `--reorder-rate` | `0.0` | Packet reorder delay-spike probability (`0.0` to `1.0`) |
| `--reorder-delay` | `12` | Maximum additional delay ticks for reordered packets |
| `--dup-rate` | `0.0` | Packet duplication probability (`0.0` to `1.0`) |
| `--clock-skew` | `0.0` | Maximum per-node virtual clock drift ratio (`0.0` to `0.75`) |
| `--snapshot-threshold` | `0` | Auto-compact logs every N applied entries (`0` disables) |
| `--asymmetric-partition` | `false` | Inject a scheduled one-way network partition during `simulate` |
| `--crash-node` | `false` | Inject a scheduled follower crash and recovery during `simulate` |
| `--format` | `text` | Output format: `text` or `json` |
| `--out` | `""` | Optional file path for report output (defaults to stdout) |
| `--version` | `false` | Print Gabbro version and exit |

`--nodes` goes up to 255, `--jitter` and `--reorder-delay` up to 1048576 ticks. The asymmetric partition and the node crash need at least 3 nodes.

### Result and exit codes

- `passed` (`RESULT: PASS`) means that no safety invariant was violated. It does not mean that every command was committed: compare `proposed_ops` with `committed_ops`.
- `converged` tells whether there is a leader and every running node ends with its log. In `simulate` mode it is information only; in `partition` mode it is required.
- Exit code 0: passed. 1: a violation, no leader, a failed partition step, or the report could not be written. 2: bad command line.

## Testing & Verification

```bash
go vet ./...
go test -race -v -cover ./...
go test -run '^$' -bench . -benchmem ./pkg/simulator
go test -run '^$' -fuzz FuzzScenarioSafety -fuzztime 60s ./pkg/simulator
go build ./...
python3 .github/scripts/repo_guard.py . --strict
```

## License

MIT License - Copyright (c) 2026 Jeong Hoon Kim
