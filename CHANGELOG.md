# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.2.0] - 2026-11-20

### Added
- **Log Compaction & Snapshots (Raft §7)**: Implemented offset-indexed log compaction (`Node.CompactLog`, automatic `SnapshotThreshold`), chained SHA-256 state machine digests (`AppliedDigest`/`SnapshotDigest`), and `InstallSnapshotArgs`/`InstallSnapshotReply` RPCs for catching up partitioned or restarted followers.
- **Expanded Chaos Fault Models**: Added unidirectional asymmetric network partitions (`SetAsymmetricPartition`, `HealLink`), packet reordering delay spikes (`ReorderRate`, `ReorderExtraTicks`, per-link out-of-order tracking), packet duplication (`DuplicateRate`), per-node virtual clock skew (`SetClockSkew`, `RandomizeClockSkew`), virtual discrete-event election/heartbeat timers (`EnableTimers`), node crash/recovery preserving durable Raft state (`CrashNode`, `RecoverNode`), and declarative tick-scheduled fault timelines (`ScheduleFault`).
- **Continuous 5-Invariant Safety Oracle (`InvariantOracle`)**: Implemented continuous per-step and exhaustive verification of Election Safety (§5.2), Leader Append-Only (§5.3), Log Matching (§5.3), Leader Completeness (§5.4.1), and State Machine Safety (§5.4.3), backed by negative unit tests verifying detection of all five violation classes.
- **Structured Reporting & Multi-Mode CLI**: Implemented distinct `--mode simulate`, `--mode partition`, and `--mode benchmark` runners with `--format text|json`, `--out`, commit latency percentiles (min/mean/p50/p95/p99/max), fault timelines, and per-node cluster summaries.

### Fixed
- Prevented duplicate `RequestVoteReply` packets from inflating candidate vote counts by deduplicating distinct voters per term.
- Preserved `VotedFor` when a Candidate steps down to Follower on a same-term `AppendEntries` or `InstallSnapshot`.
- Ignored stale `AppendEntriesReply` and `InstallSnapshotReply` messages from older terms and prevented `CommitIndex` regression under reordered heartbeats.
- Added fast log conflict rollback (`ConflictTerm`, `ConflictIndex`) and defensive slice copying in `AppendEntries` replication.
- Enforced strict FIFO `(DeliveryTick, Seq)` priority-queue tie-breaking and deterministic sorted node iteration for byte-for-byte replayable simulation output.

## [0.1.0] - 2026-11-08

### Added
- Initial release of Gabbro discrete-event Raft consensus engine and seeded chaos simulator in Go.
- Complete Raft consensus state machine implementing leader election (§5.2), log replication (§5.3), and safety properties (§5.4).
- Deterministic discrete-event simulation kernel decoupled from OS physical wall-clock time and network sockets.
- 64-bit PRNG-seeded chaos injection engine modeling network partitions, packet drop rates, and variable latency jitter.
- Mechanical invariant proof engine verifying Election Safety, Log Matching, Leader Completeness, and State Machine Consistency across thousands of randomized network faults.
- Dual procedure execution: `--mode simulate` (deterministic chaos replay & formal verification) vs `--mode benchmark` (high-throughput in-memory clustering).
