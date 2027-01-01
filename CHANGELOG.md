# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.4.1] - 2027-01-02

### Fixed
- The command line and its reports said version 0.3.0 in the 0.4.0 release.
- `--mode partition` with `--ops 1` or `--ops 2` always failed with "proposed to the minority leader, was committed".
  The majority committed nothing during the split, so Raft allows the minority's entries to win after the heal. At
  least one command is now proposed to the majority. Runs with more commands are unchanged.

## [0.4.0] - 2026-12-24

### Fixed
- A deposed leader never stood for election again. A leader runs no election timer, and stepping down on a higher term
  did not start one, so a cluster in which only that node had an up-to-date log stayed without a leader for ever.
- A higher term in a vote or replication reply is now adopted in every role (Raft §5.1), not only by a candidate or
  leader. Runs with the same seed can therefore differ from 0.3.0.
- `--mode partition` reported PASS without checking what it promises: that the minority's proposals never commit, that
  another node takes over behind the one-way partition, and that the logs converge. It now fails if they do not, and
  no longer skips the one-way partition when there is no leader at that moment.
- `NaN` was accepted as a rate, and very large `--jitter` or `--reorder-delay` values crashed.
- `--out` replaces the file only after the whole report was written. `-h` exits with 0, extra arguments are an error.

### Added
- `converged` in the JSON report and a "Log Convergence" line in the text report.

### Changed
- `--asymmetric-partition` and `--crash-node` with fewer than 3 nodes are refused instead of silently ignored, and
  `--nodes` is limited to 255.

## [0.3.0] - 2026-12-22

### Changed
- **Faster per-step auditing**: the simulator no longer copies every node's full log just to read its role, term or liveness. New `Node.Status()` returns the scalar state without the log, and `Node.SnapshotInto` refills a reused view buffer for the per-step invariant audit instead of allocating fresh views on every event. Sorted node IDs are cached, and the Leader Completeness check keeps committed indices in a sorted list instead of re-sorting the whole committed set on every step. On an Apple M4 (`go test -bench . -benchmem ./pkg/simulator`): the 5-node chaos run went from 24.7 ms and 20.7 MiB to 10.2 ms and 1.3 MiB, the partition scenario from 15.8 ms and 13.0 MiB to 7.7 ms and 1.1 MiB, and the 1000-op benchmark mode from 47.6 ms and 362 MiB to 4.0 ms and 5.8 MiB. JSON reports are byte-identical to 0.2.0 apart from the three wall-clock fields.

### Added
- `BenchmarkSimulateChaos`, `BenchmarkPartition` and `BenchmarkThroughput`.
- `FuzzScenarioSafety`, which runs random chaos configurations (1 to 7 nodes, every mode, drops, reordering, duplication, clock skew, snapshots, partitions and crashes) and fails on any safety-invariant violation. 136,000 fuzz executions found none.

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
