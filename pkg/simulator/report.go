package simulator

import (
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"
)

// ScenarioConfig holds parameters for executing a full simulation, partition, or benchmark scenario.
type ScenarioConfig struct {
	Mode                string  `json:"mode"`
	Nodes               int     `json:"nodes"`
	Seed                int64   `json:"seed"`
	Ops                 int     `json:"ops"`
	DropRate            float64 `json:"drop_rate"`
	MaxDelayTicks       uint64  `json:"max_delay_ticks"`
	ReorderRate         float64 `json:"reorder_rate"`
	ReorderExtraTicks   uint64  `json:"reorder_extra_ticks"`
	DuplicateRate       float64 `json:"duplicate_rate"`
	ClockSkew           float64 `json:"clock_skew"`
	SnapshotThreshold   uint64  `json:"snapshot_threshold"`
	AsymmetricPartition bool    `json:"asymmetric_partition"`
	CrashNode           bool    `json:"crash_node"`
}

const (
	maxNodes = 255     // every step compares every pair of nodes
	maxDelay = 1 << 20 // ticks
)

// Validate checks ScenarioConfig bounds and returns a descriptive error if invalid.
func (c ScenarioConfig) Validate() error {
	switch c.Mode {
	case "simulate", "partition", "benchmark":
	default:
		return fmt.Errorf("invalid mode %q: expected 'simulate', 'partition', or 'benchmark'", c.Mode)
	}
	if c.Nodes < 1 || c.Nodes > maxNodes {
		return fmt.Errorf("invalid nodes %d: must be within [1, %d]", c.Nodes, maxNodes)
	}
	if c.Mode == "simulate" && c.Nodes < 3 && (c.AsymmetricPartition || c.CrashNode) {
		return fmt.Errorf("asymmetric-partition and crash-node require at least 3 nodes, got %d", c.Nodes)
	}
	if c.MaxDelayTicks > maxDelay {
		return fmt.Errorf("invalid jitter %d: must be at most %d ticks", c.MaxDelayTicks, maxDelay)
	}
	if c.ReorderExtraTicks > maxDelay {
		return fmt.Errorf("invalid reorder-delay %d: must be at most %d ticks", c.ReorderExtraTicks, maxDelay)
	}
	if c.Mode == "partition" && c.Nodes < 3 {
		return fmt.Errorf("partition mode requires at least 3 nodes, got %d", c.Nodes)
	}
	if c.Ops < 0 {
		return fmt.Errorf("invalid ops %d: must be >= 0", c.Ops)
	}
	if !(c.DropRate >= 0 && c.DropRate <= 1) { // also refuses NaN
		return fmt.Errorf("invalid drop-rate %.4f: must be within [0.0, 1.0]", c.DropRate)
	}
	if !(c.ReorderRate >= 0 && c.ReorderRate <= 1) {
		return fmt.Errorf("invalid reorder-rate %.4f: must be within [0.0, 1.0]", c.ReorderRate)
	}
	if !(c.DuplicateRate >= 0 && c.DuplicateRate <= 1) {
		return fmt.Errorf("invalid dup-rate %.4f: must be within [0.0, 1.0]", c.DuplicateRate)
	}
	if !(c.ClockSkew >= 0 && c.ClockSkew <= 0.75) {
		return fmt.Errorf("invalid clock-skew %.4f: must be within [0.0, 0.75]", c.ClockSkew)
	}
	return nil
}

type ThroughputMetrics struct {
	ProposedOps  uint64  `json:"proposed_ops"`
	CommittedOps uint64  `json:"committed_ops"`
	OpsPerSecond float64 `json:"ops_per_second"`
	RPCPerSecond float64 `json:"rpc_per_second"`
}

type NetworkMetrics struct {
	Delivered          uint64  `json:"delivered"`
	DroppedTotal       uint64  `json:"dropped_total"`
	DroppedRandom      uint64  `json:"dropped_random"`
	DroppedPartition   uint64  `json:"dropped_partition"`
	ReorderedInjected  uint64  `json:"reordered_injected"`
	OutOfOrderObserved uint64  `json:"out_of_order_observed"`
	Duplicated         uint64  `json:"duplicated"`
	EffectiveDropRate  float64 `json:"effective_drop_rate"`
}

type SnapshotMetrics struct {
	Threshold          uint64 `json:"threshold"`
	Compactions        uint64 `json:"compactions"`
	SnapshotsSent      uint64 `json:"snapshots_sent"`
	SnapshotsInstalled uint64 `json:"snapshots_installed"`
}

type LatencyMetrics struct {
	Samples int     `json:"samples"`
	Min     uint64  `json:"min"`
	Mean    float64 `json:"mean"`
	P50     uint64  `json:"p50"`
	P95     uint64  `json:"p95"`
	P99     uint64  `json:"p99"`
	Max     uint64  `json:"max"`
}

type NodeSummary struct {
	ID            int     `json:"id"`
	Role          string  `json:"role"`
	Term          uint64  `json:"term"`
	IsDead        bool    `json:"is_dead"`
	ClockRate     float64 `json:"clock_rate"`
	CommitIndex   uint64  `json:"commit_index"`
	LastApplied   uint64  `json:"last_applied"`
	LastLogIndex  uint64  `json:"last_log_index"`
	SnapshotIndex uint64  `json:"snapshot_index"`
	LiveLogLen    int     `json:"live_log_len"`
	AppliedDigest string  `json:"applied_digest"`
}

// SimulationReport is the complete machine- and human-readable result of a Gabbro run.
type SimulationReport struct {
	Version      string             `json:"version"`
	Mode         string             `json:"mode"`
	Config       ScenarioConfig     `json:"config"`
	DurationMs   float64            `json:"duration_ms"`
	VirtualTicks uint64             `json:"virtual_ticks"`
	LeaderID     int                `json:"leader_id"`
	LeaderTerm   uint64             `json:"leader_term"`
	Throughput   ThroughputMetrics  `json:"throughput"`
	Network      NetworkMetrics     `json:"network"`
	Snapshots    SnapshotMetrics    `json:"snapshots"`
	Latency      LatencyMetrics     `json:"commit_latency_ticks"`
	Faults       []FaultEventRecord `json:"faults_injected"`
	Invariants   InvariantReport    `json:"invariants"`
	Cluster      []NodeSummary      `json:"cluster"`
	Converged    bool               `json:"converged"`
	Passed       bool               `json:"passed"`
	Failure      string             `json:"failure,omitempty"`
}

// ComputeLatencyMetrics summarizes commit latency samples in virtual ticks.
func ComputeLatencyMetrics(samples []uint64) LatencyMetrics {
	if len(samples) == 0 {
		return LatencyMetrics{}
	}
	sorted := make([]uint64, len(samples))
	copy(sorted, samples)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })

	var sum uint64
	for _, v := range sorted {
		sum += v
	}

	percentile := func(p float64) uint64 {
		idx := int(math.Ceil(p*float64(len(sorted)))) - 1
		if idx < 0 {
			idx = 0
		}
		if idx >= len(sorted) {
			idx = len(sorted) - 1
		}
		return sorted[idx]
	}

	return LatencyMetrics{
		Samples: len(sorted),
		Min:     sorted[0],
		Mean:    math.Round((float64(sum)/float64(len(sorted)))*100) / 100,
		P50:     percentile(0.50),
		P95:     percentile(0.95),
		P99:     percentile(0.99),
		Max:     sorted[len(sorted)-1],
	}
}

// BuildReport creates a structured SimulationReport from the simulator's current state.
func (s *Simulator) BuildReport(version string, cfg ScenarioConfig, elapsed time.Duration, consistencyErr error) SimulationReport {
	views := s.NodeViews()
	cluster := make([]NodeSummary, len(views))

	var maxCommit uint64
	var totalCompactions, totalSnapSent, totalSnapInstalled uint64
	leaderID := -1
	var leaderTerm uint64

	for i, v := range views {
		if !v.IsDead && v.CommitIndex > maxCommit {
			maxCommit = v.CommitIndex
		}
		totalCompactions += v.SnapshotsTaken
		totalSnapSent += v.SnapshotsSent
		totalSnapInstalled += v.SnapshotsInstalled

		if !v.IsDead && v.Role.String() == "Leader" && (leaderID == -1 || v.CurrentTerm > leaderTerm) {
			leaderID = v.ID
			leaderTerm = v.CurrentTerm
		}

		digestShort := v.AppliedDigest
		if len(digestShort) > 16 {
			digestShort = digestShort[:16]
		}
		cluster[i] = NodeSummary{
			ID:            v.ID,
			Role:          v.Role.String(),
			Term:          v.CurrentTerm,
			IsDead:        v.IsDead,
			ClockRate:     math.Round(s.ClockSkew[v.ID]*1000) / 1000,
			CommitIndex:   v.CommitIndex,
			LastApplied:   v.LastApplied,
			LastLogIndex:  v.LastLogIndex,
			SnapshotIndex: v.SnapshotIndex,
			LiveLogLen:    len(v.Log) - 1,
			AppliedDigest: digestShort,
		}
	}

	invReport := s.Oracle.Report()
	totalAttempted := s.TotalDelivered + s.TotalDropped
	effectiveDrop := 0.0
	if totalAttempted > 0 {
		effectiveDrop = float64(s.TotalDropped) / float64(totalAttempted)
	}

	secs := elapsed.Seconds()
	opsPerSec := 0.0
	rpcPerSec := 0.0
	if secs > 0 {
		opsPerSec = math.Round((float64(maxCommit)/secs)*100) / 100
		rpcPerSec = math.Round((float64(s.TotalDelivered)/secs)*100) / 100
	}

	faultsCopy := make([]FaultEventRecord, len(s.FaultLog))
	copy(faultsCopy, s.FaultLog)

	passed := invReport.Passed && consistencyErr == nil
	failureMsg := ""
	if consistencyErr != nil {
		failureMsg = consistencyErr.Error()
	} else if !invReport.Passed && len(invReport.Violations) > 0 {
		v := invReport.Violations[0]
		failureMsg = fmt.Sprintf("%s violation at tick %d: %s", v.Invariant, v.Tick, v.Message)
	}

	return SimulationReport{
		Version:      version,
		Mode:         cfg.Mode,
		Config:       cfg,
		DurationMs:   math.Round((float64(elapsed.Microseconds())/1000.0)*1000) / 1000,
		VirtualTicks: s.CurrentTick,
		LeaderID:     leaderID,
		LeaderTerm:   leaderTerm,
		Throughput: ThroughputMetrics{
			ProposedOps:  s.proposedOps,
			CommittedOps: maxCommit,
			OpsPerSecond: opsPerSec,
			RPCPerSecond: rpcPerSec,
		},
		Network: NetworkMetrics{
			Delivered:          s.TotalDelivered,
			DroppedTotal:       s.TotalDropped,
			DroppedRandom:      s.TotalRandomDropped,
			DroppedPartition:   s.TotalPartitionDropped,
			ReorderedInjected:  s.TotalReordered,
			OutOfOrderObserved: s.TotalOutOfOrder,
			Duplicated:         s.TotalDuplicated,
			EffectiveDropRate:  math.Round(effectiveDrop*10000) / 10000,
		},
		Snapshots: SnapshotMetrics{
			Threshold:          s.SnapshotThreshold,
			Compactions:        totalCompactions,
			SnapshotsSent:      totalSnapSent,
			SnapshotsInstalled: totalSnapInstalled,
		},
		Latency:    ComputeLatencyMetrics(s.commitLatencies),
		Faults:     faultsCopy,
		Invariants: invReport,
		Cluster:    cluster,
		Converged:  s.converged(),
		Passed:     passed,
		Failure:    failureMsg,
	}
}

// FormatJSON renders the report as indented JSON.
func (r SimulationReport) FormatJSON() ([]byte, error) {
	return json.MarshalIndent(r, "", "  ")
}

// FormatText renders a clean human-readable consensus report and invariant certificate.
func (r SimulationReport) FormatText() string {
	var b strings.Builder
	statusStr := func(st InvariantStatus) string {
		if st.Passed {
			return fmt.Sprintf("PASS (%d checks, 0 violations)", st.Checks)
		}
		return fmt.Sprintf("FAIL (%d checks, %d violations)", st.Checks, st.Violations)
	}

	fmt.Fprintf(&b, "Gabbro Raft Simulator v%s [Mode: %s | Nodes: %d | Seed: %d]\n",
		r.Version, r.Mode, r.Config.Nodes, r.Config.Seed)
	fmt.Fprintf(&b, "Chaos Config: drop=%.1f%% reorder=%.1f%% dup=%.1f%% jitter=%d skew=%.2f snapshot_threshold=%d\n",
		r.Config.DropRate*100, r.Config.ReorderRate*100, r.Config.DuplicateRate*100,
		r.Config.MaxDelayTicks, r.Config.ClockSkew, r.Config.SnapshotThreshold)

	if r.LeaderID >= 0 {
		fmt.Fprintf(&b, "Final Leader: Node %d (Term: %d)\n", r.LeaderID, r.LeaderTerm)
	} else {
		fmt.Fprintf(&b, "Final Leader: none\n")
	}

	fmt.Fprintf(&b, "\n=== Consensus Invariant Proof Certificate (%s) ===\n", r.Invariants.AuditMode)
	fmt.Fprintf(&b, "Election Safety (§5.2):      %s\n", statusStr(r.Invariants.ElectionSafety))
	fmt.Fprintf(&b, "Leader Append-Only (§5.3):   %s\n", statusStr(r.Invariants.LeaderAppendOnly))
	fmt.Fprintf(&b, "Log Matching (§5.3):         %s\n", statusStr(r.Invariants.LogMatching))
	fmt.Fprintf(&b, "Leader Completeness (§5.4):  %s\n", statusStr(r.Invariants.LeaderCompleteness))
	fmt.Fprintf(&b, "State Machine Safety (§5.4): %s\n", statusStr(r.Invariants.StateMachineSafety))
	fmt.Fprintf(&b, "Audit Coverage:              %d audits | %d elections | %d terms | %d committed entries\n",
		r.Invariants.ChecksExecuted, r.Invariants.ElectionsObserved, r.Invariants.TermsObserved, r.Invariants.CommittedEntriesVerified)

	fmt.Fprintf(&b, "\n=== Simulation Telemetry ===\n")
	fmt.Fprintf(&b, "Virtual Simulation Ticks:    %d ticks\n", r.VirtualTicks)
	fmt.Fprintf(&b, "Proposed / Committed Ops:    %d / %d (%.0f ops/sec)\n",
		r.Throughput.ProposedOps, r.Throughput.CommittedOps, r.Throughput.OpsPerSecond)
	if r.Latency.Samples > 0 {
		fmt.Fprintf(&b, "Commit Latency (ticks):      min=%d p50=%d p95=%d p99=%d max=%d mean=%.2f\n",
			r.Latency.Min, r.Latency.P50, r.Latency.P95, r.Latency.P99, r.Latency.Max, r.Latency.Mean)
	}
	fmt.Fprintf(&b, "RPC Packets Delivered:       %d messages (%.0f rpc/sec)\n",
		r.Network.Delivered, r.Throughput.RPCPerSecond)
	fmt.Fprintf(&b, "Chaos Packets Dropped:       %d total (random=%d, partition=%d, effective=%.2f%%)\n",
		r.Network.DroppedTotal, r.Network.DroppedRandom, r.Network.DroppedPartition, r.Network.EffectiveDropRate*100)
	fmt.Fprintf(&b, "Reorder / Duplicate Faults:  reordered=%d (out_of_order=%d), duplicated=%d\n",
		r.Network.ReorderedInjected, r.Network.OutOfOrderObserved, r.Network.Duplicated)
	fmt.Fprintf(&b, "Snapshots & Compaction:      compactions=%d, sent=%d, installed=%d\n",
		r.Snapshots.Compactions, r.Snapshots.SnapshotsSent, r.Snapshots.SnapshotsInstalled)

	if len(r.Faults) > 0 {
		fmt.Fprintf(&b, "\n=== Fault Injection Timeline (%d events) ===\n", len(r.Faults))
		for _, f := range r.Faults {
			fmt.Fprintf(&b, "  [tick %6d] %-20s %s\n", f.Tick, f.Type, f.Description)
		}
	}

	if r.Converged {
		fmt.Fprintf(&b, "\nLog Convergence:             yes, every running node holds the leader's log\n")
	} else {
		fmt.Fprintf(&b, "\nLog Convergence:             no, some running nodes lack entries of the leader or there is no leader\n")
	}
	fmt.Fprintf(&b, "\nPhysical Execution Duration: %.3fms (deterministic replayable)\n", r.DurationMs)
	if !r.Passed {
		fmt.Fprintf(&b, "RESULT: FAIL (%s)\n", r.Failure)
	} else {
		fmt.Fprintf(&b, "RESULT: PASS\n")
	}

	return b.String()
}

func waitForLeader(sim *Simulator, maxTicks uint64) bool {
	deadline := sim.CurrentTick + maxTicks
	for sim.CurrentTick < deadline {
		if sim.GetLeader() != nil {
			return true
		}
		sim.RunFor(20)
	}
	return sim.GetLeader() != nil
}

// converged reports whether there is a leader and every running node ends with
// the same log entry as it. By Log Matching their logs are then the same.
func (s *Simulator) converged() bool {
	leader := s.GetLeader()
	if leader == nil {
		return false
	}
	want := leader.Status()
	for _, id := range s.nodeIDs() {
		v := s.Nodes[id].Status()
		if !v.IsDead && (v.LastLogIndex != want.LastLogIndex || v.LastLogTerm != want.LastLogTerm) {
			return false
		}
	}
	return true
}

// runUntilTrue advances in small steps until done holds or maxTicks have passed.
func runUntilTrue(sim *Simulator, maxTicks uint64, done func() bool) bool {
	deadline := sim.CurrentTick + maxTicks
	for !done() {
		if sim.CurrentTick >= deadline {
			return false
		}
		sim.RunFor(20)
	}
	return true
}

// RunScenario dispatches to the requested simulation, partition, or benchmark scenario.
func RunScenario(version string, cfg ScenarioConfig) (SimulationReport, error) {
	if err := cfg.Validate(); err != nil {
		return SimulationReport{}, err
	}
	switch cfg.Mode {
	case "simulate":
		return RunSimulate(version, cfg)
	case "partition":
		return RunPartitionScenario(version, cfg)
	case "benchmark":
		return RunBenchmark(version, cfg)
	default:
		return SimulationReport{}, fmt.Errorf("unsupported mode %q", cfg.Mode)
	}
}

// RunSimulate executes a seeded discrete-event chaos simulation with virtual timers and continuous invariant auditing.
func RunSimulate(version string, cfg ScenarioConfig) (SimulationReport, error) {
	if err := cfg.Validate(); err != nil {
		return SimulationReport{}, err
	}
	start := time.Now()

	sim := New(cfg.Nodes, cfg.Seed)
	sim.DropRate = cfg.DropRate
	if cfg.MaxDelayTicks == 0 {
		sim.MaxDelayTicks = 1
	} else {
		sim.MaxDelayTicks = cfg.MaxDelayTicks
	}
	sim.ReorderRate = cfg.ReorderRate
	if cfg.ReorderExtraTicks > 0 {
		sim.ReorderExtraTicks = cfg.ReorderExtraTicks
	}
	sim.DuplicateRate = cfg.DuplicateRate
	if cfg.SnapshotThreshold > 0 {
		sim.SetSnapshotThreshold(cfg.SnapshotThreshold)
	}
	if cfg.ClockSkew > 0 {
		sim.RandomizeClockSkew(cfg.ClockSkew)
	}

	sim.EnableTimers(DefaultTimerConfig())

	// Bootstrap leader election via virtual timers
	if !waitForLeader(sim, 1000) {
		sim.Nodes[0].StartElection()
		sim.RunFor(200)
	}
	if sim.GetLeader() == nil {
		elapsed := time.Since(start)
		err := fmt.Errorf("initial leader election failed to achieve quorum")
		return sim.BuildReport(version, cfg, elapsed, err), err
	}

	// Schedule optional deterministic faults along the simulation timeline
	var lastFaultTick uint64
	if cfg.AsymmetricPartition && cfg.Nodes >= 3 {
		leader := sim.GetLeader()
		isolated := []int{leader.ID}
		others := make([]int, 0, cfg.Nodes-1)
		for i := 0; i < cfg.Nodes; i++ {
			if i != leader.ID {
				others = append(others, i)
			}
		}
		tSplit := sim.CurrentTick + 80
		tHeal := tSplit + 140
		sim.ScheduleFault(tSplit, ScheduledFault{
			Type:        FaultAsymmetricPartition,
			GroupA:      isolated,
			GroupB:      others,
			Description: fmt.Sprintf("asymmetric drop from leader %v -> %v", isolated, others),
		})
		sim.ScheduleFault(tHeal, ScheduledFault{
			Type:        FaultHeal,
			Description: "healed asymmetric partition",
		})
		lastFaultTick = tHeal
	}

	if cfg.CrashNode && cfg.Nodes >= 3 {
		victim := cfg.Nodes - 1
		if leader := sim.GetLeader(); leader != nil && leader.ID == victim {
			victim = (victim + 1) % cfg.Nodes
		}
		tCrash := sim.CurrentTick + 120
		tRecover := tCrash + 180
		sim.ScheduleFault(tCrash, ScheduledFault{
			Type:        FaultCrashNode,
			NodeID:      victim,
			Description: fmt.Sprintf("crashed follower node %d", victim),
		})
		sim.ScheduleFault(tRecover, ScheduledFault{
			Type:        FaultRecoverNode,
			NodeID:      victim,
			Description: fmt.Sprintf("recovered follower node %d for catch-up", victim),
		})
		if tRecover > lastFaultTick {
			lastFaultTick = tRecover
		}
	}

	// Propose commands interleaved with virtual clock progression
	batchSize := 5
	if cfg.Ops > 1000 {
		batchSize = 20
	}
	for i := 1; i <= cfg.Ops; i++ {
		if sim.GetLeader() == nil {
			if !waitForLeader(sim, 1000) {
				break
			}
		}
		cmd := fmt.Sprintf("TX_PAYLOAD_%05d", i)
		if _, _, ok := sim.ProposeOnLeader(cmd); !ok {
			sim.RunFor(25)
			_, _, _ = sim.ProposeOnLeader(cmd)
		}
		if i%batchSize == 0 {
			sim.RunFor(12)
		}
	}

	// Ensure all scheduled faults have executed and healed, then allow cluster convergence
	if lastFaultTick > sim.CurrentTick {
		sim.RunUntil(lastFaultTick + 250)
	} else {
		sim.RunFor(250)
	}

	// Extra convergence ticks under elevated drop/reorder rates
	if cfg.DropRate > 0.1 || cfg.ReorderRate > 0.1 {
		sim.RunFor(250)
	}

	elapsed := time.Since(start)
	invErr := sim.VerifyInvariants()
	consErr := sim.CheckLogConsistency()
	finalErr := invErr
	if finalErr == nil {
		finalErr = consErr
	}

	return sim.BuildReport(version, cfg, elapsed, finalErr), finalErr
}

// RunPartitionScenario executes a multi-phase symmetric and asymmetric partition failover verification.
func RunPartitionScenario(version string, cfg ScenarioConfig) (SimulationReport, error) {
	if err := cfg.Validate(); err != nil {
		return SimulationReport{}, err
	}
	start := time.Now()

	sim := New(cfg.Nodes, cfg.Seed)
	sim.DropRate = cfg.DropRate
	if cfg.MaxDelayTicks == 0 {
		sim.MaxDelayTicks = 2
	} else {
		sim.MaxDelayTicks = cfg.MaxDelayTicks
	}
	sim.ReorderRate = cfg.ReorderRate
	if cfg.ReorderExtraTicks > 0 {
		sim.ReorderExtraTicks = cfg.ReorderExtraTicks
	}
	sim.DuplicateRate = cfg.DuplicateRate
	if cfg.SnapshotThreshold > 0 {
		sim.SetSnapshotThreshold(cfg.SnapshotThreshold)
	}
	if cfg.ClockSkew > 0 {
		sim.RandomizeClockSkew(cfg.ClockSkew)
	}
	sim.EnableTimers(DefaultTimerConfig())

	if !waitForLeader(sim, 1000) {
		err := fmt.Errorf("partition scenario: initial leader election failed")
		return sim.BuildReport(version, cfg, time.Since(start), err), err
	}

	phase1Ops := cfg.Ops / 4
	phase2Ops := cfg.Ops / 3
	if phase2Ops == 0 && cfg.Ops > 0 {
		phase2Ops = 1 // without a commit of the majority the minority's entries may win
	}
	phase3Ops := cfg.Ops - phase1Ops - phase2Ops
	opSeq := 0

	// Phase 1: Warmup commits across healthy cluster
	for i := 0; i < phase1Ops; i++ {
		opSeq++
		sim.ProposeOnLeader(fmt.Sprintf("PHASE1_TX_%05d", opSeq))
		if i%5 == 0 {
			sim.RunFor(8)
		}
	}
	sim.RunFor(80)

	// Phase 2: Bidirectional split isolating current leader in minority
	waitForLeader(sim, 1000)
	oldLeader := sim.GetLeader()
	if oldLeader == nil {
		err := fmt.Errorf("partition scenario: no leader before bidirectional split")
		return sim.BuildReport(version, cfg, time.Since(start), err), err
	}
	minoritySize := (cfg.Nodes - 1) / 2
	minority := []int{oldLeader.ID}
	majority := make([]int, 0, cfg.Nodes-minoritySize)
	for id := 0; id < cfg.Nodes; id++ {
		if id == oldLeader.ID {
			continue
		}
		if len(minority) < minoritySize {
			minority = append(minority, id)
		} else {
			majority = append(majority, id)
		}
	}

	sim.SetPartition(minority, majority)
	sim.FaultLog = append(sim.FaultLog, FaultEventRecord{
		Tick:        sim.CurrentTick,
		Type:        string(FaultPartition),
		Description: fmt.Sprintf("bidirectional split: minority %v <-> majority %v", minority, majority),
	})

	// Minority leader proposes entries that MUST NOT commit
	minorityOps := []string{"MINORITY_UNCOMMITTED_1", "MINORITY_UNCOMMITTED_2"}
	for _, op := range minorityOps {
		oldLeader.Propose(op)
	}
	oldTerm := oldLeader.Status().CurrentTerm

	// Wait for majority partition to elect a new higher-term leader
	if !runUntilTrue(sim, 1000, func() bool {
		cand := sim.GetLeaderForGroup(majority)
		return cand != nil && cand.Status().CurrentTerm > oldTerm
	}) {
		err := fmt.Errorf("partition scenario: majority %v failed to elect leader", majority)
		return sim.BuildReport(version, cfg, time.Since(start), err), err
	}

	// Commit phase 2 ops exclusively in majority
	for i := 0; i < phase2Ops; i++ {
		opSeq++
		majL := sim.GetLeaderForGroup(majority)
		if majL == nil {
			sim.RunFor(40)
			majL = sim.GetLeaderForGroup(majority)
		}
		if majL != nil {
			majTerm := majL.StateSnapshot().CurrentTerm
			idx, ok := majL.Propose(fmt.Sprintf("PHASE2_MAJ_TX_%05d", opSeq))
			if ok {
				sim.proposedOps++
				ek := entryKey{index: idx, term: majTerm}
				if _, exists := sim.proposedAtTick[ek]; !exists {
					sim.proposedAtTick[ek] = sim.CurrentTick
				}
			}
		}
		if i%5 == 0 {
			sim.RunFor(8)
		}
	}
	sim.RunFor(120)
	minorityCommitted := func() error {
		for _, op := range minorityOps {
			if idx, ok := sim.Oracle.committedIndexOf(op); ok {
				return fmt.Errorf("partition scenario: %s, proposed to the minority leader, was committed at index %d", op, idx)
			}
		}
		return nil
	}
	if err := minorityCommitted(); err != nil {
		return sim.BuildReport(version, cfg, time.Since(start), err), err
	}

	// Phase 3: Heal bidirectional split and converge
	sim.ClearPartitions()
	sim.FaultLog = append(sim.FaultLog, FaultEventRecord{
		Tick:        sim.CurrentTick,
		Type:        string(FaultHeal),
		Description: "healed bidirectional partition",
	})
	sim.RunFor(160)

	// Phase 4: Asymmetric partition blocking current leader outbound traffic to majority peers
	if !waitForLeader(sim, 1000) {
		err := fmt.Errorf("partition scenario: no leader before asymmetric partition")
		return sim.BuildReport(version, cfg, time.Since(start), err), err
	}
	curLeader := sim.GetLeader()
	cutTerm := curLeader.Status().CurrentTerm
	peers := make([]int, 0, cfg.Nodes-1)
	for id := 0; id < cfg.Nodes; id++ {
		if id != curLeader.ID {
			peers = append(peers, id)
		}
	}
	sim.SetAsymmetricPartition([]int{curLeader.ID}, peers)
	sim.FaultLog = append(sim.FaultLog, FaultEventRecord{
		Tick:        sim.CurrentTick,
		Type:        string(FaultAsymmetricPartition),
		Description: fmt.Sprintf("asymmetric drop %v -x-> %v (inbound replies still allowed)", []int{curLeader.ID}, peers),
	})
	sim.RunFor(160)
	if !runUntilTrue(sim, 1000, func() bool {
		l := sim.GetLeader()
		return l != nil && l.ID != curLeader.ID && l.Status().CurrentTerm > cutTerm
	}) {
		err := fmt.Errorf("partition scenario: no node took over from leader %d, whose outbound traffic is blocked", curLeader.ID)
		return sim.BuildReport(version, cfg, time.Since(start), err), err
	}

	// Propose phase 3 ops on whichever leader holds quorum
	for i := 0; i < phase3Ops; i++ {
		if sim.GetLeader() == nil {
			waitForLeader(sim, 500)
		}
		opSeq++
		sim.ProposeOnLeader(fmt.Sprintf("PHASE3_ASYM_TX_%05d", opSeq))
		if i%5 == 0 {
			sim.RunFor(8)
		}
	}
	sim.RunFor(80)

	// Heal asymmetric partition
	sim.ClearPartitions()
	sim.FaultLog = append(sim.FaultLog, FaultEventRecord{
		Tick:        sim.CurrentTick,
		Type:        string(FaultHeal),
		Description: "healed asymmetric partition",
	})
	sim.RunFor(200)
	converged := runUntilTrue(sim, 5000, sim.converged)

	elapsed := time.Since(start)
	finalErr := sim.VerifyInvariants()
	if finalErr == nil {
		finalErr = sim.CheckLogConsistency()
	}
	if finalErr == nil {
		finalErr = minorityCommitted()
	}
	if finalErr == nil && !converged {
		finalErr = fmt.Errorf("partition scenario: logs did not converge within 5000 ticks after the network healed")
	}

	return sim.BuildReport(version, cfg, elapsed, finalErr), finalErr
}

// RunBenchmark executes a zero-chaos high-throughput in-memory replication benchmark with post-run formal audit.
func RunBenchmark(version string, cfg ScenarioConfig) (SimulationReport, error) {
	if err := cfg.Validate(); err != nil {
		return SimulationReport{}, err
	}

	benchCfg := cfg
	benchCfg.DropRate = 0
	benchCfg.ReorderRate = 0
	benchCfg.DuplicateRate = 0
	benchCfg.MaxDelayTicks = 1
	benchCfg.ClockSkew = 0
	benchCfg.AsymmetricPartition = false
	benchCfg.CrashNode = false

	sim := New(benchCfg.Nodes, benchCfg.Seed)
	sim.DropRate = 0
	sim.MaxDelayTicks = 1
	sim.AuditEveryStep = false
	sim.Oracle.SetAuditMode("post_run")
	if benchCfg.SnapshotThreshold > 0 {
		sim.SetSnapshotThreshold(benchCfg.SnapshotThreshold)
	}

	// Fast initial election
	sim.Nodes[0].StartElection()
	sim.RunUntil(20)

	leader := sim.GetLeader()
	if leader == nil {
		err := fmt.Errorf("benchmark: initial leader election failed")
		return sim.BuildReport(version, benchCfg, 0, err), err
	}

	// Measure raw replication throughput (1 virtual RTT per committed batch)
	start := time.Now()
	for i := 1; i <= benchCfg.Ops; i++ {
		sim.ProposeOnLeader(fmt.Sprintf("BENCH_OP_%06d", i))
		sim.RunFor(2)
	}
	// Drain all remaining replication & commit propagation messages
	leader.BroadcastHeartbeats()
	sim.RunFor(20)
	elapsed := time.Since(start)

	invErr := sim.VerifyInvariants()
	consErr := sim.CheckLogConsistency()
	finalErr := invErr
	if finalErr == nil {
		finalErr = consErr
	}

	return sim.BuildReport(version, benchCfg, elapsed, finalErr), finalErr
}
