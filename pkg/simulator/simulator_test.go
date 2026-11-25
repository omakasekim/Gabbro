package simulator

import (
	"bytes"
	"fmt"
	"sync"
	"testing"

	"github.com/omakasekim/Gabbro/pkg/raft"
)

func TestLeaderElection(t *testing.T) {
	sim := New(5, 42)

	// Node 0 starts election
	sim.Nodes[0].StartElection()

	// Run simulation until queue drains or 50 ticks
	sim.RunUntil(50)

	leader := sim.GetLeader()
	if leader == nil {
		t.Fatalf("expected a leader to be elected")
	}
	if leader.ID != 0 {
		t.Fatalf("expected node 0 to be elected, got node %d", leader.ID)
	}
	if leader.Role != raft.Leader {
		t.Fatalf("expected role Leader, got %v", leader.Role)
	}
	if err := sim.VerifyInvariants(); err != nil {
		t.Fatalf("invariants failed: %v", err)
	}
}

func TestLogReplication(t *testing.T) {
	sim := New(5, 1337)
	sim.Nodes[0].StartElection()
	sim.RunUntil(50)

	leader := sim.GetLeader()
	if leader == nil {
		t.Fatalf("no leader elected")
	}

	// Propose 3 commands
	cmds := []string{"SET x=10", "SET y=20", "SET z=30"}
	for _, cmd := range cmds {
		idx, ok := leader.Propose(cmd)
		if !ok {
			t.Fatalf("failed to propose %s", cmd)
		}
		if idx == 0 {
			t.Fatalf("invalid log index")
		}
	}

	// Run ticks to replicate
	sim.RunUntil(150)

	// Check that majority committed
	for id, n := range sim.Nodes {
		if n.CommitIndex < 3 {
			t.Errorf("node %d commit index %d < 3", id, n.CommitIndex)
		}
	}

	if err := sim.CheckLogConsistency(); err != nil {
		t.Fatalf("log consistency failed: %v", err)
	}
	if err := sim.VerifyInvariants(); err != nil {
		t.Fatalf("invariants failed: %v", err)
	}
}

func TestNetworkPartitionAndHeal(t *testing.T) {
	sim := New(5, 9999)
	sim.Nodes[0].StartElection()
	sim.RunUntil(50)

	if sim.GetLeader() == nil {
		t.Fatalf("initial leader election failed")
	}

	// Partition: {0, 1} vs {2, 3, 4}
	sim.SetPartition([]int{0, 1}, []int{2, 3, 4})

	// Leader 0 (in minority {0, 1}) attempts to propose command
	sim.Nodes[0].Propose("UNCOMMITTED_IN_MINORITY")
	sim.RunUntil(100)

	// Majority {2, 3, 4} starts election
	sim.Nodes[2].StartElection()
	sim.RunUntil(150)

	newLeader := sim.GetLeader()
	if newLeader == nil || (newLeader.ID != 2 && newLeader.ID != 3 && newLeader.ID != 4) {
		t.Fatalf("expected majority group {2, 3, 4} to elect a new leader, got %+v", newLeader)
	}

	// Propose on new leader in majority
	newLeader.Propose("COMMITTED_IN_MAJORITY")
	sim.RunUntil(200)

	if newLeader.CommitIndex < 1 {
		t.Fatalf("expected majority leader to commit")
	}

	// Heal partition
	sim.ClearPartitions()

	// Trigger heartbeat to sync logs
	newLeader.BroadcastHeartbeats()
	sim.RunUntil(300)

	if err := sim.CheckLogConsistency(); err != nil {
		t.Fatalf("post-heal log divergence: %v", err)
	}
	if err := sim.VerifyInvariants(); err != nil {
		t.Fatalf("invariants failed: %v", err)
	}
}

func TestChaosDropAndJitter(t *testing.T) {
	sim := New(5, 777)
	sim.DropRate = 0.10   // 10% packet drop
	sim.MaxDelayTicks = 4 // Random 1..4 tick latency

	sim.Nodes[0].StartElection()
	sim.RunUntil(50)

	leader := sim.GetLeader()
	if leader == nil {
		// Retry election if dropped
		sim.Nodes[1].StartElection()
		sim.RunUntil(100)
		leader = sim.GetLeader()
	}

	if leader != nil {
		for i := 0; i < 10; i++ {
			leader.Propose(fmt.Sprintf("CHAOS_OP_%d", i))
		}
		// Periodic heartbeats during chaos
		for tick := uint64(0); tick < 300; tick += 20 {
			leader.BroadcastHeartbeats()
			sim.RunUntil(sim.CurrentTick + 20)
		}

		if err := sim.CheckLogConsistency(); err != nil {
			t.Fatalf("chaos divergence: %v", err)
		}
		if err := sim.VerifyInvariants(); err != nil {
			t.Fatalf("chaos invariants failed: %v", err)
		}
	}
}

func TestAsymmetricPartitionFailoverAndHeal(t *testing.T) {
	sim := New(5, 2026)
	sim.MaxDelayTicks = 3
	sim.EnableTimers(DefaultTimerConfig())

	if !waitForLeader(sim, 300) {
		t.Fatalf("initial leader election failed")
	}
	initialLeader := sim.GetLeader()
	initialTerm := initialLeader.StateSnapshot().CurrentTerm

	for i := 0; i < 10; i++ {
		sim.ProposeOnLeader(fmt.Sprintf("PRE_ASYM_%d", i))
		sim.RunFor(6)
	}

	// Direction 1: Block outbound traffic from leader -> all peers (inbound remains open)
	others := make([]int, 0, 4)
	for id := 0; id < 5; id++ {
		if id != initialLeader.ID {
			others = append(others, id)
		}
	}
	sim.SetAsymmetricPartition([]int{initialLeader.ID}, others)

	// Wait for peers to time out and elect a new leader in a higher term
	sim.RunFor(200)
	newLeader := sim.GetLeader()
	if newLeader == nil || newLeader.ID == initialLeader.ID || newLeader.StateSnapshot().CurrentTerm <= initialTerm {
		t.Fatalf("expected failover to a new higher-term leader under outbound asymmetric partition, got %+v", newLeader)
	}
	// Old leader should have stepped down because peers' higher-term RPCs could still reach it!
	if initialLeader.StateSnapshot().Role != raft.Follower {
		t.Fatalf("expected old leader %d to step down to Follower via inbound higher-term RPCs, got %v",
			initialLeader.ID, initialLeader.StateSnapshot().Role)
	}

	for i := 0; i < 15; i++ {
		sim.ProposeOnLeader(fmt.Sprintf("DURING_ASYM_%d", i))
		sim.RunFor(6)
	}

	// Heal and verify Direction 2: block peers -> current leader (leader heartbeats reach peers, ACKs dropped)
	sim.ClearPartitions()
	sim.RunFor(100)

	curLeader := sim.GetLeader()
	peers := make([]int, 0, 4)
	for id := 0; id < 5; id++ {
		if id != curLeader.ID {
			peers = append(peers, id)
		}
	}
	sim.SetAsymmetricPartition(peers, []int{curLeader.ID})
	sim.ProposeOnLeader("BLOCKED_ACK_OP")
	sim.RunFor(120)

	// Heal everything and verify full convergence + all 5 Raft invariants
	sim.ClearPartitions()
	sim.RunFor(200)

	if sim.TotalPartitionDropped == 0 {
		t.Fatalf("expected asymmetric partition to drop packets")
	}
	if err := sim.VerifyInvariants(); err != nil {
		t.Fatalf("invariant violation under asymmetric partitions: %v", err)
	}
	if err := sim.CheckLogConsistency(); err != nil {
		t.Fatalf("log consistency failed after asymmetric heal: %v", err)
	}
}

func TestClockSkewAndVirtualTimers(t *testing.T) {
	sim := New(5, 8080)
	sim.DropRate = 0.05
	sim.MaxDelayTicks = 3
	// Assign skewed clocks: node 0 slow (0.55x), nodes 3 & 4 fast (1.5x)
	sim.SetClockSkew(0, 0.55)
	sim.SetClockSkew(1, 0.90)
	sim.SetClockSkew(2, 1.00)
	sim.SetClockSkew(3, 1.45)
	sim.SetClockSkew(4, 1.55)
	sim.EnableTimers(DefaultTimerConfig())

	if !waitForLeader(sim, 300) {
		t.Fatalf("failed to elect leader under clock skew")
	}

	for i := 1; i <= 40; i++ {
		if sim.GetLeader() == nil {
			waitForLeader(sim, 200)
		}
		sim.ProposeOnLeader(fmt.Sprintf("SKEW_OP_%d", i))
		sim.RunFor(8)
	}
	sim.RunFor(200)

	if err := sim.VerifyInvariants(); err != nil {
		t.Fatalf("clock skew invariant breach: %v", err)
	}
	if err := sim.CheckLogConsistency(); err != nil {
		t.Fatalf("clock skew log divergence: %v", err)
	}
	leader := sim.GetLeader()
	if leader == nil || leader.StateSnapshot().CommitIndex < 30 {
		t.Fatalf("expected cluster to make commit progress under clock skew")
	}
}

func TestPacketReorderingAndDuplication(t *testing.T) {
	sim := New(5, 5150)
	sim.DropRate = 0.05
	sim.MaxDelayTicks = 4
	sim.ReorderRate = 0.35
	sim.ReorderExtraTicks = 15
	sim.DuplicateRate = 0.25
	sim.EnableTimers(DefaultTimerConfig())

	if !waitForLeader(sim, 400) {
		t.Fatalf("failed to elect leader under reorder/duplication chaos")
	}

	for i := 1; i <= 60; i++ {
		if sim.GetLeader() == nil {
			waitForLeader(sim, 300)
		}
		sim.ProposeOnLeader(fmt.Sprintf("REORDER_DUP_OP_%d", i))
		sim.RunFor(8)
	}
	sim.RunFor(300)

	if sim.TotalReordered == 0 || sim.TotalOutOfOrder == 0 {
		t.Fatalf("expected packet reordering events: reordered=%d out_of_order=%d", sim.TotalReordered, sim.TotalOutOfOrder)
	}
	if sim.TotalDuplicated == 0 {
		t.Fatalf("expected duplicated packets, got 0")
	}
	if err := sim.VerifyInvariants(); err != nil {
		t.Fatalf("reorder/dup invariant breach: %v", err)
	}
	if err := sim.CheckLogConsistency(); err != nil {
		t.Fatalf("reorder/dup log divergence: %v", err)
	}

	// All surviving nodes should converge to the exact same AppliedDigest
	views := sim.NodeViews()
	expectedDigest := views[0].AppliedDigest
	expectedApplied := views[0].LastApplied
	if expectedApplied < 40 {
		t.Fatalf("expected >=40 applied ops, got %d", expectedApplied)
	}
	for _, v := range views[1:] {
		if v.LastApplied == expectedApplied && v.AppliedDigest != expectedDigest {
			t.Fatalf("node %d applied digest %s != node 0 digest %s", v.ID, v.AppliedDigest, expectedDigest)
		}
	}
}

func TestLogCompactionAndInstallSnapshotCatchUp(t *testing.T) {
	sim := New(5, 31415)
	sim.MaxDelayTicks = 2
	sim.SetSnapshotThreshold(15)
	sim.EnableTimers(DefaultTimerConfig())

	if !waitForLeader(sim, 300) {
		t.Fatalf("initial leader election failed")
	}

	// Pick a non-leader follower to isolate across multiple log compactions
	leader := sim.GetLeader()
	laggingID := (leader.ID + 1) % 5
	others := make([]int, 0, 4)
	for id := 0; id < 5; id++ {
		if id != laggingID {
			others = append(others, id)
		}
	}

	sim.SetPartition([]int{laggingID}, others)

	// Commit 55 entries across the 4-node majority so multiple snapshots occur
	for i := 1; i <= 55; i++ {
		sim.ProposeOnLeader(fmt.Sprintf("SNAP_OP_%03d", i))
		sim.RunFor(5)
	}
	sim.RunFor(120)

	leaderView := sim.GetLeader().StateSnapshot()
	if leaderView.SnapshotIndex < 30 {
		t.Fatalf("expected leader to compact log >= 30, got SnapshotIndex=%d", leaderView.SnapshotIndex)
	}

	// Heal lagging node — leader must bring it up to date via InstallSnapshot RPC + trailing AppendEntries
	sim.ClearPartitions()
	sim.RunFor(200)

	lagView := sim.Nodes[laggingID].StateSnapshot()
	if lagView.SnapshotsInstalled == 0 {
		t.Fatalf("expected lagging node %d to install at least one snapshot, got 0", laggingID)
	}
	if lagView.LastApplied != leaderView.LastApplied {
		t.Fatalf("lagging node %d did not catch up: applied=%d leader=%d", laggingID, lagView.LastApplied, leaderView.LastApplied)
	}
	if lagView.AppliedDigest != leaderView.AppliedDigest {
		t.Fatalf("lagging node %d state digest %s != leader %s after InstallSnapshot",
			laggingID, lagView.AppliedDigest, leaderView.AppliedDigest)
	}
	if err := sim.VerifyInvariants(); err != nil {
		t.Fatalf("snapshot catch-up invariant violation: %v", err)
	}
	if err := sim.CheckLogConsistency(); err != nil {
		t.Fatalf("snapshot catch-up consistency failure: %v", err)
	}
}

func TestNodeCrashAndRecoveryWithSnapshots(t *testing.T) {
	sim := New(5, 27182)
	sim.DropRate = 0.05
	sim.SetSnapshotThreshold(20)
	sim.EnableTimers(DefaultTimerConfig())

	if !waitForLeader(sim, 300) {
		t.Fatalf("initial election failed")
	}

	victim := (sim.GetLeader().ID + 2) % 5
	sim.ScheduleFault(sim.CurrentTick+40, ScheduledFault{
		Type:   FaultCrashNode,
		NodeID: victim,
	})
	sim.ScheduleFault(sim.CurrentTick+280, ScheduledFault{
		Type:   FaultRecoverNode,
		NodeID: victim,
	})

	for i := 1; i <= 60; i++ {
		if sim.GetLeader() == nil {
			waitForLeader(sim, 200)
		}
		sim.ProposeOnLeader(fmt.Sprintf("CRASH_TX_%03d", i))
		sim.RunFor(6)
	}
	sim.RunFor(300)

	victimView := sim.Nodes[victim].StateSnapshot()
	leaderView := sim.GetLeader().StateSnapshot()
	if victimView.IsDead {
		t.Fatalf("expected node %d to have recovered", victim)
	}
	if victimView.LastApplied != leaderView.LastApplied || victimView.AppliedDigest != leaderView.AppliedDigest {
		t.Fatalf("recovered node %d failed to converge: applied=%d/%d digest=%s/%s",
			victim, victimView.LastApplied, leaderView.LastApplied, victimView.AppliedDigest, leaderView.AppliedDigest)
	}
	if err := sim.VerifyInvariants(); err != nil {
		t.Fatalf("crash/recovery invariant violation: %v", err)
	}
}

func TestInvariantOracleDetectsAllFiveViolations(t *testing.T) {
	t.Run("ElectionSafety", func(t *testing.T) {
		oracle := NewInvariantOracle()
		views := []raft.NodeStateView{
			{ID: 0, Role: raft.Leader, CurrentTerm: 2, Log: []raft.LogEntry{{Index: 0, Term: 0}}},
			{ID: 1, Role: raft.Leader, CurrentTerm: 2, Log: []raft.LogEntry{{Index: 0, Term: 0}}},
		}
		if err := oracle.Audit(10, views, true); err == nil {
			t.Fatalf("expected election_safety violation")
		}
		rep := oracle.Report()
		if rep.Passed || rep.ElectionSafety.Passed || rep.ElectionSafety.Violations == 0 {
			t.Fatalf("expected election_safety failure in report: %+v", rep.ElectionSafety)
		}
	})

	t.Run("LeaderAppendOnly", func(t *testing.T) {
		oracle := NewInvariantOracle()
		v1 := []raft.NodeStateView{
			{
				ID: 0, Role: raft.Leader, CurrentTerm: 1, LastLogIndex: 2,
				Log: []raft.LogEntry{
					{Index: 0, Term: 0},
					{Index: 1, Term: 1, Command: "A"},
					{Index: 2, Term: 1, Command: "B"},
				},
			},
		}
		if err := oracle.Audit(1, v1, true); err != nil {
			t.Fatalf("unexpected error on initial valid leader log: %v", err)
		}
		// Maliciously overwrite entry 2 on the same leader in the same term
		v2 := []raft.NodeStateView{
			{
				ID: 0, Role: raft.Leader, CurrentTerm: 1, LastLogIndex: 2,
				Log: []raft.LogEntry{
					{Index: 0, Term: 0},
					{Index: 1, Term: 1, Command: "A"},
					{Index: 2, Term: 1, Command: "TAMPERED"},
				},
			},
		}
		if err := oracle.Audit(2, v2, true); err == nil {
			t.Fatalf("expected leader_append_only violation")
		}
		rep := oracle.Report()
		if rep.LeaderAppendOnly.Passed || rep.LeaderAppendOnly.Violations == 0 {
			t.Fatalf("expected leader_append_only failure in report: %+v", rep.LeaderAppendOnly)
		}
	})

	t.Run("LogMatching", func(t *testing.T) {
		oracle := NewInvariantOracle()
		views := []raft.NodeStateView{
			{
				ID: 0, Role: raft.Follower, CurrentTerm: 2, LastLogIndex: 2,
				Log: []raft.LogEntry{
					{Index: 0, Term: 0},
					{Index: 1, Term: 1, Command: "A"},
					{Index: 2, Term: 2, Command: "SAME"},
				},
			},
			{
				ID: 1, Role: raft.Follower, CurrentTerm: 2, LastLogIndex: 2,
				Log: []raft.LogEntry{
					{Index: 0, Term: 0},
					{Index: 1, Term: 1, Command: "DIVERGENT"},
					{Index: 2, Term: 2, Command: "SAME"},
				},
			},
		}
		if err := oracle.Audit(5, views, true); err == nil {
			t.Fatalf("expected log_matching violation")
		}
		rep := oracle.Report()
		if rep.LogMatching.Passed || rep.LogMatching.Violations == 0 {
			t.Fatalf("expected log_matching failure in report: %+v", rep.LogMatching)
		}
	})

	t.Run("LeaderCompleteness", func(t *testing.T) {
		oracle := NewInvariantOracle()
		// Term 1 leader commits entry 1
		v1 := []raft.NodeStateView{
			{
				ID: 0, Role: raft.Leader, CurrentTerm: 1, CommitIndex: 1, LastLogIndex: 1,
				Log: []raft.LogEntry{
					{Index: 0, Term: 0},
					{Index: 1, Term: 1, Command: "COMMITTED"},
				},
			},
		}
		if err := oracle.Audit(10, v1, true); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		// Term 2 leader elected WITHOUT the committed entry from term 1
		v2 := []raft.NodeStateView{
			{
				ID: 1, Role: raft.Leader, CurrentTerm: 2, CommitIndex: 0, LastLogIndex: 0,
				Log: []raft.LogEntry{{Index: 0, Term: 0}},
			},
		}
		if err := oracle.Audit(20, v2, true); err == nil {
			t.Fatalf("expected leader_completeness violation")
		}
		rep := oracle.Report()
		if rep.LeaderCompleteness.Passed || rep.LeaderCompleteness.Violations == 0 {
			t.Fatalf("expected leader_completeness failure in report: %+v", rep.LeaderCompleteness)
		}
	})

	t.Run("StateMachineSafety", func(t *testing.T) {
		oracle := NewInvariantOracle()
		oracle.RecordApply(10, 0, 1, raft.LogEntry{Index: 1, Term: 1, Command: "SET x=1"}, "digest_a")
		oracle.RecordApply(11, 1, 1, raft.LogEntry{Index: 1, Term: 1, Command: "SET x=2"}, "digest_b")
		if err := oracle.FirstError(); err == nil {
			t.Fatalf("expected state_machine_safety violation")
		}
		rep := oracle.Report()
		if rep.StateMachineSafety.Passed || rep.StateMachineSafety.Violations == 0 {
			t.Fatalf("expected state_machine_safety failure in report: %+v", rep.StateMachineSafety)
		}
	})
}

func TestDeterministicReplayByteIdentical(t *testing.T) {
	cfg := ScenarioConfig{
		Mode:                "simulate",
		Nodes:               5,
		Seed:                424242,
		Ops:                 120,
		DropRate:            0.10,
		MaxDelayTicks:       4,
		ReorderRate:         0.20,
		ReorderExtraTicks:   10,
		DuplicateRate:       0.10,
		ClockSkew:           0.25,
		SnapshotThreshold:   30,
		AsymmetricPartition: true,
		CrashNode:           true,
	}

	r1, err1 := RunScenario("0.2.0", cfg)
	if err1 != nil {
		t.Fatalf("first run failed: %v", err1)
	}
	r2, err2 := RunScenario("0.2.0", cfg)
	if err2 != nil {
		t.Fatalf("second run failed: %v", err2)
	}

	// Normalize physical wall-clock fields; every discrete-event counter, digest, latency, and audit check must match bit-for-bit.
	r1.DurationMs, r2.DurationMs = 0, 0
	r1.Throughput.OpsPerSecond, r2.Throughput.OpsPerSecond = 0, 0
	r1.Throughput.RPCPerSecond, r2.Throughput.RPCPerSecond = 0, 0

	j1, err := r1.FormatJSON()
	if err != nil {
		t.Fatalf("json encode 1 failed: %v", err)
	}
	j2, err := r2.FormatJSON()
	if err != nil {
		t.Fatalf("json encode 2 failed: %v", err)
	}
	if !bytes.Equal(j1, j2) {
		t.Fatalf("non-deterministic replay detected!\nRun 1:\n%s\nRun 2:\n%s", string(j1), string(j2))
	}
}

func TestMultiSeedChaosSweep(t *testing.T) {
	seeds := []int64{1, 7, 42, 101, 777, 1337, 4242, 9999, 31415, 65535}
	for _, seed := range seeds {
		cfg := ScenarioConfig{
			Mode:                "simulate",
			Nodes:               5,
			Seed:                seed,
			Ops:                 80,
			DropRate:            0.12,
			MaxDelayTicks:       4,
			ReorderRate:         0.15,
			ReorderExtraTicks:   10,
			DuplicateRate:       0.10,
			ClockSkew:           0.20,
			SnapshotThreshold:   25,
			AsymmetricPartition: true,
			CrashNode:           true,
		}
		rep, err := RunSimulate("0.2.0", cfg)
		if err != nil || !rep.Passed {
			t.Fatalf("seed %d failed chaos sweep: err=%v report.Passed=%v violations=%+v",
				seed, err, rep.Passed, rep.Invariants.Violations)
		}
	}
}

func TestPartitionScenarioAndBenchmarkModes(t *testing.T) {
	partCfg := ScenarioConfig{
		Mode:              "partition",
		Nodes:             5,
		Seed:              2025,
		Ops:               100,
		DropRate:          0.05,
		MaxDelayTicks:     3,
		ReorderRate:       0.10,
		DuplicateRate:     0.05,
		ClockSkew:         0.15,
		SnapshotThreshold: 25,
	}
	partRep, err := RunScenario("0.2.0", partCfg)
	if err != nil || !partRep.Passed {
		t.Fatalf("partition scenario failed: %v", err)
	}
	if len(partRep.Faults) < 4 {
		t.Fatalf("expected at least 4 fault events in partition mode, got %d", len(partRep.Faults))
	}

	benchCfg := ScenarioConfig{
		Mode:  "benchmark",
		Nodes: 5,
		Seed:  99,
		Ops:   250,
	}
	benchRep, err := RunScenario("0.2.0", benchCfg)
	if err != nil || !benchRep.Passed {
		t.Fatalf("benchmark scenario failed: %v", err)
	}
	if benchRep.Throughput.CommittedOps != 250 {
		t.Fatalf("expected 250 committed ops in benchmark, got %d", benchRep.Throughput.CommittedOps)
	}
	if benchRep.Network.DroppedTotal != 0 {
		t.Fatalf("expected 0 dropped packets in benchmark mode, got %d", benchRep.Network.DroppedTotal)
	}
}

func TestConcurrentSimulationReadRaceSafety(t *testing.T) {
	sim := New(5, 9001)
	sim.DropRate = 0.05
	sim.ReorderRate = 0.10
	sim.SetSnapshotThreshold(15)
	sim.EnableTimers(DefaultTimerConfig())

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				_ = sim.NodeViews()
				_ = sim.GetLeader()
				_ = sim.Oracle.Report()
			}
		}
	}()

	waitForLeader(sim, 300)
	for i := 0; i < 40; i++ {
		sim.ProposeOnLeader(fmt.Sprintf("RACE_OP_%d", i))
		sim.RunFor(6)
	}
	sim.RunFor(100)

	close(stop)
	wg.Wait()

	if err := sim.VerifyInvariants(); err != nil {
		t.Fatalf("invariants failed: %v", err)
	}
}
