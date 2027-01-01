package simulator

import (
	"encoding/json"
	"math"
	"strings"
	"testing"
)

// Node 2 is down and node 1 lacks an entry of leader 0, so only node 0 can win.
// Node 1 cannot hear it, stands for election and deposes it with a higher term.
func TestDeposedLeaderStandsForElectionAgain(t *testing.T) {
	for seed := int64(1); seed <= 20; seed++ {
		sim := New(3, seed)
		sim.CrashNode(2)
		sim.EnableTimers(DefaultTimerConfig())
		sim.Nodes[0].StartElection()
		if !runUntilTrue(sim, 25, func() bool { l := sim.GetLeader(); return l != nil && l.ID == 0 }) {
			continue
		}
		sim.SetAsymmetricPartition([]int{0}, []int{1})
		sim.ProposeOnLeader("only on node 0")
		term := sim.Nodes[0].Status().CurrentTerm
		if !runUntilTrue(sim, 500, func() bool { return sim.Nodes[0].Status().CurrentTerm > term }) {
			t.Fatalf("seed %d: leader was never deposed", seed)
		}
		sim.ClearPartitions()
		if !waitForLeader(sim, 5000) {
			t.Fatalf("seed %d: no leader 5000 ticks after the network healed", seed)
		}
		if err := sim.VerifyInvariants(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestConfigBounds(t *testing.T) {
	ok := ScenarioConfig{Mode: "simulate", Nodes: 3, Ops: 1, MaxDelayTicks: 4}
	if err := ok.Validate(); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*ScenarioConfig){
		"NaN drop":            func(c *ScenarioConfig) { c.DropRate = math.NaN() },
		"NaN reorder":         func(c *ScenarioConfig) { c.ReorderRate = math.NaN() },
		"NaN duplicate":       func(c *ScenarioConfig) { c.DuplicateRate = math.NaN() },
		"NaN skew":            func(c *ScenarioConfig) { c.ClockSkew = math.NaN() },
		"jitter overflow":     func(c *ScenarioConfig) { c.MaxDelayTicks = math.MaxUint64 },
		"reorder overflow":    func(c *ScenarioConfig) { c.ReorderExtraTicks = math.MaxUint64 },
		"nodes":               func(c *ScenarioConfig) { c.Nodes = 1 << 30 },
		"crash needs quorum":  func(c *ScenarioConfig) { c.Nodes, c.CrashNode = 2, true },
		"cut needs followers": func(c *ScenarioConfig) { c.Nodes, c.AsymmetricPartition = 1, true },
	} {
		c := ok
		change(&c)
		if c.Validate() == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestPartitionScenarioConvergesOverManySeeds(t *testing.T) {
	for seed := int64(0); seed < 60; seed++ {
		cfg := ScenarioConfig{Mode: "partition", Nodes: 3 + int(seed%3), Seed: seed, Ops: 40,
			DropRate: float64(seed%4) / 10, MaxDelayTicks: 4, SnapshotThreshold: uint64(seed % 11)}
		r, err := RunScenario("test", cfg)
		if err != nil || !r.Converged {
			t.Errorf("seed %d: converged %v, %v", seed, r.Converged, err)
		}
	}
}

func TestReportSaysWhenNodesLagBehind(t *testing.T) {
	sim := New(3, 1)
	sim.Nodes[0].StartElection()
	sim.RunFor(50)
	if !sim.converged() {
		t.Fatal("empty logs should count as converged")
	}
	sim.SetPartition([]int{0, 1}, []int{2})
	sim.ProposeOnLeader("x")
	sim.RunFor(50)
	r := sim.BuildReport("test", ScenarioConfig{Mode: "simulate", Nodes: 3}, 0, nil)
	if r.Converged || !r.Passed || !strings.Contains(r.FormatText(), "Log Convergence:             no") {
		t.Errorf("converged %v, passed %v", r.Converged, r.Passed)
	}
}

func TestReplayIsIdentical(t *testing.T) {
	for _, mode := range []string{"simulate", "partition", "benchmark"} {
		var first string
		for i := 0; i < 3; i++ {
			r, err := RunScenario("test", ScenarioConfig{Mode: mode, Nodes: 5, Seed: 4242, Ops: 120, DropRate: 0.1,
				MaxDelayTicks: 4, ReorderRate: 0.15, ReorderExtraTicks: 12, DuplicateRate: 0.05, ClockSkew: 0.25,
				SnapshotThreshold: 20, AsymmetricPartition: true, CrashNode: true})
			if err != nil {
				t.Fatal(err)
			}
			r.DurationMs, r.Throughput.OpsPerSecond, r.Throughput.RPCPerSecond = 0, 0, 0
			b, err := json.Marshal(r)
			if err != nil {
				t.Fatal(err)
			}
			if i == 0 {
				first = string(b)
			} else if string(b) != first {
				t.Errorf("%s: run %d differs", mode, i)
			}
		}
	}
}

// Nothing forbids the minority's entries to commit after the heal unless the
// majority committed something in the meantime, so a short run must do that too.
func TestPartitionScenarioWithFewOps(t *testing.T) {
	for ops := 0; ops <= 4; ops++ {
		for seed := int64(0); seed < 20; seed++ {
			r, err := RunScenario("test", ScenarioConfig{
				Mode: "partition", Nodes: 5, Seed: seed, Ops: ops, MaxDelayTicks: 4,
			})
			if err != nil || !r.Passed {
				t.Fatalf("%d ops, seed %d: %v", ops, seed, err)
			}
			if r.Throughput.ProposedOps != uint64(ops) {
				t.Fatalf("%d ops, seed %d: proposed %d", ops, seed, r.Throughput.ProposedOps)
			}
		}
	}
}
