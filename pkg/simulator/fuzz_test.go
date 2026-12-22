package simulator

import "testing"

// FuzzScenarioSafety drives random chaos configurations and requires that the
// five Raft safety invariants never fail. Liveness (convergence, leader
// election under heavy loss) is not asserted: a lossy enough network may
// legitimately stall the cluster.
func FuzzScenarioSafety(f *testing.F) {
	f.Add(int64(4242), uint8(5), uint8(0), uint8(10), uint8(15), uint8(5), uint8(25), uint8(40), true, true)
	f.Add(int64(1337), uint8(5), uint8(1), uint8(5), uint8(0), uint8(0), uint8(0), uint8(30), false, false)
	f.Add(int64(24), uint8(3), uint8(1), uint8(40), uint8(20), uint8(30), uint8(50), uint8(0), true, true)
	f.Fuzz(func(t *testing.T, seed int64, nodes, mode, drop, reorder, dup, skew, snap uint8, asym, crash bool) {
		modes := []string{"simulate", "partition", "benchmark"}
		cfg := ScenarioConfig{
			Mode:                modes[int(mode)%len(modes)],
			Nodes:               1 + int(nodes%7),
			Seed:                seed,
			Ops:                 40,
			DropRate:            float64(drop%50) / 100,
			MaxDelayTicks:       4,
			ReorderRate:         float64(reorder%50) / 100,
			ReorderExtraTicks:   12,
			DuplicateRate:       float64(dup%50) / 100,
			ClockSkew:           float64(skew%76) / 100,
			SnapshotThreshold:   uint64(snap % 50),
			AsymmetricPartition: asym,
			CrashNode:           crash,
		}
		if cfg.Validate() != nil {
			return
		}
		r, _ := RunScenario("fuzz", cfg)
		if len(r.Invariants.Violations) > 0 {
			t.Fatalf("safety violation for %+v: %+v", cfg, r.Invariants.Violations)
		}
	})
}
