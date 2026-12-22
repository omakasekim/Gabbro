package simulator

import "testing"

func benchScenario(b *testing.B, cfg ScenarioConfig) {
	b.Helper()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		r, err := RunScenario("bench", cfg)
		if err != nil || !r.Passed {
			b.Fatalf("scenario failed: %v %s", err, r.Failure)
		}
	}
}

func BenchmarkSimulateChaos(b *testing.B) {
	benchScenario(b, ScenarioConfig{Mode: "simulate", Nodes: 5, Seed: 4242, Ops: 200, DropRate: 0.10,
		MaxDelayTicks: 4, ReorderRate: 0.15, ReorderExtraTicks: 12, DuplicateRate: 0.05, ClockSkew: 0.25,
		SnapshotThreshold: 40, AsymmetricPartition: true, CrashNode: true})
}

func BenchmarkPartition(b *testing.B) {
	benchScenario(b, ScenarioConfig{Mode: "partition", Nodes: 5, Seed: 1337, Ops: 150, DropRate: 0.05,
		MaxDelayTicks: 4, ReorderExtraTicks: 12, SnapshotThreshold: 30})
}

func BenchmarkThroughput(b *testing.B) {
	benchScenario(b, ScenarioConfig{Mode: "benchmark", Nodes: 5, Seed: 1337, Ops: 1000, MaxDelayTicks: 4, ReorderExtraTicks: 12})
}
