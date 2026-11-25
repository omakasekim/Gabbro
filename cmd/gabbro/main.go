package main

import (
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/omakasekim/Gabbro/pkg/simulator"
)

const Version = "0.2.0"

func run(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("gabbro", flag.ContinueOnError)
	fs.SetOutput(stderr)

	mode := fs.String("mode", "simulate", "Execution mode: 'simulate', 'partition', or 'benchmark'")
	nodeCount := fs.Int("nodes", 5, "Number of Raft nodes in cluster (odd number recommended: 3, 5, 7)")
	seed := fs.Int64("seed", 1337, "64-bit PRNG seed for deterministic chaos replay")
	ops := fs.Int("ops", 200, "Number of state commands to propose and replicate")
	dropRate := fs.Float64("drop-rate", 0.05, "Packet drop probability (0.0 to 1.0)")
	maxJitter := fs.Uint("jitter", 4, "Maximum virtual tick latency delay")
	reorderRate := fs.Float64("reorder-rate", 0.0, "Packet reorder delay-spike probability (0.0 to 1.0)")
	reorderDelay := fs.Uint("reorder-delay", 12, "Maximum additional delay ticks for reordered packets")
	dupRate := fs.Float64("dup-rate", 0.0, "Packet duplication probability (0.0 to 1.0)")
	clockSkew := fs.Float64("clock-skew", 0.0, "Maximum per-node virtual clock skew ratio (0.0 to 0.75)")
	snapshotThreshold := fs.Uint64("snapshot-threshold", 0, "Auto-compact logs every N applied entries (0 disables)")
	asymPartition := fs.Bool("asymmetric-partition", false, "Inject a scheduled asymmetric partition during simulation")
	crashNode := fs.Bool("crash-node", false, "Inject a scheduled follower crash and recovery during simulation")
	format := fs.String("format", "text", "Output report format: 'text' or 'json'")
	outPath := fs.String("out", "", "Optional file path to write the simulation report (defaults to stdout)")
	showVersion := fs.Bool("version", false, "Print Gabbro version and exit")

	if err := fs.Parse(args); err != nil {
		return 2
	}

	if *showVersion {
		fmt.Fprintf(stdout, "Gabbro Discrete-Event Raft Engine & Seeded Chaos Simulator v%s\n", Version)
		return 0
	}

	if *format != "text" && *format != "json" {
		fmt.Fprintf(stderr, "Error: invalid format %q: expected 'text' or 'json'\n", *format)
		return 2
	}

	cfg := simulator.ScenarioConfig{
		Mode:                *mode,
		Nodes:               *nodeCount,
		Seed:                *seed,
		Ops:                 *ops,
		DropRate:            *dropRate,
		MaxDelayTicks:       uint64(*maxJitter),
		ReorderRate:         *reorderRate,
		ReorderExtraTicks:   uint64(*reorderDelay),
		DuplicateRate:       *dupRate,
		ClockSkew:           *clockSkew,
		SnapshotThreshold:   *snapshotThreshold,
		AsymmetricPartition: *asymPartition,
		CrashNode:           *crashNode,
	}

	if err := cfg.Validate(); err != nil {
		fmt.Fprintf(stderr, "Configuration Error: %v\n", err)
		return 2
	}

	report, simErr := simulator.RunScenario(Version, cfg)

	var output []byte
	if *format == "json" {
		encoded, err := report.FormatJSON()
		if err != nil {
			fmt.Fprintf(stderr, "Error encoding JSON report: %v\n", err)
			return 1
		}
		output = append(encoded, '\n')
	} else {
		output = []byte(report.FormatText())
	}

	if *outPath != "" {
		if err := os.WriteFile(*outPath, output, 0o644); err != nil {
			fmt.Fprintf(stderr, "Error writing report to %s: %v\n", *outPath, err)
			return 1
		}
	} else {
		if _, err := stdout.Write(output); err != nil {
			fmt.Fprintf(stderr, "Error writing output: %v\n", err)
			return 1
		}
	}

	if simErr != nil || !report.Passed {
		if simErr != nil {
			fmt.Fprintf(stderr, "Consensus Verification Failed: %v\n", simErr)
		}
		return 1
	}

	return 0
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}
