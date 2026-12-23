package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/omakasekim/Gabbro/pkg/simulator"
)

const Version = "0.3.0"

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
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "Error: unexpected argument %q\n", fs.Arg(0))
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
		if err := writeFileAtomic(*outPath, output); err != nil {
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

// writeFileAtomic replaces a file through a temporary one in the same folder, so
// that a failed write leaves the old report as it was. Pipes and devices are
// written directly.
func writeFileAtomic(path string, data []byte) error {
	mode := os.FileMode(0o644)
	if fi, err := os.Stat(path); err == nil {
		if !fi.Mode().IsRegular() {
			return os.WriteFile(path, data, mode)
		}
		mode = fi.Mode().Perm()
	}
	if real, err := filepath.EvalSymlinks(path); err == nil {
		path = real
	}
	f, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".*")
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if err == nil {
		err = f.Chmod(mode)
	}
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(f.Name(), path)
	}
	if err != nil {
		_ = os.Remove(f.Name())
	}
	return err
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}
