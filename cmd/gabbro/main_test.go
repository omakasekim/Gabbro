package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/omakasekim/Gabbro/pkg/simulator"
)

func TestCLIVersion(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := run([]string{"--version"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("expected exit 0, got %d (stderr=%s)", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), Version) {
		t.Fatalf("expected version %s in output, got %q", Version, stdout.String())
	}
}

func TestCLISimulateTextAndJSON(t *testing.T) {
	var textOut, textErr bytes.Buffer
	code := run([]string{
		"--mode", "simulate",
		"--nodes", "5",
		"--ops", "60",
		"--drop-rate", "0.05",
		"--reorder-rate", "0.10",
		"--dup-rate", "0.05",
		"--clock-skew", "0.20",
		"--snapshot-threshold", "20",
		"--asymmetric-partition",
		"--crash-node",
		"--seed", "4242",
	}, &textOut, &textErr)
	if code != 0 {
		t.Fatalf("simulate text failed with code %d: stderr=%s", code, textErr.String())
	}
	for _, want := range []string{
		"Election Safety (§5.2):      PASS",
		"Leader Append-Only (§5.3):   PASS",
		"Log Matching (§5.3):         PASS",
		"Leader Completeness (§5.4):  PASS",
		"State Machine Safety (§5.4): PASS",
		"RESULT: PASS",
	} {
		if !strings.Contains(textOut.String(), want) {
			t.Fatalf("expected %q in text output:\n%s", want, textOut.String())
		}
	}

	var jsonOut, jsonErr bytes.Buffer
	code = run([]string{
		"--mode", "simulate",
		"--nodes", "5",
		"--ops", "60",
		"--drop-rate", "0.05",
		"--reorder-rate", "0.10",
		"--snapshot-threshold", "20",
		"--format", "json",
		"--seed", "4242",
	}, &jsonOut, &jsonErr)
	if code != 0 {
		t.Fatalf("simulate json failed with code %d: stderr=%s", code, jsonErr.String())
	}

	var rep simulator.SimulationReport
	if err := json.Unmarshal(jsonOut.Bytes(), &rep); err != nil {
		t.Fatalf("failed to parse JSON report: %v\nraw:\n%s", err, jsonOut.String())
	}
	if !rep.Passed || !rep.Invariants.Passed {
		t.Fatalf("expected passing JSON report, got Passed=%v Invariants=%+v", rep.Passed, rep.Invariants)
	}
	if len(rep.Cluster) != 5 {
		t.Fatalf("expected 5 cluster nodes in JSON report, got %d", len(rep.Cluster))
	}
	if rep.Invariants.ChecksExecuted == 0 {
		t.Fatalf("expected non-zero invariant audit checks")
	}
}

func TestCLIPartitionAndBenchmarkModesJSON(t *testing.T) {
	var partOut, partErr bytes.Buffer
	code := run([]string{
		"--mode", "partition",
		"--nodes", "5",
		"--ops", "80",
		"--snapshot-threshold", "25",
		"--format", "json",
		"--seed", "1337",
	}, &partOut, &partErr)
	if code != 0 {
		t.Fatalf("partition mode failed: code=%d stderr=%s", code, partErr.String())
	}

	var partRep simulator.SimulationReport
	if err := json.Unmarshal(partOut.Bytes(), &partRep); err != nil {
		t.Fatalf("partition JSON parse failed: %v", err)
	}
	if !partRep.Passed || len(partRep.Faults) < 4 {
		t.Fatalf("unexpected partition report: passed=%v faults=%d", partRep.Passed, len(partRep.Faults))
	}

	var benchOut, benchErr bytes.Buffer
	code = run([]string{
		"--mode", "benchmark",
		"--nodes", "5",
		"--ops", "150",
		"--format", "json",
		"--seed", "77",
	}, &benchOut, &benchErr)
	if code != 0 {
		t.Fatalf("benchmark mode failed: code=%d stderr=%s", code, benchErr.String())
	}

	var benchRep simulator.SimulationReport
	if err := json.Unmarshal(benchOut.Bytes(), &benchRep); err != nil {
		t.Fatalf("benchmark JSON parse failed: %v", err)
	}
	if !benchRep.Passed || benchRep.Throughput.CommittedOps != 150 || benchRep.Invariants.AuditMode != "post_run" {
		t.Fatalf("unexpected benchmark report: %+v", benchRep)
	}
}

func TestCLIOutFileAndValidationErrors(t *testing.T) {
	outFile := filepath.Join(t.TempDir(), "report.json")
	var stdout, stderr bytes.Buffer
	code := run([]string{
		"--mode", "simulate",
		"--nodes", "3",
		"--ops", "20",
		"--format", "json",
		"--out", outFile,
		"--seed", "123",
	}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("out file run failed: code=%d stderr=%s", code, stderr.String())
	}
	if stdout.Len() != 0 {
		t.Fatalf("expected empty stdout when --out is used, got %q", stdout.String())
	}
	data, err := os.ReadFile(outFile)
	if err != nil {
		t.Fatalf("failed to read output file: %v", err)
	}
	var rep simulator.SimulationReport
	if err := json.Unmarshal(data, &rep); err != nil || !rep.Passed {
		t.Fatalf("invalid report written to file: err=%v passed=%v", err, rep.Passed)
	}

	invalidCases := [][]string{
		{"--mode", "invalid"},
		{"--format", "yaml"},
		{"--nodes", "0"},
		{"--mode", "partition", "--nodes", "2"},
		{"--drop-rate", "1.5"},
		{"--clock-skew", "0.9"},
	}
	for _, args := range invalidCases {
		stdout.Reset()
		stderr.Reset()
		if got := run(args, &stdout, &stderr); got != 2 {
			t.Fatalf("args %v: expected exit 2, got %d", args, got)
		}
	}
}

func TestExitCodesAndOutputFile(t *testing.T) {
	var out, errOut bytes.Buffer
	for args, want := range map[string]int{
		"-h": 0, "extra": 2, "--drop-rate NaN": 2, "--jitter 18446744073709551615": 2, "--reorder-rate 1 --reorder-delay 18446744073709551615": 2,
	} {
		if got := run(strings.Fields(args), &out, &errOut); got != want {
			t.Errorf("%s: exit %d, want %d", args, got, want)
		}
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "r.json")
	for i := 0; i < 2; i++ {
		if code := run([]string{"--ops", "5", "--format", "json", "--out", path}, &out, &errOut); code != 0 {
			t.Fatal(errOut.String())
		}
	}
	if left, _ := os.ReadDir(dir); len(left) != 1 {
		t.Errorf("temporary files left: %v", left)
	}
	if code := run([]string{"--ops", "5", "--out", filepath.Join(dir, "missing", "r")}, &out, &errOut); code != 1 {
		t.Errorf("missing folder: exit %d, want 1", code)
	}
}
