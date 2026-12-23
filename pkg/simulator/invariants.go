package simulator

import (
	"fmt"
	"sort"
	"sync"

	"github.com/omakasekim/Gabbro/pkg/raft"
)

// InvariantViolation captures a concrete breach of a Raft consensus safety property.
type InvariantViolation struct {
	Tick      uint64 `json:"tick"`
	Invariant string `json:"invariant"`
	Message   string `json:"message"`
}

// InvariantStatus summarizes check count and violations for one Raft safety property.
type InvariantStatus struct {
	Passed     bool   `json:"passed"`
	Checks     uint64 `json:"checks"`
	Violations uint64 `json:"violations"`
}

// InvariantReport is a structured proof/audit summary across all five Raft safety invariants.
type InvariantReport struct {
	Passed                   bool                 `json:"passed"`
	AuditMode                string               `json:"audit_mode"`
	ChecksExecuted           uint64               `json:"checks_executed"`
	ElectionsObserved        uint64               `json:"elections_observed"`
	TermsObserved            uint64               `json:"terms_observed"`
	CommittedEntriesVerified uint64               `json:"committed_entries_verified"`
	AppliedEntriesVerified   uint64               `json:"applied_entries_verified"`
	ElectionSafety           InvariantStatus      `json:"election_safety"`
	LeaderAppendOnly         InvariantStatus      `json:"leader_append_only"`
	LogMatching              InvariantStatus      `json:"log_matching"`
	LeaderCompleteness       InvariantStatus      `json:"leader_completeness"`
	StateMachineSafety       InvariantStatus      `json:"state_machine_safety"`
	Violations               []InvariantViolation `json:"violations"`
}

type leaderKey struct {
	Term     uint64
	LeaderID int
}

type leaderLogRecord struct {
	maxLastLogIndex  uint64
	maxSnapshotIndex uint64
	entries          map[uint64]raft.LogEntry
}

type committedRecord struct {
	Index           uint64
	Term            uint64
	Command         string
	CommittedInTerm uint64
}

type appliedRecord struct {
	Index     uint64
	Term      uint64
	Command   string
	Digest    string
	FirstNode int
}

type snapshotRecord struct {
	Index     uint64
	Term      uint64
	Digest    string
	FirstNode int
}

// InvariantOracle continuously verifies Raft Figure 3 safety properties:
// 1. Election Safety (§5.2)
// 2. Leader Append-Only (§5.3)
// 3. Log Matching (§5.3)
// 4. Leader Completeness (§5.4.1)
// 5. State Machine Safety (§5.4.3)
type InvariantOracle struct {
	mu sync.Mutex

	leadersPerTerm    map[uint64]int
	termsSeen         map[uint64]bool
	electionsObserved uint64

	leaderLogs      map[leaderKey]*leaderLogRecord
	committed       map[uint64]committedRecord
	committedOrder  []uint64 // keys of committed, ascending
	applied         map[uint64]appliedRecord
	snapshotDigests map[uint64]snapshotRecord
	appliedDigests  map[uint64]appliedRecord // LastApplied index -> expected digest

	lastScannedCommit map[int]uint64

	checksExecuted     uint64
	electionStatus     InvariantStatus
	appendOnlyStatus   InvariantStatus
	logMatchingStatus  InvariantStatus
	completenessStatus InvariantStatus
	stateMachineStatus InvariantStatus

	violations     []InvariantViolation
	seenViolations map[string]bool
	auditMode      string
}

func NewInvariantOracle() *InvariantOracle {
	return &InvariantOracle{
		leadersPerTerm:     make(map[uint64]int),
		termsSeen:          make(map[uint64]bool),
		leaderLogs:         make(map[leaderKey]*leaderLogRecord),
		committed:          make(map[uint64]committedRecord),
		applied:            make(map[uint64]appliedRecord),
		snapshotDigests:    make(map[uint64]snapshotRecord),
		appliedDigests:     make(map[uint64]appliedRecord),
		lastScannedCommit:  make(map[int]uint64),
		electionStatus:     InvariantStatus{Passed: true},
		appendOnlyStatus:   InvariantStatus{Passed: true},
		logMatchingStatus:  InvariantStatus{Passed: true},
		completenessStatus: InvariantStatus{Passed: true},
		stateMachineStatus: InvariantStatus{Passed: true},
		violations:         make([]InvariantViolation, 0),
		seenViolations:     make(map[string]bool),
		auditMode:          "per_step",
	}
}

func (o *InvariantOracle) SetAuditMode(mode string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.auditMode = mode
}

func (o *InvariantOracle) recordViolationLocked(tick uint64, invName, msg string) {
	key := invName + "|" + msg
	if o.seenViolations[key] {
		return
	}
	o.seenViolations[key] = true
	o.violations = append(o.violations, InvariantViolation{
		Tick:      tick,
		Invariant: invName,
		Message:   msg,
	})
	switch invName {
	case "election_safety":
		o.electionStatus.Passed = false
		o.electionStatus.Violations++
	case "leader_append_only":
		o.appendOnlyStatus.Passed = false
		o.appendOnlyStatus.Violations++
	case "log_matching":
		o.logMatchingStatus.Passed = false
		o.logMatchingStatus.Violations++
	case "leader_completeness":
		o.completenessStatus.Passed = false
		o.completenessStatus.Violations++
	case "state_machine_safety":
		o.stateMachineStatus.Passed = false
		o.stateMachineStatus.Violations++
	}
}

// RecordLeaderElection logs a new leader election event and checks Election Safety immediately.
func (o *InvariantOracle) RecordLeaderElection(tick uint64, nodeID int, term uint64) {
	o.mu.Lock()
	defer o.mu.Unlock()

	o.electionsObserved++
	if term > 0 {
		o.termsSeen[term] = true
	}
	o.electionStatus.Checks++
	if existing, ok := o.leadersPerTerm[term]; ok {
		if existing != nodeID {
			o.recordViolationLocked(tick, "election_safety",
				fmt.Sprintf("term %d elected both node %d and node %d", term, existing, nodeID))
		}
	} else {
		o.leadersPerTerm[term] = nodeID
	}
}

// RecordApply records an applied log entry and verifies State Machine Safety immediately.
func (o *InvariantOracle) RecordApply(tick uint64, nodeID int, term uint64, entry raft.LogEntry, digest string) {
	o.mu.Lock()
	defer o.mu.Unlock()

	o.stateMachineStatus.Checks++
	if existing, ok := o.applied[entry.Index]; ok {
		if existing.Term != entry.Term || existing.Command != entry.Command {
			o.recordViolationLocked(tick, "state_machine_safety",
				fmt.Sprintf("index %d applied differently: node %d applied (term=%d cmd=%q) vs node %d applied (term=%d cmd=%q)",
					entry.Index, existing.FirstNode, existing.Term, existing.Command, nodeID, entry.Term, entry.Command))
		} else if existing.Digest != "" && digest != "" && existing.Digest != digest {
			o.recordViolationLocked(tick, "state_machine_safety",
				fmt.Sprintf("index %d state digest mismatch between node %d (%s) and node %d (%s)",
					entry.Index, existing.FirstNode, existing.Digest, nodeID, digest))
		}
	} else {
		o.applied[entry.Index] = appliedRecord{
			Index:     entry.Index,
			Term:      entry.Term,
			Command:   entry.Command,
			Digest:    digest,
			FirstNode: nodeID,
		}
	}

	if existing, ok := o.committed[entry.Index]; ok {
		if existing.Term != entry.Term || existing.Command != entry.Command {
			o.recordViolationLocked(tick, "state_machine_safety",
				fmt.Sprintf("committed entry conflict at index %d: (%d,%q) vs (%d,%q)",
					entry.Index, existing.Term, existing.Command, entry.Term, entry.Command))
		} else if term > 0 && (existing.CommittedInTerm == 0 || term < existing.CommittedInTerm) {
			existing.CommittedInTerm = term
			o.committed[entry.Index] = existing
		}
	} else {
		cTerm := term
		if cTerm == 0 {
			cTerm = entry.Term
		}
		o.noteCommittedLocked(entry.Index)
		o.committed[entry.Index] = committedRecord{
			Index:           entry.Index,
			Term:            entry.Term,
			Command:         entry.Command,
			CommittedInTerm: cTerm,
		}
	}

	if digest != "" {
		o.checkAppliedDigestLocked(tick, nodeID, entry.Index, entry.Term, entry.Command, digest)
	}
}

// RecordSnapshotInstall validates a snapshot installed on a follower against applied/snapshot history.
func (o *InvariantOracle) RecordSnapshotInstall(tick uint64, nodeID int, snap raft.Snapshot) {
	o.mu.Lock()
	defer o.mu.Unlock()

	if snap.LastIncludedIndex == 0 {
		return
	}
	o.stateMachineStatus.Checks++
	o.checkSnapshotRecordLocked(tick, nodeID, snap.LastIncludedIndex, snap.LastIncludedTerm, snap.StateDigest)
}

func (o *InvariantOracle) checkAppliedDigestLocked(tick uint64, nodeID int, idx, term uint64, cmd, digest string) {
	if existing, ok := o.appliedDigests[idx]; ok {
		if existing.Digest != digest {
			o.recordViolationLocked(tick, "state_machine_safety",
				fmt.Sprintf("applied digest divergence at index %d: node %d has %s vs node %d has %s",
					idx, existing.FirstNode, existing.Digest, nodeID, digest))
		}
	} else {
		o.appliedDigests[idx] = appliedRecord{
			Index:     idx,
			Term:      term,
			Command:   cmd,
			Digest:    digest,
			FirstNode: nodeID,
		}
	}
}

func (o *InvariantOracle) checkSnapshotRecordLocked(tick uint64, nodeID int, idx, term uint64, digest string) {
	if existing, ok := o.snapshotDigests[idx]; ok {
		if existing.Term != term || existing.Digest != digest {
			o.recordViolationLocked(tick, "state_machine_safety",
				fmt.Sprintf("snapshot mismatch at index %d: node %d has (term=%d digest=%s) vs node %d has (term=%d digest=%s)",
					idx, existing.FirstNode, existing.Term, existing.Digest, nodeID, term, digest))
		}
	} else {
		o.snapshotDigests[idx] = snapshotRecord{
			Index:     idx,
			Term:      term,
			Digest:    digest,
			FirstNode: nodeID,
		}
	}

	if app, ok := o.appliedDigests[idx]; ok && digest != "" && app.Digest != "" && app.Digest != digest {
		o.recordViolationLocked(tick, "state_machine_safety",
			fmt.Sprintf("snapshot digest at index %d on node %d (%s) disagrees with applied digest on node %d (%s)",
				idx, nodeID, digest, app.FirstNode, app.Digest))
	}
}

// Audit executes all five Raft safety invariant checks over a deterministic slice of node state views.
// When exhaustive is true, every log index and every committed record is scanned without watermark shortcuts.
func (o *InvariantOracle) Audit(tick uint64, views []raft.NodeStateView, exhaustive bool) error {
	o.mu.Lock()
	defer o.mu.Unlock()

	o.checksExecuted++
	prevViolations := len(o.violations)

	// Decide whether full scan is cheap enough to always perform
	maxLiveLog := 0
	for i := range views {
		if len(views[i].Log) > maxLiveLog {
			maxLiveLog = len(views[i].Log)
		}
	}
	fullScan := exhaustive || maxLiveLog <= 256

	// 1. Election Safety (§5.2) + Term tracking
	for i := range views {
		v := views[i]
		if v.CurrentTerm > 0 {
			o.termsSeen[v.CurrentTerm] = true
		}
		if !v.IsDead && v.Role == raft.Leader {
			o.electionStatus.Checks++
			if existing, ok := o.leadersPerTerm[v.CurrentTerm]; ok {
				if existing != v.ID {
					o.recordViolationLocked(tick, "election_safety",
						fmt.Sprintf("term %d has multiple leaders: node %d and node %d", v.CurrentTerm, existing, v.ID))
				}
			} else {
				o.leadersPerTerm[v.CurrentTerm] = v.ID
			}
		}
	}

	// 2. Leader Append-Only (§5.3)
	for i := range views {
		v := views[i]
		if v.IsDead || v.Role != raft.Leader {
			continue
		}
		o.appendOnlyStatus.Checks++
		key := leaderKey{Term: v.CurrentTerm, LeaderID: v.ID}
		rec, exists := o.leaderLogs[key]
		if !exists {
			rec = &leaderLogRecord{
				maxLastLogIndex:  v.LastLogIndex,
				maxSnapshotIndex: v.SnapshotIndex,
				entries:          make(map[uint64]raft.LogEntry, len(v.Log)),
			}
			for s := 1; s < len(v.Log); s++ {
				rec.entries[v.Log[s].Index] = v.Log[s]
			}
			o.leaderLogs[key] = rec
			continue
		}

		if v.LastLogIndex < rec.maxLastLogIndex {
			o.recordViolationLocked(tick, "leader_append_only",
				fmt.Sprintf("leader node %d in term %d truncated log from %d to %d",
					v.ID, v.CurrentTerm, rec.maxLastLogIndex, v.LastLogIndex))
		} else {
			rec.maxLastLogIndex = v.LastLogIndex
		}

		if v.SnapshotIndex < rec.maxSnapshotIndex {
			o.recordViolationLocked(tick, "leader_append_only",
				fmt.Sprintf("leader node %d in term %d regressed snapshot index from %d to %d",
					v.ID, v.CurrentTerm, rec.maxSnapshotIndex, v.SnapshotIndex))
		} else {
			rec.maxSnapshotIndex = v.SnapshotIndex
		}

		if v.SnapshotIndex > 0 {
			if prev, ok := rec.entries[v.SnapshotIndex]; ok && prev.Term != v.SnapshotTerm {
				o.recordViolationLocked(tick, "leader_append_only",
					fmt.Sprintf("leader node %d in term %d snapshot term mismatch at index %d: saw %d then %d",
						v.ID, v.CurrentTerm, v.SnapshotIndex, prev.Term, v.SnapshotTerm))
			}
		}

		for s := 1; s < len(v.Log); s++ {
			e := v.Log[s]
			if prev, ok := rec.entries[e.Index]; ok {
				if prev.Term != e.Term || prev.Command != e.Command {
					o.recordViolationLocked(tick, "leader_append_only",
						fmt.Sprintf("leader node %d in term %d overwrote entry at index %d: (%d,%q) -> (%d,%q)",
							v.ID, v.CurrentTerm, e.Index, prev.Term, prev.Command, e.Term, e.Command))
				}
			} else {
				rec.entries[e.Index] = e
			}
		}
	}

	// 3. Committed & State Machine Safety tracking (§5.4.3)
	for i := range views {
		v := views[i]
		if v.SnapshotIndex > 0 {
			o.stateMachineStatus.Checks++
			o.checkSnapshotRecordLocked(tick, v.ID, v.SnapshotIndex, v.SnapshotTerm, v.SnapshotDigest)
		}
		if v.LastApplied > 0 && v.AppliedDigest != "" {
			o.stateMachineStatus.Checks++
			o.checkAppliedDigestLocked(tick, v.ID, v.LastApplied, 0, "", v.AppliedDigest)
		}

		if v.CommitIndex > v.SnapshotIndex {
			start := v.SnapshotIndex + 1
			if !fullScan {
				if prev := o.lastScannedCommit[v.ID]; prev >= start {
					start = prev + 1
				}
			}
			end := v.CommitIndex
			if end > v.LastLogIndex {
				end = v.LastLogIndex
			}
			for idx := start; idx <= end; idx++ {
				e := v.Log[idx-v.SnapshotIndex]
				o.stateMachineStatus.Checks++
				if existing, ok := o.committed[idx]; ok {
					if existing.Term != e.Term || existing.Command != e.Command {
						o.recordViolationLocked(tick, "state_machine_safety",
							fmt.Sprintf("node %d committed divergent entry at index %d: (%d,%q) vs (%d,%q)",
								v.ID, idx, e.Term, e.Command, existing.Term, existing.Command))
					} else if v.CurrentTerm > 0 && (existing.CommittedInTerm == 0 || v.CurrentTerm < existing.CommittedInTerm) {
						existing.CommittedInTerm = v.CurrentTerm
						o.committed[idx] = existing
					}
				} else {
					cTerm := v.CurrentTerm
					if cTerm == 0 {
						cTerm = e.Term
					}
					o.noteCommittedLocked(idx)
					o.committed[idx] = committedRecord{
						Index:           idx,
						Term:            e.Term,
						Command:         e.Command,
						CommittedInTerm: cTerm,
					}
				}
			}
			if end > o.lastScannedCommit[v.ID] {
				o.lastScannedCommit[v.ID] = end
			}
		}
	}

	// 4. Log Matching (§5.3): for every pair of nodes, matching (index, term) implies identical prefix.
	for i := 0; i < len(views); i++ {
		for j := i + 1; j < len(views); j++ {
			o.logMatchingStatus.Checks++
			o.checkLogMatchingPairLocked(tick, views[i], views[j], fullScan)
		}
	}

	// 5. Leader Completeness (§5.4.1): every leader in term >= committedInTerm holds all committed entries.
	if len(o.committed) > 0 {
		committedIdxs := o.committedOrder
		for i := range views {
			v := views[i]
			if v.IsDead || v.Role != raft.Leader {
				continue
			}
			o.completenessStatus.Checks++
			// Entries below the leader's snapshot are skipped without side effects.
			from := sort.Search(len(committedIdxs), func(k int) bool { return committedIdxs[k] >= v.SnapshotIndex })
			for _, idx := range committedIdxs[from:] {
				c := o.committed[idx]
				if v.CurrentTerm < c.CommittedInTerm {
					continue
				}
				if c.Index < v.SnapshotIndex {
					continue
				}
				if c.Index == v.SnapshotIndex {
					if v.SnapshotTerm != c.Term {
						o.recordViolationLocked(tick, "leader_completeness",
							fmt.Sprintf("leader node %d (term %d) snapshot term %d at committed index %d != %d",
								v.ID, v.CurrentTerm, v.SnapshotTerm, c.Index, c.Term))
					}
					continue
				}
				if c.Index > v.LastLogIndex {
					o.recordViolationLocked(tick, "leader_completeness",
						fmt.Sprintf("leader node %d (term %d) missing committed entry at index %d (committed in term %d)",
							v.ID, v.CurrentTerm, c.Index, c.CommittedInTerm))
					continue
				}
				entry := v.Log[c.Index-v.SnapshotIndex]
				if entry.Term != c.Term || entry.Command != c.Command {
					o.recordViolationLocked(tick, "leader_completeness",
						fmt.Sprintf("leader node %d (term %d) has divergent entry at committed index %d: (%d,%q) vs (%d,%q)",
							v.ID, v.CurrentTerm, c.Index, entry.Term, entry.Command, c.Term, c.Command))
				}
			}
		}
	}

	if len(o.violations) > prevViolations {
		latest := o.violations[len(o.violations)-1]
		return fmt.Errorf("%s violation at tick %d: %s", latest.Invariant, latest.Tick, latest.Message)
	}
	return nil
}

func (o *InvariantOracle) checkLogMatchingPairLocked(tick uint64, a, b raft.NodeStateView, fullScan bool) {
	if a.SnapshotIndex > 0 && a.SnapshotIndex == b.SnapshotIndex && a.SnapshotTerm == b.SnapshotTerm {
		if a.SnapshotDigest != "" && b.SnapshotDigest != "" && a.SnapshotDigest != b.SnapshotDigest {
			o.recordViolationLocked(tick, "log_matching",
				fmt.Sprintf("nodes %d and %d share snapshot (%d, term %d) with divergent digests",
					a.ID, b.ID, a.SnapshotIndex, a.SnapshotTerm))
		}
	}

	startIdx := a.SnapshotIndex
	if b.SnapshotIndex > startIdx {
		startIdx = b.SnapshotIndex
	}
	startIdx++

	endIdx := a.LastLogIndex
	if b.LastLogIndex < endIdx {
		endIdx = b.LastLogIndex
	}

	if startIdx > endIdx {
		return
	}

	// Find highest index in overlapping live range with matching Term
	var matchIdx uint64
	scanFloor := startIdx
	if !fullScan && endIdx > startIdx+64 {
		// In fast non-exhaustive mode, inspect top window; VerifyInvariants always runs fullScan=true.
		scanFloor = endIdx - 64
	}
	for idx := endIdx; idx >= scanFloor; idx-- {
		ea := a.Log[idx-a.SnapshotIndex]
		eb := b.Log[idx-b.SnapshotIndex]
		if ea.Term == eb.Term {
			matchIdx = idx
			break
		}
		if idx == scanFloor {
			break
		}
	}

	if matchIdx == 0 {
		return
	}

	// Verify entire overlapping prefix [startIdx..matchIdx] is identical
	prefixFloor := startIdx
	if !fullScan && matchIdx > startIdx+64 {
		prefixFloor = matchIdx - 64
	}
	for idx := prefixFloor; idx <= matchIdx; idx++ {
		ea := a.Log[idx-a.SnapshotIndex]
		eb := b.Log[idx-b.SnapshotIndex]
		if ea.Term != eb.Term || ea.Command != eb.Command {
			o.recordViolationLocked(tick, "log_matching",
				fmt.Sprintf("nodes %d and %d match at index %d (term %d) but diverge at index %d: (%d,%q) vs (%d,%q)",
					a.ID, b.ID, matchIdx, a.Log[matchIdx-a.SnapshotIndex].Term, idx, ea.Term, ea.Command, eb.Term, eb.Command))
			return
		}
	}

	// Verify snapshot boundary consistency below matchIdx
	if a.SnapshotIndex > b.SnapshotIndex && a.SnapshotIndex < matchIdx && a.SnapshotIndex <= b.LastLogIndex {
		eb := b.Log[a.SnapshotIndex-b.SnapshotIndex]
		if eb.Term != a.SnapshotTerm {
			o.recordViolationLocked(tick, "log_matching",
				fmt.Sprintf("nodes %d and %d match at index %d but disagree at node %d snapshot index %d: term %d vs %d",
					a.ID, b.ID, matchIdx, a.ID, a.SnapshotIndex, a.SnapshotTerm, eb.Term))
		}
	}
	if b.SnapshotIndex > a.SnapshotIndex && b.SnapshotIndex < matchIdx && b.SnapshotIndex <= a.LastLogIndex {
		ea := a.Log[b.SnapshotIndex-a.SnapshotIndex]
		if ea.Term != b.SnapshotTerm {
			o.recordViolationLocked(tick, "log_matching",
				fmt.Sprintf("nodes %d and %d match at index %d but disagree at node %d snapshot index %d: term %d vs %d",
					a.ID, b.ID, matchIdx, b.ID, b.SnapshotIndex, b.SnapshotTerm, ea.Term))
		}
	}
}

// noteCommittedLocked records a newly committed index in committedOrder,
// keeping it sorted. Commits almost always arrive in ascending order, so this
// is an append in the common case.
func (o *InvariantOracle) noteCommittedLocked(idx uint64) {
	n := len(o.committedOrder)
	if n == 0 || o.committedOrder[n-1] < idx {
		o.committedOrder = append(o.committedOrder, idx)
		return
	}
	pos := sort.Search(n, func(i int) bool { return o.committedOrder[i] >= idx })
	o.committedOrder = append(o.committedOrder, 0)
	copy(o.committedOrder[pos+1:], o.committedOrder[pos:])
	o.committedOrder[pos] = idx
}

// committedIndexOf returns the index at which a command was committed.
func (o *InvariantOracle) committedIndexOf(command string) (uint64, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	for _, idx := range o.committedOrder {
		if o.committed[idx].Command == command {
			return idx, true
		}
	}
	return 0, false
}

// Report returns a structured snapshot of all invariant checks and any recorded violations.
func (o *InvariantOracle) Report() InvariantReport {
	o.mu.Lock()
	defer o.mu.Unlock()

	violationsCopy := make([]InvariantViolation, len(o.violations))
	copy(violationsCopy, o.violations)

	passed := len(o.violations) == 0 &&
		o.electionStatus.Passed &&
		o.appendOnlyStatus.Passed &&
		o.logMatchingStatus.Passed &&
		o.completenessStatus.Passed &&
		o.stateMachineStatus.Passed

	return InvariantReport{
		Passed:                   passed,
		AuditMode:                o.auditMode,
		ChecksExecuted:           o.checksExecuted,
		ElectionsObserved:        o.electionsObserved,
		TermsObserved:            uint64(len(o.termsSeen)),
		CommittedEntriesVerified: uint64(len(o.committed)),
		AppliedEntriesVerified:   uint64(len(o.applied)),
		ElectionSafety:           o.electionStatus,
		LeaderAppendOnly:         o.appendOnlyStatus,
		LogMatching:              o.logMatchingStatus,
		LeaderCompleteness:       o.completenessStatus,
		StateMachineSafety:       o.stateMachineStatus,
		Violations:               violationsCopy,
	}
}

// FirstError returns the first recorded invariant violation as an error, or nil if all passed.
func (o *InvariantOracle) FirstError() error {
	o.mu.Lock()
	defer o.mu.Unlock()

	if len(o.violations) == 0 {
		return nil
	}
	v := o.violations[0]
	return fmt.Errorf("%s violation at tick %d: %s", v.Invariant, v.Tick, v.Message)
}
