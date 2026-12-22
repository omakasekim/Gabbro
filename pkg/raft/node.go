package raft

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"sync"
)

const GenesisDigest = "genesis"

type NetworkInterface interface {
	Send(msg RPCMessage)
}

// ChainDigest deterministically chains a committed log entry onto a state machine digest.
func ChainDigest(prev string, entry LogEntry) string {
	h := sha256.New()
	h.Write([]byte(prev))
	var buf [16]byte
	binary.BigEndian.PutUint64(buf[0:8], entry.Index)
	binary.BigEndian.PutUint64(buf[8:16], entry.Term)
	h.Write(buf[:])
	h.Write([]byte(entry.Command))
	return hex.EncodeToString(h.Sum(nil))
}

type Node struct {
	mu sync.Mutex

	ID    int
	Peers []int
	Net   NetworkInterface
	Inv   *Invariants

	// Persistent Raft state
	CurrentTerm    uint64
	VotedFor       int
	Log            []LogEntry
	SnapshotIndex  uint64
	SnapshotTerm   uint64
	SnapshotDigest string

	// Volatile Raft state
	CommitIndex   uint64
	LastApplied   uint64
	AppliedDigest string
	Role          Role

	// Leader volatile state
	NextIndex  map[int]uint64
	MatchIndex map[int]uint64

	// Election tracking
	VotesReceived int
	VotesGranted  map[int]bool

	// Fault / compaction configuration & telemetry
	IsDead             bool
	SnapshotThreshold  uint64
	SnapshotsTaken     uint64
	SnapshotsSent      uint64
	SnapshotsInstalled uint64

	// Optional simulation hooks (must not call back into Node methods)
	OnTimerReset      func(nodeID int)
	OnApply           func(nodeID int, term uint64, entry LogEntry, digest string)
	OnSnapshotInstall func(nodeID int, snap Snapshot)
	OnLeaderElected   func(nodeID int, term uint64)
}

func NewNode(id int, peers []int, net NetworkInterface, inv *Invariants) *Node {
	peersCopy := append([]int(nil), peers...)
	n := &Node{
		ID:             id,
		Peers:          peersCopy,
		Net:            net,
		Inv:            inv,
		CurrentTerm:    0,
		VotedFor:       -1,
		Log:            make([]LogEntry, 1),
		SnapshotIndex:  0,
		SnapshotTerm:   0,
		SnapshotDigest: GenesisDigest,
		AppliedDigest:  GenesisDigest,
		Role:           Follower,
		NextIndex:      make(map[int]uint64),
		MatchIndex:     make(map[int]uint64),
		VotesGranted:   make(map[int]bool),
	}
	// Index 0 sentinel entry (becomes the snapshot anchor once compacted)
	n.Log[0] = LogEntry{Index: 0, Term: 0, Command: "SENTINEL"}
	return n
}

func (n *Node) lastLogIndexLocked() uint64 {
	return n.Log[len(n.Log)-1].Index
}

func (n *Node) lastLogTermLocked() uint64 {
	return n.Log[len(n.Log)-1].Term
}

func (n *Node) termAtLocked(index uint64) (uint64, bool) {
	if index < n.SnapshotIndex || index > n.lastLogIndexLocked() {
		return 0, false
	}
	return n.Log[index-n.SnapshotIndex].Term, true
}

func (n *Node) LastLogIndex() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.lastLogIndexLocked()
}

func (n *Node) LastLogTerm() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.lastLogTermLocked()
}

// StateSnapshot returns a race-free point-in-time copy of the node's state.
func (n *Node) StateSnapshot() NodeStateView {
	var v NodeStateView
	n.SnapshotInto(&v)
	return v
}

// SnapshotInto fills dst with a race-free point-in-time copy of the node's
// state, reusing dst.Log's backing array when it is large enough. Callers that
// take a view on every simulation step use it to avoid a fresh log allocation
// per call; dst.Log must not be shared with anything that outlives the next call.
func (n *Node) SnapshotInto(dst *NodeStateView) {
	n.mu.Lock()
	defer n.mu.Unlock()

	logCopy := append(dst.Log[:0], n.Log...)
	*dst = n.statusLocked()
	dst.Log = logCopy
}

// Status returns the node's scalar state without copying the log
// (NodeStateView.Log is nil). Use it when only role, term or liveness is needed.
func (n *Node) Status() NodeStateView {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.statusLocked()
}

func (n *Node) statusLocked() NodeStateView {
	return NodeStateView{
		ID:                 n.ID,
		Role:               n.Role,
		CurrentTerm:        n.CurrentTerm,
		VotedFor:           n.VotedFor,
		IsDead:             n.IsDead,
		CommitIndex:        n.CommitIndex,
		LastApplied:        n.LastApplied,
		SnapshotIndex:      n.SnapshotIndex,
		SnapshotTerm:       n.SnapshotTerm,
		SnapshotDigest:     n.SnapshotDigest,
		AppliedDigest:      n.AppliedDigest,
		LastLogIndex:       n.lastLogIndexLocked(),
		LastLogTerm:        n.lastLogTermLocked(),
		SnapshotsTaken:     n.SnapshotsTaken,
		SnapshotsSent:      n.SnapshotsSent,
		SnapshotsInstalled: n.SnapshotsInstalled,
	}
}

func (n *Node) notifyTimerResetLocked() {
	if n.OnTimerReset != nil {
		n.OnTimerReset(n.ID)
	}
}

// Crash halts the node while preserving durable Raft state (term, vote, log, snapshot).
func (n *Node) Crash() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.IsDead = true
}

// Recover restarts a crashed node as a Follower, preserving durable state and resetting volatile state.
func (n *Node) Recover() {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.IsDead = false
	n.Role = Follower
	n.CommitIndex = n.SnapshotIndex
	n.LastApplied = n.SnapshotIndex
	n.AppliedDigest = n.SnapshotDigest
	n.VotesReceived = 0
	n.VotesGranted = make(map[int]bool)
	n.NextIndex = make(map[int]uint64)
	n.MatchIndex = make(map[int]uint64)
	n.notifyTimerResetLocked()
}

// StartElection triggers a candidate election cycle for the node.
func (n *Node) StartElection() {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.IsDead {
		return
	}

	n.Role = Candidate
	n.CurrentTerm++
	n.VotedFor = n.ID
	n.VotesGranted = map[int]bool{n.ID: true}
	n.VotesReceived = 1
	n.notifyTimerResetLocked()

	lastIdx := n.lastLogIndexLocked()
	lastTerm := n.lastLogTermLocked()

	// Check single-node cluster election
	if len(n.Peers) == 0 {
		n.becomeLeaderLocked()
		return
	}

	for _, peer := range n.Peers {
		args := RequestVoteArgs{
			Term:         n.CurrentTerm,
			CandidateID:  n.ID,
			LastLogIndex: lastIdx,
			LastLogTerm:  lastTerm,
		}
		n.Net.Send(RPCMessage{
			From:    n.ID,
			To:      peer,
			Payload: args,
		})
	}
}

// HandleRequestVote processes an incoming RequestVote RPC.
func (n *Node) HandleRequestVote(args RequestVoteArgs) RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.IsDead {
		return RequestVoteReply{Term: n.CurrentTerm, VoteGranted: false}
	}

	if args.Term > n.CurrentTerm {
		n.CurrentTerm = args.Term
		n.Role = Follower
		n.VotedFor = -1
		n.VotesGranted = make(map[int]bool)
		n.VotesReceived = 0
	}

	reply := RequestVoteReply{
		Term:        n.CurrentTerm,
		VoteGranted: false,
	}

	if args.Term < n.CurrentTerm {
		return reply
	}

	canVote := (n.VotedFor == -1 || n.VotedFor == args.CandidateID)

	// Leader log up-to-date check (§5.4.1)
	lastIdx := n.lastLogIndexLocked()
	lastTerm := n.lastLogTermLocked()
	logUpToDate := false
	if args.LastLogTerm > lastTerm {
		logUpToDate = true
	} else if args.LastLogTerm == lastTerm && args.LastLogIndex >= lastIdx {
		logUpToDate = true
	}

	if canVote && logUpToDate {
		reply.VoteGranted = true
		n.VotedFor = args.CandidateID
		n.Role = Follower
		n.notifyTimerResetLocked()
	}

	return reply
}

// HandleVoteReply receives a vote result and evaluates quorum with voter deduplication.
func (n *Node) HandleVoteReply(reply RequestVoteReply, from int) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.IsDead || n.Role != Candidate {
		return
	}

	if reply.Term > n.CurrentTerm {
		n.CurrentTerm = reply.Term
		n.Role = Follower
		n.VotedFor = -1
		n.VotesGranted = make(map[int]bool)
		n.VotesReceived = 0
		return
	}

	if reply.Term < n.CurrentTerm {
		return
	}

	if reply.VoteGranted {
		if n.VotesGranted == nil {
			n.VotesGranted = map[int]bool{n.ID: true}
		}
		if !n.VotesGranted[from] {
			n.VotesGranted[from] = true
			n.VotesReceived = len(n.VotesGranted)
		}
		totalNodes := len(n.Peers) + 1
		majority := (totalNodes / 2) + 1
		if n.VotesReceived >= majority {
			n.becomeLeaderLocked()
		}
	}
}

func (n *Node) becomeLeaderLocked() {
	n.Role = Leader
	if n.Inv != nil {
		if err := n.Inv.CheckElectionSafety(n.CurrentTerm, n.ID); err != nil {
			panic(fmt.Sprintf("[INVARIANT BREACH] %v", err))
		}
	}

	lastIdx := n.lastLogIndexLocked()
	for _, p := range n.Peers {
		n.NextIndex[p] = lastIdx + 1
		n.MatchIndex[p] = 0
	}

	if n.OnLeaderElected != nil {
		n.OnLeaderElected(n.ID, n.CurrentTerm)
	}

	n.broadcastHeartbeatsLocked()
}

// BroadcastHeartbeats sends replication/heartbeat RPCs to all peers.
func (n *Node) BroadcastHeartbeats() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.broadcastHeartbeatsLocked()
}

func (n *Node) broadcastHeartbeatsLocked() {
	if n.Role != Leader || n.IsDead {
		return
	}
	for _, peer := range n.Peers {
		n.sendReplicationToPeerLocked(peer)
	}
}

func (n *Node) sendReplicationToPeerLocked(peer int) {
	nextIdx := n.NextIndex[peer]
	if nextIdx == 0 {
		nextIdx = 1
		n.NextIndex[peer] = 1
	}

	if nextIdx <= n.SnapshotIndex {
		n.SnapshotsSent++
		n.Net.Send(RPCMessage{
			From: n.ID,
			To:   peer,
			Payload: InstallSnapshotArgs{
				Term:              n.CurrentTerm,
				LeaderID:          n.ID,
				LastIncludedIndex: n.SnapshotIndex,
				LastIncludedTerm:  n.SnapshotTerm,
				StateDigest:       n.SnapshotDigest,
			},
		})
		return
	}

	prevIdx := nextIdx - 1
	prevTerm, ok := n.termAtLocked(prevIdx)
	if !ok {
		prevIdx = n.SnapshotIndex
		prevTerm = n.SnapshotTerm
		nextIdx = prevIdx + 1
		n.NextIndex[peer] = nextIdx
	}

	var entries []LogEntry
	lastIdx := n.lastLogIndexLocked()
	if lastIdx >= nextIdx {
		startOffset := int(nextIdx - n.SnapshotIndex)
		entries = make([]LogEntry, len(n.Log)-startOffset)
		copy(entries, n.Log[startOffset:])
	}

	n.Net.Send(RPCMessage{
		From: n.ID,
		To:   peer,
		Payload: AppendEntriesArgs{
			Term:         n.CurrentTerm,
			LeaderID:     n.ID,
			PrevLogIndex: prevIdx,
			PrevLogTerm:  prevTerm,
			Entries:      entries,
			LeaderCommit: n.CommitIndex,
		},
	})
}

// HandleAppendEntries handles log replication and heartbeats from the leader.
func (n *Node) HandleAppendEntries(args AppendEntriesArgs) AppendEntriesReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	reply := AppendEntriesReply{
		Term:       n.CurrentTerm,
		Success:    false,
		MatchIndex: 0,
	}

	if n.IsDead {
		return reply
	}

	if args.Term < n.CurrentTerm {
		return reply
	}

	if args.Term > n.CurrentTerm {
		n.CurrentTerm = args.Term
		n.Role = Follower
		n.VotedFor = -1
		n.VotesGranted = make(map[int]bool)
		n.VotesReceived = 0
	} else if n.Role == Candidate {
		// Step down in same term without clearing VotedFor (preserves single-vote-per-term rule)
		n.Role = Follower
		n.VotesGranted = make(map[int]bool)
		n.VotesReceived = 0
	}

	reply.Term = n.CurrentTerm
	n.notifyTimerResetLocked()

	lastIdx := n.lastLogIndexLocked()

	// Case 1: PrevLogIndex extends beyond our log
	if args.PrevLogIndex > lastIdx {
		reply.ConflictIndex = lastIdx + 1
		reply.ConflictTerm = 0
		return reply
	}

	// Case 2: PrevLogIndex is at or after our SnapshotIndex; verify PrevLogTerm matches (§5.3)
	entries := args.Entries
	baseIdx := args.PrevLogIndex
	if args.PrevLogIndex >= n.SnapshotIndex {
		localTerm, _ := n.termAtLocked(args.PrevLogIndex)
		if localTerm != args.PrevLogTerm {
			reply.ConflictTerm = localTerm
			// Find first entry with ConflictTerm in our live log for O(terms) rollback
			firstIdx := n.SnapshotIndex + 1
			for s := int(args.PrevLogIndex - n.SnapshotIndex); s >= 1; s-- {
				if n.Log[s].Term != localTerm {
					firstIdx = n.Log[s].Index + 1
					break
				}
			}
			reply.ConflictIndex = firstIdx
			return reply
		}
	} else {
		// PrevLogIndex lies inside our already-committed snapshot prefix.
		overlap := n.SnapshotIndex - args.PrevLogIndex
		if overlap >= uint64(len(entries)) {
			// Entire RPC is already covered by our committed snapshot.
			if args.LeaderCommit > n.CommitIndex {
				newCommit := args.LeaderCommit
				if n.SnapshotIndex < newCommit {
					newCommit = n.SnapshotIndex
				}
				if newCommit > n.CommitIndex {
					n.CommitIndex = newCommit
					n.applyCommittedLocked()
				}
			}
			reply.Success = true
			reply.MatchIndex = n.SnapshotIndex
			return reply
		}
		if args.Entries[overlap-1].Term != n.SnapshotTerm {
			reply.ConflictIndex = n.SnapshotIndex + 1
			reply.ConflictTerm = n.SnapshotTerm
			return reply
		}
		entries = entries[overlap:]
		baseIdx = n.SnapshotIndex
	}

	// Append any new entries not already matching in the log
	for i, entry := range entries {
		idx := baseIdx + 1 + uint64(i)
		if idx <= n.SnapshotIndex {
			continue
		}
		sliceIdx := int(idx - n.SnapshotIndex)
		if sliceIdx < len(n.Log) {
			if n.Log[sliceIdx].Term != entry.Term {
				n.Log = n.Log[:sliceIdx]
				n.Log = append(n.Log, entry)
			}
		} else {
			n.Log = append(n.Log, entry)
		}
	}

	lastNewIndex := args.PrevLogIndex + uint64(len(args.Entries))
	if args.LeaderCommit > n.CommitIndex {
		newCommit := args.LeaderCommit
		if lastNewIndex < newCommit {
			newCommit = lastNewIndex
		}
		if newCommit > n.CommitIndex {
			n.CommitIndex = newCommit
			n.applyCommittedLocked()
		}
	}

	reply.Success = true
	if lastNewIndex < n.SnapshotIndex {
		reply.MatchIndex = n.SnapshotIndex
	} else {
		reply.MatchIndex = lastNewIndex
	}
	return reply
}

// HandleAppendEntriesReply updates leader's nextIndex and matchIndex with fast conflict rollback.
func (n *Node) HandleAppendEntriesReply(reply AppendEntriesReply, from int) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.IsDead || n.Role != Leader {
		return
	}

	if reply.Term > n.CurrentTerm {
		n.CurrentTerm = reply.Term
		n.Role = Follower
		n.VotedFor = -1
		n.VotesGranted = make(map[int]bool)
		n.VotesReceived = 0
		return
	}

	// Ignore stale replies from older terms
	if reply.Term < n.CurrentTerm {
		return
	}

	if reply.Success {
		if reply.MatchIndex > n.MatchIndex[from] {
			n.MatchIndex[from] = reply.MatchIndex
		}
		if n.MatchIndex[from]+1 > n.NextIndex[from] {
			n.NextIndex[from] = n.MatchIndex[from] + 1
		}
		oldCommit := n.CommitIndex
		n.updateCommitIndexLocked()
		if n.CommitIndex > oldCommit {
			n.broadcastHeartbeatsLocked()
		}
	} else {
		// Fast conflict rollback (§5.3)
		nextIdx := n.NextIndex[from]
		if reply.ConflictTerm > 0 {
			found := false
			for s := len(n.Log) - 1; s >= 1; s-- {
				if n.Log[s].Term == reply.ConflictTerm {
					nextIdx = n.Log[s].Index + 1
					found = true
					break
				}
			}
			if !found {
				nextIdx = reply.ConflictIndex
			}
		} else if reply.ConflictIndex > 0 {
			nextIdx = reply.ConflictIndex
		} else if nextIdx > 1 {
			nextIdx--
		}

		// Never backtrack below already-known MatchIndex+1 (prevents stale reordered rejection regression)
		if minNext := n.MatchIndex[from] + 1; nextIdx < minNext {
			nextIdx = minNext
		}
		if nextIdx < 1 {
			nextIdx = 1
		}
		n.NextIndex[from] = nextIdx
		n.sendReplicationToPeerLocked(from)
	}
}

// HandleInstallSnapshot installs a leader snapshot onto a lagging follower (Raft §7).
func (n *Node) HandleInstallSnapshot(args InstallSnapshotArgs) InstallSnapshotReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	reply := InstallSnapshotReply{
		Term:       n.CurrentTerm,
		Success:    false,
		MatchIndex: n.SnapshotIndex,
	}

	if n.IsDead || args.Term < n.CurrentTerm {
		return reply
	}

	if args.Term > n.CurrentTerm {
		n.CurrentTerm = args.Term
		n.Role = Follower
		n.VotedFor = -1
		n.VotesGranted = make(map[int]bool)
		n.VotesReceived = 0
	} else if n.Role == Candidate {
		n.Role = Follower
		n.VotesGranted = make(map[int]bool)
		n.VotesReceived = 0
	}

	reply.Term = n.CurrentTerm
	n.notifyTimerResetLocked()

	// Ignore stale or already-committed snapshots
	if args.LastIncludedIndex <= n.SnapshotIndex || args.LastIncludedIndex <= n.CommitIndex {
		reply.Success = true
		if n.CommitIndex > n.SnapshotIndex {
			reply.MatchIndex = n.CommitIndex
		} else {
			reply.MatchIndex = n.SnapshotIndex
		}
		return reply
	}

	// Retain matching log suffix if present; otherwise discard divergent/stale log
	if args.LastIncludedIndex <= n.lastLogIndexLocked() {
		if existingTerm, ok := n.termAtLocked(args.LastIncludedIndex); ok && existingTerm == args.LastIncludedTerm {
			offset := int(args.LastIncludedIndex - n.SnapshotIndex)
			newLog := make([]LogEntry, 1, len(n.Log)-offset)
			newLog[0] = LogEntry{Index: args.LastIncludedIndex, Term: args.LastIncludedTerm, Command: "SNAPSHOT"}
			newLog = append(newLog, n.Log[offset+1:]...)
			n.Log = newLog
		} else {
			n.Log = []LogEntry{{Index: args.LastIncludedIndex, Term: args.LastIncludedTerm, Command: "SNAPSHOT"}}
		}
	} else {
		n.Log = []LogEntry{{Index: args.LastIncludedIndex, Term: args.LastIncludedTerm, Command: "SNAPSHOT"}}
	}

	n.SnapshotIndex = args.LastIncludedIndex
	n.SnapshotTerm = args.LastIncludedTerm
	n.SnapshotDigest = args.StateDigest
	n.SnapshotsInstalled++

	if args.LastIncludedIndex > n.CommitIndex {
		n.CommitIndex = args.LastIncludedIndex
	}
	if args.LastIncludedIndex > n.LastApplied {
		n.LastApplied = args.LastIncludedIndex
		n.AppliedDigest = args.StateDigest
	}

	if n.OnSnapshotInstall != nil {
		n.OnSnapshotInstall(n.ID, Snapshot{
			LastIncludedIndex: n.SnapshotIndex,
			LastIncludedTerm:  n.SnapshotTerm,
			StateDigest:       n.SnapshotDigest,
		})
	}

	reply.Success = true
	reply.MatchIndex = n.SnapshotIndex
	return reply
}

// HandleInstallSnapshotReply updates leader replication progress after a follower installs a snapshot.
func (n *Node) HandleInstallSnapshotReply(reply InstallSnapshotReply, from int) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.IsDead || n.Role != Leader {
		return
	}

	if reply.Term > n.CurrentTerm {
		n.CurrentTerm = reply.Term
		n.Role = Follower
		n.VotedFor = -1
		n.VotesGranted = make(map[int]bool)
		n.VotesReceived = 0
		return
	}

	if reply.Term < n.CurrentTerm {
		return
	}

	if reply.Success {
		if reply.MatchIndex > n.MatchIndex[from] {
			n.MatchIndex[from] = reply.MatchIndex
		}
		if n.MatchIndex[from]+1 > n.NextIndex[from] {
			n.NextIndex[from] = n.MatchIndex[from] + 1
		}
		oldCommit := n.CommitIndex
		n.updateCommitIndexLocked()
		if n.CommitIndex > oldCommit {
			n.broadcastHeartbeatsLocked()
		} else if n.lastLogIndexLocked() >= n.NextIndex[from] {
			n.sendReplicationToPeerLocked(from)
		}
	}
}

// CompactLog truncates the applied log prefix up to upToIndex into a snapshot.
func (n *Node) CompactLog(upToIndex uint64) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.compactLogLocked(upToIndex)
}

func (n *Node) compactLogLocked(upToIndex uint64) error {
	if upToIndex <= n.SnapshotIndex {
		return nil
	}
	if upToIndex > n.LastApplied {
		return fmt.Errorf("node %d: cannot compact index %d above lastApplied %d", n.ID, upToIndex, n.LastApplied)
	}
	offset := int(upToIndex - n.SnapshotIndex)
	if offset >= len(n.Log) {
		return fmt.Errorf("node %d: compact offset %d out of log bounds %d", n.ID, offset, len(n.Log))
	}

	snapTerm := n.Log[offset].Term
	var snapDigest string
	if upToIndex == n.LastApplied {
		snapDigest = n.AppliedDigest
	} else {
		snapDigest = n.SnapshotDigest
		for s := 1; s <= offset; s++ {
			snapDigest = ChainDigest(snapDigest, n.Log[s])
		}
	}

	newLog := make([]LogEntry, 1, len(n.Log)-offset)
	newLog[0] = LogEntry{Index: upToIndex, Term: snapTerm, Command: "SNAPSHOT"}
	newLog = append(newLog, n.Log[offset+1:]...)

	n.Log = newLog
	n.SnapshotIndex = upToIndex
	n.SnapshotTerm = snapTerm
	n.SnapshotDigest = snapDigest
	n.SnapshotsTaken++
	return nil
}

// Propose appends a client command to the leader's log and broadcasts replication.
func (n *Node) Propose(cmd string) (uint64, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.Role != Leader || n.IsDead {
		return 0, false
	}

	newIndex := n.lastLogIndexLocked() + 1
	entry := LogEntry{
		Index:   newIndex,
		Term:    n.CurrentTerm,
		Command: cmd,
	}
	n.Log = append(n.Log, entry)

	// Single-node cluster commits immediately
	if len(n.Peers) == 0 {
		n.updateCommitIndexLocked()
		return newIndex, true
	}

	for _, peer := range n.Peers {
		n.sendReplicationToPeerLocked(peer)
	}

	return newIndex, true
}

func (n *Node) applyCommittedLocked() {
	for n.LastApplied < n.CommitIndex {
		nextIdx := n.LastApplied + 1
		if nextIdx <= n.SnapshotIndex {
			n.LastApplied = n.SnapshotIndex
			n.AppliedDigest = n.SnapshotDigest
			continue
		}
		offset := int(nextIdx - n.SnapshotIndex)
		if offset >= len(n.Log) {
			break
		}
		entry := n.Log[offset]
		n.LastApplied = nextIdx
		n.AppliedDigest = ChainDigest(n.AppliedDigest, entry)
		if n.OnApply != nil {
			n.OnApply(n.ID, n.CurrentTerm, entry, n.AppliedDigest)
		}
	}

	if n.SnapshotThreshold > 0 && n.LastApplied > n.SnapshotIndex && (n.LastApplied-n.SnapshotIndex) >= n.SnapshotThreshold {
		_ = n.compactLogLocked(n.LastApplied)
	}
}

func (n *Node) updateCommitIndexLocked() {
	totalNodes := len(n.Peers) + 1
	majority := (totalNodes / 2) + 1

	for idx := n.lastLogIndexLocked(); idx > n.CommitIndex && idx > n.SnapshotIndex; idx-- {
		term, ok := n.termAtLocked(idx)
		if !ok || term != n.CurrentTerm {
			continue
		}
		matches := 1 // Self
		for _, peer := range n.Peers {
			if n.MatchIndex[peer] >= idx {
				matches++
			}
		}
		if matches >= majority {
			n.CommitIndex = idx
			n.applyCommittedLocked()
			break
		}
	}
}
