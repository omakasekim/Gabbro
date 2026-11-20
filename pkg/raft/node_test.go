package raft

import (
	"testing"
)

type mockNet struct {
	sent []RPCMessage
}

func (m *mockNet) Send(msg RPCMessage) {
	m.sent = append(m.sent, msg)
}

func TestNodeInitialState(t *testing.T) {
	net := &mockNet{}
	inv := NewInvariants()
	node := NewNode(0, []int{1, 2}, net, inv)

	if node.Role != Follower {
		t.Fatalf("expected follower, got %v", node.Role)
	}
	if node.CurrentTerm != 0 {
		t.Fatalf("expected term 0, got %d", node.CurrentTerm)
	}
	if node.LastLogIndex() != 0 {
		t.Fatalf("expected sentinel index 0, got %d", node.LastLogIndex())
	}
}

func TestSingleNodeCluster(t *testing.T) {
	net := &mockNet{}
	inv := NewInvariants()
	node := NewNode(0, nil, net, inv)

	node.StartElection()
	if node.Role != Leader {
		t.Fatalf("single node should immediately become leader")
	}
	if node.CurrentTerm != 1 {
		t.Fatalf("expected term 1, got %d", node.CurrentTerm)
	}

	idx, ok := node.Propose("CMD_1")
	if !ok || idx != 1 {
		t.Fatalf("propose failed: %v, idx=%d", ok, idx)
	}
	if node.CommitIndex != 1 || node.LastApplied != 1 {
		t.Fatalf("single node should commit and apply immediately: commit=%d applied=%d", node.CommitIndex, node.LastApplied)
	}
	if node.AppliedDigest == GenesisDigest {
		t.Fatalf("expected AppliedDigest to advance from genesis")
	}
}

func TestElectionSafetyInvariant(t *testing.T) {
	inv := NewInvariants()
	if err := inv.CheckElectionSafety(1, 0); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// Same leader in same term is valid
	if err := inv.CheckElectionSafety(1, 0); err != nil {
		t.Fatalf("re-electing same leader in term should be ok: %v", err)
	}
	// Different leader in same term MUST fail invariant
	if err := inv.CheckElectionSafety(1, 2); err == nil {
		t.Fatalf("expected error on split brain invariant check")
	}
}

func TestDuplicateVoteRepliesDoNotInflateQuorum(t *testing.T) {
	net := &mockNet{}
	inv := NewInvariants()
	node := NewNode(0, []int{1, 2, 3, 4}, net, inv)

	node.StartElection()
	if node.Role != Candidate || node.CurrentTerm != 1 {
		t.Fatalf("expected Candidate in term 1, got %v term %d", node.Role, node.CurrentTerm)
	}

	// Receive 3 duplicate vote replies from the SAME peer (peer 1)
	for i := 0; i < 3; i++ {
		node.HandleVoteReply(RequestVoteReply{Term: 1, VoteGranted: true}, 1)
	}

	if node.Role == Leader {
		t.Fatalf("duplicate votes from a single peer must not elect a leader in a 5-node cluster")
	}
	if node.VotesReceived != 2 {
		t.Fatalf("expected 2 distinct votes (self + peer 1), got %d", node.VotesReceived)
	}

	// Distinct third vote from peer 2 achieves majority (3/5)
	node.HandleVoteReply(RequestVoteReply{Term: 1, VoteGranted: true}, 2)
	if node.Role != Leader {
		t.Fatalf("expected Leader after 3 distinct votes, got %v", node.Role)
	}
}

func TestCandidateStepDownSameTermPreservesVote(t *testing.T) {
	net := &mockNet{}
	inv := NewInvariants()
	node := NewNode(0, []int{1, 2}, net, inv)

	node.StartElection() // Term 1, VotedFor = 0
	if node.VotedFor != 0 {
		t.Fatalf("expected VotedFor=0, got %d", node.VotedFor)
	}

	// Legitimate leader in term 1 sends heartbeat
	reply := node.HandleAppendEntries(AppendEntriesArgs{
		Term:         1,
		LeaderID:     1,
		PrevLogIndex: 0,
		PrevLogTerm:  0,
	})
	if !reply.Success || node.Role != Follower {
		t.Fatalf("expected candidate to step down to follower on same-term AppendEntries")
	}
	if node.VotedFor != 0 {
		t.Fatalf("same-term step-down must preserve VotedFor=0, got %d", node.VotedFor)
	}

	// Another candidate in term 1 must NOT obtain a second vote from node 0
	voteReply := node.HandleRequestVote(RequestVoteArgs{
		Term:         1,
		CandidateID:  2,
		LastLogIndex: 0,
		LastLogTerm:  0,
	})
	if voteReply.VoteGranted {
		t.Fatalf("node must not grant a second vote in the same term after stepping down")
	}
}

func TestStaleAppendEntriesReplyIgnored(t *testing.T) {
	net := &mockNet{}
	inv := NewInvariants()
	leader := NewNode(0, []int{1, 2}, net, inv)

	leader.StartElection() // Term 1
	leader.HandleVoteReply(RequestVoteReply{Term: 1, VoteGranted: true}, 1)
	leader.Propose("CMD_1")
	leader.Propose("CMD_2")

	// Advance to Term 2 as leader
	leader.StartElection()
	leader.HandleVoteReply(RequestVoteReply{Term: 2, VoteGranted: true}, 1)
	nextBefore := leader.NextIndex[1]

	// Deliver stale rejection from Term 1
	sentBefore := len(net.sent)
	leader.HandleAppendEntriesReply(AppendEntriesReply{
		Term:          1,
		Success:       false,
		ConflictIndex: 1,
	}, 1)

	if leader.NextIndex[1] != nextBefore {
		t.Fatalf("stale term reply mutated NextIndex: %d -> %d", nextBefore, leader.NextIndex[1])
	}
	if len(net.sent) != sentBefore {
		t.Fatalf("stale term reply should not trigger retransmission")
	}
}

func TestAppendEntriesFastConflictRollback(t *testing.T) {
	net := &mockNet{}
	inv := NewInvariants()
	follower := NewNode(1, []int{0, 2}, net, inv)

	// Follower has conflicting uncommitted entries from term 1 at indices 1..4
	follower.Log = append(follower.Log,
		LogEntry{Index: 1, Term: 1, Command: "OLD_1"},
		LogEntry{Index: 2, Term: 1, Command: "OLD_2"},
		LogEntry{Index: 3, Term: 1, Command: "OLD_3"},
		LogEntry{Index: 4, Term: 1, Command: "OLD_4"},
	)

	// Leader in term 3 probes PrevLogIndex=4, PrevLogTerm=2
	reply := follower.HandleAppendEntries(AppendEntriesArgs{
		Term:         3,
		LeaderID:     0,
		PrevLogIndex: 4,
		PrevLogTerm:  2,
	})
	if reply.Success {
		t.Fatalf("expected rejection on term mismatch")
	}
	if reply.ConflictTerm != 1 || reply.ConflictIndex != 1 {
		t.Fatalf("expected ConflictTerm=1 ConflictIndex=1, got term=%d index=%d", reply.ConflictTerm, reply.ConflictIndex)
	}
}

func TestLogCompactionAndInstallSnapshot(t *testing.T) {
	net := &mockNet{}
	inv := NewInvariants()
	leader := NewNode(0, nil, net, inv)
	leader.StartElection()

	for i := 1; i <= 10; i++ {
		leader.Propose("OP")
	}

	// Cannot compact above LastApplied
	if err := leader.CompactLog(11); err == nil {
		t.Fatalf("expected error compacting beyond LastApplied")
	}

	// Compact up to index 6
	if err := leader.CompactLog(6); err != nil {
		t.Fatalf("unexpected compaction error: %v", err)
	}
	if leader.SnapshotIndex != 6 || leader.SnapshotTerm != 1 {
		t.Fatalf("expected snapshot at (6, term 1), got (%d, term %d)", leader.SnapshotIndex, leader.SnapshotTerm)
	}
	if len(leader.Log) != 5 { // sentinel at 6 + entries 7, 8, 9, 10
		t.Fatalf("expected 5 log entries (sentinel + 4 live), got %d", len(leader.Log))
	}

	// Install snapshot onto a fresh lagging follower
	follower := NewNode(1, []int{0}, net, inv)
	snapReply := follower.HandleInstallSnapshot(InstallSnapshotArgs{
		Term:              leader.CurrentTerm,
		LeaderID:          leader.ID,
		LastIncludedIndex: leader.SnapshotIndex,
		LastIncludedTerm:  leader.SnapshotTerm,
		StateDigest:       leader.SnapshotDigest,
	})
	if !snapReply.Success || snapReply.MatchIndex != 6 {
		t.Fatalf("snapshot install failed: %+v", snapReply)
	}
	if follower.SnapshotIndex != 6 || follower.LastApplied != 6 || follower.AppliedDigest != leader.SnapshotDigest {
		t.Fatalf("follower state mismatch after snapshot install")
	}

	// Replicate trailing entries 7..10 to follower and verify exact state machine digest match
	trailing := append([]LogEntry(nil), leader.Log[1:]...)
	aeReply := follower.HandleAppendEntries(AppendEntriesArgs{
		Term:         leader.CurrentTerm,
		LeaderID:     leader.ID,
		PrevLogIndex: 6,
		PrevLogTerm:  1,
		Entries:      trailing,
		LeaderCommit: 10,
	})
	if !aeReply.Success || aeReply.MatchIndex != 10 {
		t.Fatalf("trailing append failed: %+v", aeReply)
	}
	if follower.AppliedDigest != leader.AppliedDigest {
		t.Fatalf("applied digest mismatch after snapshot + trailing append: follower=%s leader=%s",
			follower.AppliedDigest, leader.AppliedDigest)
	}
}

func TestCrashAndRecoverPreservesDurableState(t *testing.T) {
	net := &mockNet{}
	inv := NewInvariants()
	node := NewNode(0, nil, net, inv)
	node.StartElection()
	node.Propose("A")
	node.Propose("B")
	node.Propose("C")
	if err := node.CompactLog(2); err != nil {
		t.Fatalf("compact failed: %v", err)
	}

	snapDigest := node.SnapshotDigest
	node.Crash()

	if _, ok := node.Propose("SHOULD_FAIL"); ok {
		t.Fatalf("crashed node must reject proposals")
	}
	voteReply := node.HandleRequestVote(RequestVoteArgs{Term: 5, CandidateID: 1, LastLogIndex: 10, LastLogTerm: 5})
	if voteReply.VoteGranted {
		t.Fatalf("crashed node must not grant votes")
	}

	node.Recover()
	if node.IsDead || node.Role != Follower {
		t.Fatalf("recovered node should be live Follower, got dead=%v role=%v", node.IsDead, node.Role)
	}
	if node.CurrentTerm != 1 || node.VotedFor != 0 {
		t.Fatalf("durable term/vote not preserved: term=%d votedFor=%d", node.CurrentTerm, node.VotedFor)
	}
	if node.SnapshotIndex != 2 || node.LastLogIndex() != 3 {
		t.Fatalf("durable log/snapshot not preserved: snap=%d last=%d", node.SnapshotIndex, node.LastLogIndex())
	}
	if node.CommitIndex != 2 || node.LastApplied != 2 || node.AppliedDigest != snapDigest {
		t.Fatalf("volatile commit/applied state should reset to snapshot anchor on recover")
	}
}

func TestInstallSnapshotRetainsMatchingSuffixAndHandlesOverlapAE(t *testing.T) {
	net := &mockNet{}
	inv := NewInvariants()
	follower := NewNode(1, []int{0}, net, inv)

	// Follower receives entries 1..5 in term 1, committed up to 2
	entries := make([]LogEntry, 5)
	for i := 0; i < 5; i++ {
		entries[i] = LogEntry{Index: uint64(i + 1), Term: 1, Command: "CMD"}
	}
	res := follower.HandleAppendEntries(AppendEntriesArgs{
		Term:         1,
		LeaderID:     0,
		PrevLogIndex: 0,
		PrevLogTerm:  0,
		Entries:      entries,
		LeaderCommit: 2,
	})
	if !res.Success || follower.LastLogIndex() != 5 {
		t.Fatalf("initial append failed: %+v", res)
	}

	// Compute expected digest at index 3
	d := GenesisDigest
	for i := 0; i < 3; i++ {
		d = ChainDigest(d, entries[i])
	}

	// Install snapshot at index 3: follower MUST keep matching suffix 4..5
	snapRes := follower.HandleInstallSnapshot(InstallSnapshotArgs{
		Term:              1,
		LeaderID:          0,
		LastIncludedIndex: 3,
		LastIncludedTerm:  1,
		StateDigest:       d,
	})
	if !snapRes.Success || snapRes.MatchIndex != 3 {
		t.Fatalf("snapshot install failed: %+v", snapRes)
	}
	if follower.SnapshotIndex != 3 || follower.LastLogIndex() != 5 || len(follower.Log) != 3 {
		t.Fatalf("expected suffix [4,5] retained: snap=%d last=%d len=%d",
			follower.SnapshotIndex, follower.LastLogIndex(), len(follower.Log))
	}

	// Stale AppendEntries starting BEFORE SnapshotIndex (PrevLogIndex=1) with overlapping entries 2..6
	overlapEntries := append(append([]LogEntry(nil), entries[1:]...), LogEntry{Index: 6, Term: 1, Command: "CMD6"})
	aeRes := follower.HandleAppendEntries(AppendEntriesArgs{
		Term:         1,
		LeaderID:     0,
		PrevLogIndex: 1,
		PrevLogTerm:  1,
		Entries:      overlapEntries,
		LeaderCommit: 6,
	})
	if !aeRes.Success || aeRes.MatchIndex != 6 || follower.LastApplied != 6 {
		t.Fatalf("overlapping AE after snapshot failed: res=%+v applied=%d", aeRes, follower.LastApplied)
	}
}

func TestHandleInstallSnapshotReplyStepsDownAndAdvancesMatch(t *testing.T) {
	net := &mockNet{}
	inv := NewInvariants()
	leader := NewNode(0, []int{1, 2}, net, inv)
	leader.StartElection()
	leader.HandleVoteReply(RequestVoteReply{Term: 1, VoteGranted: true}, 1)

	leader.Propose("A")
	leader.Propose("B")
	leader.HandleAppendEntriesReply(AppendEntriesReply{Term: 1, Success: true, MatchIndex: 2}, 1)
	if err := leader.CompactLog(2); err != nil {
		t.Fatalf("compact failed: %v", err)
	}
	leader.Propose("C")

	// Peer 2 installs snapshot up to index 2 -> leader updates MatchIndex[2]=2, NextIndex[2]=3 and ships entry 3
	sentBefore := len(net.sent)
	leader.HandleInstallSnapshotReply(InstallSnapshotReply{Term: 1, Success: true, MatchIndex: 2}, 2)
	if leader.MatchIndex[2] != 2 || leader.NextIndex[2] != 3 {
		t.Fatalf("expected MatchIndex[2]=2 NextIndex[2]=3, got match=%d next=%d", leader.MatchIndex[2], leader.NextIndex[2])
	}
	if len(net.sent) <= sentBefore {
		t.Fatalf("expected leader to send trailing AppendEntries after snapshot ack")
	}

	// Higher-term reply forces leader to step down
	leader.HandleInstallSnapshotReply(InstallSnapshotReply{Term: 5, Success: false}, 2)
	if leader.Role != Follower || leader.CurrentTerm != 5 {
		t.Fatalf("expected leader step-down on higher-term snapshot reply, got role=%v term=%d", leader.Role, leader.CurrentTerm)
	}
}
