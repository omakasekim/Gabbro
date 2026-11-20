package raft

import (
	"fmt"
	"sync"
)

type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	default:
		return "Unknown"
	}
}

type LogEntry struct {
	Index   uint64 `json:"index"`
	Term    uint64 `json:"term"`
	Command string `json:"command"`
}

// Snapshot represents a compacted prefix of a node's committed log and state machine digest.
type Snapshot struct {
	LastIncludedIndex uint64 `json:"last_included_index"`
	LastIncludedTerm  uint64 `json:"last_included_term"`
	StateDigest       string `json:"state_digest"`
}

type RequestVoteArgs struct {
	Term         uint64
	CandidateID  int
	LastLogIndex uint64
	LastLogTerm  uint64
}

type RequestVoteReply struct {
	Term        uint64
	VoteGranted bool
}

type AppendEntriesArgs struct {
	Term         uint64
	LeaderID     int
	PrevLogIndex uint64
	PrevLogTerm  uint64
	Entries      []LogEntry
	LeaderCommit uint64
}

type AppendEntriesReply struct {
	Term          uint64
	Success       bool
	MatchIndex    uint64
	ConflictTerm  uint64
	ConflictIndex uint64
}

// InstallSnapshotArgs transmits a compacted state snapshot to a lagging follower (Raft §7).
type InstallSnapshotArgs struct {
	Term              uint64
	LeaderID          int
	LastIncludedIndex uint64
	LastIncludedTerm  uint64
	StateDigest       string
}

type InstallSnapshotReply struct {
	Term       uint64
	Success    bool
	MatchIndex uint64
}

type RPCMessage struct {
	From    int
	To      int
	Payload any
}

// NodeStateView is a race-free point-in-time copy of a Raft node's observable state.
type NodeStateView struct {
	ID                 int
	Role               Role
	CurrentTerm        uint64
	VotedFor           int
	IsDead             bool
	CommitIndex        uint64
	LastApplied        uint64
	SnapshotIndex      uint64
	SnapshotTerm       uint64
	SnapshotDigest     string
	AppliedDigest      string
	LastLogIndex       uint64
	LastLogTerm        uint64
	Log                []LogEntry
	SnapshotsTaken     uint64
	SnapshotsSent      uint64
	SnapshotsInstalled uint64
}

// Invariants tracks Raft election safety guarantees across terms and nodes.
type Invariants struct {
	mu sync.Mutex
	// Term -> Elected Leader ID
	LeadersPerTerm map[uint64]int
}

func NewInvariants() *Invariants {
	return &Invariants{
		LeadersPerTerm: make(map[uint64]int),
	}
}

// CheckElectionSafety asserts at most one leader can be elected in a term.
func (inv *Invariants) CheckElectionSafety(term uint64, leaderID int) error {
	inv.mu.Lock()
	defer inv.mu.Unlock()

	if existing, found := inv.LeadersPerTerm[term]; found {
		if existing != leaderID {
			return fmt.Errorf("election safety violation: term %d elected both node %d and node %d", term, existing, leaderID)
		}
	} else {
		inv.LeadersPerTerm[term] = leaderID
	}
	return nil
}

// LeadersSnapshot returns a copy of all observed (term -> leaderID) elections.
func (inv *Invariants) LeadersSnapshot() map[uint64]int {
	inv.mu.Lock()
	defer inv.mu.Unlock()

	out := make(map[uint64]int, len(inv.LeadersPerTerm))
	for term, id := range inv.LeadersPerTerm {
		out[term] = id
	}
	return out
}
