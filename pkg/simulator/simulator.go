package simulator

import (
	"container/heap"
	"fmt"
	"math"
	"math/rand"
	"sort"
	"sync"

	"github.com/omakasekim/Gabbro/pkg/raft"
)

// EventKind classifies discrete events processed on the virtual timeline.
type EventKind int

const (
	EventRPC EventKind = iota
	EventElectionTimeout
	EventHeartbeatTick
	EventFaultAction
)

// FaultType enumerates deterministic chaos faults that can be scheduled at specific virtual ticks.
type FaultType string

const (
	FaultPartition           FaultType = "partition"
	FaultAsymmetricPartition FaultType = "asymmetric_partition"
	FaultHeal                FaultType = "heal"
	FaultCrashNode           FaultType = "crash_node"
	FaultRecoverNode         FaultType = "recover_node"
	FaultSetDropRate         FaultType = "set_drop_rate"
	FaultSetClockSkew        FaultType = "set_clock_skew"
	FaultCompactNode         FaultType = "compact_node"
)

// ScheduledFault defines a chaos fault action to execute at a target virtual tick.
type ScheduledFault struct {
	Type        FaultType
	GroupA      []int
	GroupB      []int
	NodeID      int
	FloatValue  float64
	Description string
}

// FaultEventRecord records a fault that was injected during simulation.
type FaultEventRecord struct {
	Tick        uint64 `json:"tick"`
	Type        string `json:"type"`
	Description string `json:"description"`
}

// TimerConfig configures virtual election and heartbeat timers in ticks.
type TimerConfig struct {
	ElectionTimeoutMin uint64
	ElectionTimeoutMax uint64
	HeartbeatInterval  uint64
}

// DefaultTimerConfig returns balanced virtual timer intervals for Raft consensus.
func DefaultTimerConfig() TimerConfig {
	return TimerConfig{
		ElectionTimeoutMin: 30,
		ElectionTimeoutMax: 60,
		HeartbeatInterval:  10,
	}
}

type linkKey struct {
	from int
	to   int
}

type entryKey struct {
	index uint64
	term  uint64
}

type Event struct {
	DeliveryTick uint64
	Seq          uint64
	Kind         EventKind
	NodeID       int
	TimerGen     uint64
	SendSeq      uint64
	IsDuplicate  bool
	Msg          raft.RPCMessage
	Fault        *ScheduledFault
	index        int
}

// PriorityQueue implements heap.Interface for Events sorted by (DeliveryTick, Seq).
type PriorityQueue []*Event

func (pq PriorityQueue) Len() int { return len(pq) }
func (pq PriorityQueue) Less(i, j int) bool {
	if pq[i].DeliveryTick != pq[j].DeliveryTick {
		return pq[i].DeliveryTick < pq[j].DeliveryTick
	}
	return pq[i].Seq < pq[j].Seq
}
func (pq PriorityQueue) Swap(i, j int) {
	pq[i], pq[j] = pq[j], pq[i]
	pq[i].index = i
	pq[j].index = j
}
func (pq *PriorityQueue) Push(x any) {
	n := len(*pq)
	item := x.(*Event)
	item.index = n
	*pq = append(*pq, item)
}
func (pq *PriorityQueue) Pop() any {
	old := *pq
	n := len(old)
	item := old[n-1]
	old[n-1] = nil
	item.index = -1
	*pq = old[0 : n-1]
	return item
}

type Simulator struct {
	mu sync.Mutex

	Seed        int64
	NodeCount   int
	CurrentTick uint64
	Nodes       map[int]*raft.Node
	Queue       PriorityQueue
	RNG         *rand.Rand
	Inv         *raft.Invariants
	Oracle      *InvariantOracle

	// Chaos parameters
	DropRate          float64
	MaxDelayTicks     uint64
	ReorderRate       float64
	ReorderExtraTicks uint64
	DuplicateRate     float64
	Partitions        map[int]map[int]bool // From -> To -> IsBlocked
	ClockSkew         map[int]float64      // NodeID -> local clock speed multiplier (>1 faster, <1 slower)
	SnapshotThreshold uint64

	// Virtual timer settings
	AutoTimers     bool
	Timers         TimerConfig
	AuditEveryStep bool

	// Network & fault telemetry
	TotalDelivered        uint64
	TotalDropped          uint64
	TotalRandomDropped    uint64
	TotalPartitionDropped uint64
	TotalReordered        uint64
	TotalOutOfOrder       uint64
	TotalDuplicated       uint64
	FaultLog              []FaultEventRecord

	// Internal deterministic scheduling state
	nextSeq              uint64
	electionGen          map[int]uint64
	heartbeatGen         map[int]uint64
	linkSendSeq          map[linkKey]uint64
	linkLastDeliveredSeq map[linkKey]uint64

	// Proposal / commit latency tracking
	proposedOps     uint64
	proposedAtTick  map[entryKey]uint64
	committedAtTick map[uint64]uint64
	commitLatencies []uint64

	// Reused per-step buffers (read-only for callers)
	idCache []int
	viewBuf []raft.NodeStateView
}

func New(nodeCount int, seed int64) *Simulator {
	if nodeCount < 1 {
		nodeCount = 1
	}
	s := &Simulator{
		Seed:                 seed,
		NodeCount:            nodeCount,
		CurrentTick:          0,
		Nodes:                make(map[int]*raft.Node, nodeCount),
		Queue:                make(PriorityQueue, 0),
		RNG:                  rand.New(rand.NewSource(seed)),
		Inv:                  raft.NewInvariants(),
		Oracle:               NewInvariantOracle(),
		DropRate:             0.0,
		MaxDelayTicks:        5,
		ReorderRate:          0.0,
		ReorderExtraTicks:    12,
		DuplicateRate:        0.0,
		Partitions:           make(map[int]map[int]bool),
		ClockSkew:            make(map[int]float64, nodeCount),
		AutoTimers:           false,
		Timers:               DefaultTimerConfig(),
		AuditEveryStep:       true,
		FaultLog:             make([]FaultEventRecord, 0),
		electionGen:          make(map[int]uint64, nodeCount),
		heartbeatGen:         make(map[int]uint64, nodeCount),
		linkSendSeq:          make(map[linkKey]uint64),
		linkLastDeliveredSeq: make(map[linkKey]uint64),
		proposedAtTick:       make(map[entryKey]uint64),
		committedAtTick:      make(map[uint64]uint64),
		commitLatencies:      make([]uint64, 0),
	}
	heap.Init(&s.Queue)

	allIDs := make([]int, nodeCount)
	for i := 0; i < nodeCount; i++ {
		allIDs[i] = i
		s.ClockSkew[i] = 1.0
	}

	for i := 0; i < nodeCount; i++ {
		peers := make([]int, 0, nodeCount-1)
		for _, id := range allIDs {
			if id != i {
				peers = append(peers, id)
			}
		}
		node := raft.NewNode(i, peers, s, s.Inv)
		node.OnTimerReset = s.onNodeTimerReset
		node.OnApply = s.onNodeApply
		node.OnSnapshotInstall = s.onNodeSnapshotInstall
		node.OnLeaderElected = s.onNodeLeaderElected
		s.Nodes[i] = node
	}

	return s
}

// nodeIDs returns the node IDs in ascending order. The slice is cached and
// must not be modified; it is rebuilt whenever the Nodes map changes.
func (s *Simulator) nodeIDs() []int {
	if len(s.idCache) == len(s.Nodes) {
		valid := true
		for _, id := range s.idCache {
			if _, ok := s.Nodes[id]; !ok {
				valid = false
				break
			}
		}
		if valid {
			return s.idCache
		}
	}
	ids := make([]int, 0, len(s.Nodes))
	for id := range s.Nodes {
		ids = append(ids, id)
	}
	sort.Ints(ids)
	s.idCache = ids
	return ids
}

func (s *Simulator) pushEvent(ev *Event) {
	s.nextSeq++
	ev.Seq = s.nextSeq
	heap.Push(&s.Queue, ev)
}

func (s *Simulator) scaledDelay(nodeID int, baseTicks uint64) uint64 {
	rate := s.ClockSkew[nodeID]
	if rate <= 0 {
		rate = 1.0
	}
	scaled := uint64(math.Round(float64(baseTicks) / rate))
	if scaled < 1 {
		scaled = 1
	}
	return scaled
}

func (s *Simulator) scheduleElectionTimer(nodeID int) {
	if !s.AutoTimers {
		return
	}
	node, ok := s.Nodes[nodeID]
	if !ok || node.IsDead {
		return
	}
	s.electionGen[nodeID]++
	gen := s.electionGen[nodeID]

	minT := s.Timers.ElectionTimeoutMin
	maxT := s.Timers.ElectionTimeoutMax
	if minT < 1 {
		minT = 1
	}
	if maxT < minT {
		maxT = minT
	}
	span := int(maxT - minT + 1)
	base := minT + uint64(s.RNG.Intn(span))
	delay := s.scaledDelay(nodeID, base)

	s.pushEvent(&Event{
		DeliveryTick: s.CurrentTick + delay,
		Kind:         EventElectionTimeout,
		NodeID:       nodeID,
		TimerGen:     gen,
	})
}

func (s *Simulator) scheduleHeartbeatTimer(nodeID int) {
	if !s.AutoTimers {
		return
	}
	node, ok := s.Nodes[nodeID]
	if !ok || node.IsDead {
		return
	}
	s.heartbeatGen[nodeID]++
	gen := s.heartbeatGen[nodeID]

	interval := s.Timers.HeartbeatInterval
	if interval < 1 {
		interval = 1
	}
	delay := s.scaledDelay(nodeID, interval)

	s.pushEvent(&Event{
		DeliveryTick: s.CurrentTick + delay,
		Kind:         EventHeartbeatTick,
		NodeID:       nodeID,
		TimerGen:     gen,
	})
}

func (s *Simulator) onNodeTimerReset(nodeID int) {
	if s.AutoTimers {
		s.scheduleElectionTimer(nodeID)
	}
}

func (s *Simulator) onNodeLeaderElected(nodeID int, term uint64) {
	s.Oracle.RecordLeaderElection(s.CurrentTick, nodeID, term)
	if s.AutoTimers {
		// Cancel election timeout for leader and start periodic heartbeats
		s.electionGen[nodeID]++
		s.scheduleHeartbeatTimer(nodeID)
	}
}

func (s *Simulator) onNodeApply(nodeID int, term uint64, entry raft.LogEntry, digest string) {
	s.Oracle.RecordApply(s.CurrentTick, nodeID, term, entry, digest)
	if _, recorded := s.committedAtTick[entry.Index]; !recorded {
		s.committedAtTick[entry.Index] = s.CurrentTick
		ek := entryKey{index: entry.Index, term: entry.Term}
		if propTick, ok := s.proposedAtTick[ek]; ok && s.CurrentTick >= propTick {
			s.commitLatencies = append(s.commitLatencies, s.CurrentTick-propTick)
		}
	}
}

func (s *Simulator) onNodeSnapshotInstall(nodeID int, snap raft.Snapshot) {
	s.Oracle.RecordSnapshotInstall(s.CurrentTick, nodeID, snap)
}

// EnableTimers turns on virtual discrete-event election and heartbeat timers for all nodes.
func (s *Simulator) EnableTimers(cfg TimerConfig) {
	if cfg.ElectionTimeoutMin == 0 {
		cfg = DefaultTimerConfig()
	}
	s.Timers = cfg
	s.AutoTimers = true
	for _, id := range s.nodeIDs() {
		if !s.Nodes[id].IsDead {
			s.scheduleElectionTimer(id)
		}
	}
}

// SetClockSkew sets a node's virtual clock rate multiplier (clamped to [0.25, 4.0]).
// Values > 1.0 run faster (triggering earlier timeouts); values < 1.0 run slower.
func (s *Simulator) SetClockSkew(nodeID int, rate float64) {
	if rate < 0.25 {
		rate = 0.25
	}
	if rate > 4.0 {
		rate = 4.0
	}
	s.ClockSkew[nodeID] = rate
}

// RandomizeClockSkew deterministically assigns each node a clock rate in [1-maxSkew, 1+maxSkew].
func (s *Simulator) RandomizeClockSkew(maxSkew float64) {
	if maxSkew <= 0 {
		return
	}
	if maxSkew > 0.75 {
		maxSkew = 0.75
	}
	for _, id := range s.nodeIDs() {
		delta := (s.RNG.Float64()*2.0 - 1.0) * maxSkew
		s.SetClockSkew(id, 1.0+delta)
	}
}

// SetSnapshotThreshold configures automatic log compaction threshold on every node.
func (s *Simulator) SetSnapshotThreshold(threshold uint64) {
	s.SnapshotThreshold = threshold
	for _, id := range s.nodeIDs() {
		s.Nodes[id].SnapshotThreshold = threshold
	}
}

// CompactNode forces immediate log compaction up to LastApplied on the specified node.
func (s *Simulator) CompactNode(nodeID int) error {
	node, ok := s.Nodes[nodeID]
	if !ok {
		return fmt.Errorf("unknown node %d", nodeID)
	}
	view := node.Status()
	return node.CompactLog(view.LastApplied)
}

// Send enqueues an RPC message with simulated latency, partitions, drops, reordering, and duplication.
func (s *Simulator) Send(msg raft.RPCMessage) {
	// 1. Partition Check (bidirectional or asymmetric)
	if s.isBlocked(msg.From, msg.To) {
		s.TotalDropped++
		s.TotalPartitionDropped++
		return
	}

	// 2. Randomized Drop Check
	if s.DropRate > 0 && s.RNG.Float64() < s.DropRate {
		s.TotalDropped++
		s.TotalRandomDropped++
		return
	}

	// 3. Base Jitter Delay
	delay := uint64(1)
	if s.MaxDelayTicks > 1 {
		delay = 1 + uint64(s.RNG.Intn(int(s.MaxDelayTicks)))
	}

	// 4. Packet Reordering Delay Spike
	if s.ReorderRate > 0 && s.RNG.Float64() < s.ReorderRate {
		extra := s.ReorderExtraTicks
		if extra < 2 {
			extra = 2
		}
		delay += 1 + uint64(s.RNG.Intn(int(extra)))
		s.TotalReordered++
	}

	lk := linkKey{from: msg.From, to: msg.To}
	s.linkSendSeq[lk]++
	sendSeq := s.linkSendSeq[lk]

	s.pushEvent(&Event{
		DeliveryTick: s.CurrentTick + delay,
		Kind:         EventRPC,
		SendSeq:      sendSeq,
		Msg:          msg,
	})

	// 5. Packet Duplication
	if s.DuplicateRate > 0 && s.RNG.Float64() < s.DuplicateRate {
		dupSpan := s.MaxDelayTicks + s.ReorderExtraTicks
		if dupSpan < 2 {
			dupSpan = 2
		}
		dupDelay := 1 + uint64(s.RNG.Intn(int(dupSpan)))
		s.TotalDuplicated++
		s.pushEvent(&Event{
			DeliveryTick: s.CurrentTick + dupDelay,
			Kind:         EventRPC,
			SendSeq:      sendSeq,
			IsDuplicate:  true,
			Msg:          msg,
		})
	}
}

func (s *Simulator) isBlocked(from, to int) bool {
	if blockedTo, ok := s.Partitions[from]; ok {
		if blockedTo[to] {
			return true
		}
	}
	return false
}

// SetPartition isolates groupA from groupB bidirectionally.
func (s *Simulator) SetPartition(groupA, groupB []int) {
	s.SetAsymmetricPartition(groupA, groupB)
	s.SetAsymmetricPartition(groupB, groupA)
}

// SetAsymmetricPartition blocks traffic strictly from fromGroup -> toGroup while keeping toGroup -> fromGroup open.
func (s *Simulator) SetAsymmetricPartition(fromGroup, toGroup []int) {
	for _, a := range fromGroup {
		if s.Partitions[a] == nil {
			s.Partitions[a] = make(map[int]bool)
		}
		for _, b := range toGroup {
			if a == b {
				continue
			}
			s.Partitions[a][b] = true
		}
	}
}

// HealLink restores connectivity on the directed link from -> to.
func (s *Simulator) HealLink(from, to int) {
	if blockedTo, ok := s.Partitions[from]; ok {
		delete(blockedTo, to)
	}
}

// ClearPartitions restores full network connectivity across all nodes.
func (s *Simulator) ClearPartitions() {
	s.Partitions = make(map[int]map[int]bool)
}

// CrashNode halts a node while keeping its durable Raft log and snapshot intact.
func (s *Simulator) CrashNode(nodeID int) {
	node, ok := s.Nodes[nodeID]
	if !ok {
		return
	}
	node.Crash()
	s.electionGen[nodeID]++
	s.heartbeatGen[nodeID]++
}

// RecoverNode restarts a previously crashed node and re-arms its virtual election timer.
func (s *Simulator) RecoverNode(nodeID int) {
	node, ok := s.Nodes[nodeID]
	if !ok {
		return
	}
	node.Recover()
	// Recover calls OnTimerReset if AutoTimers is enabled.
}

// ScheduleFault enqueues a deterministic fault injection at the specified virtual tick.
func (s *Simulator) ScheduleFault(tick uint64, fault ScheduledFault) {
	fCopy := fault
	fCopy.GroupA = append([]int(nil), fault.GroupA...)
	fCopy.GroupB = append([]int(nil), fault.GroupB...)
	s.pushEvent(&Event{
		DeliveryTick: tick,
		Kind:         EventFaultAction,
		Fault:        &fCopy,
	})
}

func (s *Simulator) executeFault(f *ScheduledFault) {
	if f == nil {
		return
	}
	desc := f.Description
	switch f.Type {
	case FaultPartition:
		s.SetPartition(f.GroupA, f.GroupB)
		if desc == "" {
			desc = fmt.Sprintf("bidirectional partition %v <-> %v", f.GroupA, f.GroupB)
		}
	case FaultAsymmetricPartition:
		s.SetAsymmetricPartition(f.GroupA, f.GroupB)
		if desc == "" {
			desc = fmt.Sprintf("asymmetric partition %v -x-> %v", f.GroupA, f.GroupB)
		}
	case FaultHeal:
		s.ClearPartitions()
		if desc == "" {
			desc = "healed all network partitions"
		}
	case FaultCrashNode:
		s.CrashNode(f.NodeID)
		if desc == "" {
			desc = fmt.Sprintf("crashed node %d", f.NodeID)
		}
	case FaultRecoverNode:
		s.RecoverNode(f.NodeID)
		if desc == "" {
			desc = fmt.Sprintf("recovered node %d", f.NodeID)
		}
	case FaultSetDropRate:
		s.DropRate = f.FloatValue
		if desc == "" {
			desc = fmt.Sprintf("set packet drop rate to %.2f", f.FloatValue)
		}
	case FaultSetClockSkew:
		s.SetClockSkew(f.NodeID, f.FloatValue)
		if desc == "" {
			desc = fmt.Sprintf("set node %d clock rate to %.2fx", f.NodeID, f.FloatValue)
		}
	case FaultCompactNode:
		_ = s.CompactNode(f.NodeID)
		if desc == "" {
			desc = fmt.Sprintf("compacted log on node %d", f.NodeID)
		}
	}

	s.FaultLog = append(s.FaultLog, FaultEventRecord{
		Tick:        s.CurrentTick,
		Type:        string(f.Type),
		Description: desc,
	})
}

// ProposeOnLeader submits a command to the current highest-term leader and records commit latency timing.
func (s *Simulator) ProposeOnLeader(cmd string) (uint64, int, bool) {
	leader := s.GetLeader()
	if leader == nil {
		return 0, -1, false
	}
	term := leader.Status().CurrentTerm
	idx, ok := leader.Propose(cmd)
	if !ok {
		return 0, -1, false
	}
	s.proposedOps++
	ek := entryKey{index: idx, term: term}
	if _, exists := s.proposedAtTick[ek]; !exists {
		s.proposedAtTick[ek] = s.CurrentTick
	}
	return idx, leader.ID, true
}

// Step advances to the next scheduled event in virtual time.
func (s *Simulator) Step() bool {
	if s.Queue.Len() == 0 {
		return false
	}

	ev := heap.Pop(&s.Queue).(*Event)
	if ev.DeliveryTick > s.CurrentTick {
		s.CurrentTick = ev.DeliveryTick
	}

	stateChanged := false

	switch ev.Kind {
	case EventFaultAction:
		s.executeFault(ev.Fault)
		stateChanged = true

	case EventElectionTimeout:
		if ev.TimerGen != s.electionGen[ev.NodeID] {
			return true
		}
		node, exists := s.Nodes[ev.NodeID]
		if !exists {
			return true
		}
		view := node.Status()
		if view.IsDead || view.Role == raft.Leader {
			return true
		}
		node.StartElection()
		stateChanged = true

	case EventHeartbeatTick:
		if ev.TimerGen != s.heartbeatGen[ev.NodeID] {
			return true
		}
		node, exists := s.Nodes[ev.NodeID]
		if !exists {
			return true
		}
		view := node.Status()
		if view.IsDead || view.Role != raft.Leader {
			return true
		}
		node.BroadcastHeartbeats()
		s.scheduleHeartbeatTimer(ev.NodeID)
		stateChanged = true

	case EventRPC:
		targetNode, exists := s.Nodes[ev.Msg.To]
		if !exists {
			return true
		}
		if targetNode.Status().IsDead {
			return true
		}

		s.TotalDelivered++
		if !ev.IsDuplicate && ev.SendSeq > 0 {
			lk := linkKey{from: ev.Msg.From, to: ev.Msg.To}
			if ev.SendSeq < s.linkLastDeliveredSeq[lk] {
				s.TotalOutOfOrder++
			} else {
				s.linkLastDeliveredSeq[lk] = ev.SendSeq
			}
		}

		switch payload := ev.Msg.Payload.(type) {
		case raft.RequestVoteArgs:
			reply := targetNode.HandleRequestVote(payload)
			s.Send(raft.RPCMessage{
				From:    ev.Msg.To,
				To:      ev.Msg.From,
				Payload: reply,
			})

		case raft.RequestVoteReply:
			targetNode.HandleVoteReply(payload, ev.Msg.From)

		case raft.AppendEntriesArgs:
			reply := targetNode.HandleAppendEntries(payload)
			s.Send(raft.RPCMessage{
				From:    ev.Msg.To,
				To:      ev.Msg.From,
				Payload: reply,
			})

		case raft.AppendEntriesReply:
			targetNode.HandleAppendEntriesReply(payload, ev.Msg.From)

		case raft.InstallSnapshotArgs:
			reply := targetNode.HandleInstallSnapshot(payload)
			s.Send(raft.RPCMessage{
				From:    ev.Msg.To,
				To:      ev.Msg.From,
				Payload: reply,
			})

		case raft.InstallSnapshotReply:
			targetNode.HandleInstallSnapshotReply(payload, ev.Msg.From)
		}
		stateChanged = true
	}

	if stateChanged && s.AuditEveryStep {
		_ = s.Oracle.Audit(s.CurrentTick, s.auditViews(), false)
	}

	return true
}

// RunUntil runs events up to maxTicks (or until the event queue drains).
func (s *Simulator) RunUntil(maxTicks uint64) {
	for s.Queue.Len() > 0 {
		if s.Queue[0].DeliveryTick > maxTicks {
			if maxTicks > s.CurrentTick {
				s.CurrentTick = maxTicks
			}
			return
		}
		s.Step()
	}
}

// RunFor advances simulation by deltaTicks from CurrentTick.
func (s *Simulator) RunFor(deltaTicks uint64) {
	s.RunUntil(s.CurrentTick + deltaTicks)
}

// NodeViews returns race-free snapshots of all nodes in deterministic ascending ID order.
func (s *Simulator) NodeViews() []raft.NodeStateView {
	ids := s.nodeIDs()
	views := make([]raft.NodeStateView, len(ids))
	for i, id := range ids {
		views[i] = s.Nodes[id].StateSnapshot()
	}
	return views
}

// auditViews refreshes the simulator's reusable per-step view buffer. The
// oracle copies whatever it keeps, so the buffer can be overwritten next step.
func (s *Simulator) auditViews() []raft.NodeStateView {
	ids := s.nodeIDs()
	if cap(s.viewBuf) < len(ids) {
		s.viewBuf = make([]raft.NodeStateView, len(ids))
	}
	s.viewBuf = s.viewBuf[:len(ids)]
	for i, id := range ids {
		s.Nodes[id].SnapshotInto(&s.viewBuf[i])
	}
	return s.viewBuf
}

// GetLeader returns the currently elected leader with the highest term, deterministically breaking ties by ID.
func (s *Simulator) GetLeader() *raft.Node {
	var bestLeader *raft.Node
	var bestTerm uint64
	for _, id := range s.nodeIDs() {
		n := s.Nodes[id]
		view := n.Status()
		if view.Role == raft.Leader && !view.IsDead {
			if bestLeader == nil || view.CurrentTerm > bestTerm {
				bestLeader = n
				bestTerm = view.CurrentTerm
			}
		}
	}
	return bestLeader
}

// GetLeaderForGroup returns the highest-term living leader within a specified set of node IDs.
func (s *Simulator) GetLeaderForGroup(ids []int) *raft.Node {
	sortedIDs := append([]int(nil), ids...)
	sort.Ints(sortedIDs)

	var bestLeader *raft.Node
	var bestTerm uint64
	for _, id := range sortedIDs {
		n, ok := s.Nodes[id]
		if !ok {
			continue
		}
		view := n.Status()
		if view.Role == raft.Leader && !view.IsDead {
			if bestLeader == nil || view.CurrentTerm > bestTerm {
				bestLeader = n
				bestTerm = view.CurrentTerm
			}
		}
	}
	return bestLeader
}

// VerifyInvariants runs an exhaustive audit of all five Raft safety properties and returns any violation error.
func (s *Simulator) VerifyInvariants() error {
	if err := s.Oracle.Audit(s.CurrentTick, s.NodeViews(), true); err != nil {
		return err
	}
	return s.Oracle.FirstError()
}

// CheckLogConsistency verifies snapshot-aware log and state digest consistency across all surviving nodes.
func (s *Simulator) CheckLogConsistency() error {
	views := s.NodeViews()
	alive := make([]raft.NodeStateView, 0, len(views))
	for _, v := range views {
		if !v.IsDead {
			alive = append(alive, v)
		}
	}

	for i := 0; i < len(alive); i++ {
		for j := i + 1; j < len(alive); j++ {
			a, b := alive[i], alive[j]

			// Snapshot boundary digest check
			if a.SnapshotIndex > 0 && a.SnapshotIndex == b.SnapshotIndex {
				if a.SnapshotTerm != b.SnapshotTerm || a.SnapshotDigest != b.SnapshotDigest {
					return fmt.Errorf("snapshot divergence between node %d and node %d at index %d",
						a.ID, b.ID, a.SnapshotIndex)
				}
			}

			// Applied digest check when both nodes reached the exact same LastApplied
			if a.LastApplied > 0 && a.LastApplied == b.LastApplied && a.AppliedDigest != b.AppliedDigest {
				return fmt.Errorf("state machine digest divergence between node %d and node %d at applied index %d",
					a.ID, b.ID, a.LastApplied)
			}

			// Overlapping live log prefix check
			startIdx := a.SnapshotIndex
			if b.SnapshotIndex > startIdx {
				startIdx = b.SnapshotIndex
			}
			startIdx++

			endIdx := a.LastLogIndex
			if b.LastLogIndex < endIdx {
				endIdx = b.LastLogIndex
			}

			for idx := startIdx; idx <= endIdx; idx++ {
				ea := a.Log[idx-a.SnapshotIndex]
				eb := b.Log[idx-b.SnapshotIndex]
				if ea.Term != eb.Term || ea.Command != eb.Command {
					return fmt.Errorf("log divergence between node %d and node %d at index %d", a.ID, b.ID, idx)
				}
			}
		}
	}
	return nil
}
