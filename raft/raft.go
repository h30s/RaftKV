// Package raft implements the Raft consensus algorithm from scratch.
//
// The Node type is the central state machine. Callers interact with it by:
//   - Calling Submit() to propose new log entries (leader only, or forwarded).
//   - Reading from the ApplyChannel to receive committed, ordered entries.
//   - Calling InstallApplicationSnapshot() after serializing application state.
//
// All exported methods are safe for concurrent use. Internal state is
// protected by a single mutex; long-running operations (RPC calls to peers)
// are performed outside the lock.
package raft

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand"
	"os"
	"sync"
	"time"

	"github.com/saurav-1907/raftkv/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// Role is the current state of a Raft node.
type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	default:
		return "unknown"
	}
}

const (
	electionTimeoutMin = 150 * time.Millisecond
	electionTimeoutMax = 300 * time.Millisecond

	heartbeatInterval = 50 * time.Millisecond
)

// AppliedEntry is what the state machine receives after a log entry commits.
type AppliedEntry struct {
	Index    uint64
	Term     uint64
	Data     []byte
	Snapshot bool
}

// SnapshotMeta describes the snapshot the Raft layer is installing or saving.
type SnapshotMeta struct {
	LastIncludedIndex uint64
	LastIncludedTerm  uint64
	Data              []byte
}

// Node is a single Raft peer. It handles election, log replication, and
// snapshot installation entirely on its own goroutines.
type Node struct {
	mu sync.Mutex

	id            string
	advertiseAddr string
	peers         []string

	currentTerm uint64
	votedFor    string
	log         *RaftLog

	commitIndex uint64
	lastApplied uint64
	role        Role
	leaderAddr  string

	nextIndex       map[string]uint64
	matchIndex      map[string]uint64
	leaderNoopIndex uint64

	applyCh chan AppliedEntry
	storage Storage

	electionTimer *time.Timer

	peerClients map[string]pb.RaftClient
	peerConns   map[string]*grpc.ClientConn

	stop     chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup

	logger          *slog.Logger
	startupSnapshot *pb.SnapshotState
}

// NewNode creates a Raft node and restores any previously persisted state.
// It does not start the node; call Start() for that.
func NewNode(id string, advertiseAddr string, peers []string, storage Storage) (*Node, error) {
	n := &Node{
		id:            id,
		advertiseAddr: advertiseAddr,
		peers:         peers,
		storage:       storage,
		applyCh:       make(chan AppliedEntry, 4096),
		peerClients:   make(map[string]pb.RaftClient),
		peerConns:     make(map[string]*grpc.ClientConn),
		nextIndex:     make(map[string]uint64),
		matchIndex:    make(map[string]uint64),
		stop:          make(chan struct{}),
		logger:        slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo})).With("node", id),
	}

	ps, err := storage.LoadPersistentState()
	if err != nil {
		return nil, fmt.Errorf("load persistent state: %w", err)
	}
	n.currentTerm = ps.CurrentTerm
	n.votedFor = ps.VotedFor
	n.log = newRaftLog(ps.LogEntries, ps.SnapshotMeta)

	if ps.SnapshotMeta != nil {
		n.commitIndex = ps.SnapshotMeta.LastIncludedIndex
		n.lastApplied = ps.SnapshotMeta.LastIncludedIndex
	}

	snap, err := storage.LoadSnapshot()
	if err != nil {
		return nil, fmt.Errorf("load snapshot: %w", err)
	}
	n.startupSnapshot = snap
	if snap != nil && snap.LastIncludedIndex > n.log.snapshotIndex() {
		n.log.installSnapshot(snap.LastIncludedIndex, snap.LastIncludedTerm)
		n.commitIndex = snap.LastIncludedIndex
		n.lastApplied = snap.LastIncludedIndex
	}

	return n, nil
}

// Start launches the node's background goroutines. It must be called once.
func (n *Node) Start() {
	n.mu.Lock()
	n.role = Follower
	n.electionTimer = time.NewTimer(n.randomElectionTimeout())
	n.mu.Unlock()

	n.wg.Add(2)
	go n.runElectionTimer()
	go n.applyLoop()

	if n.startupSnapshot != nil {
		n.applyCh <- AppliedEntry{
			Index:    n.startupSnapshot.LastIncludedIndex,
			Term:     n.startupSnapshot.LastIncludedTerm,
			Data:     n.startupSnapshot.Data,
			Snapshot: true,
		}
	}
}

// Stop shuts down the node cleanly. Safe to call more than once.
func (n *Node) Stop() {
	n.stopOnce.Do(func() {
		close(n.stop)
		n.wg.Wait()
		n.closePeerConnections()
	})
}

// ApplyChannel returns the channel on which committed entries are delivered
// to the application (in index order, no gaps).
func (n *Node) ApplyChannel() <-chan AppliedEntry {
	return n.applyCh
}

// Submit proposes a new command to the Raft cluster. It returns the log index
// and term assigned to the entry, or an error if this node is not the leader.
// The caller must wait for the entry to appear on ApplyChannel before
// treating the write as durable.
func (n *Node) Submit(data []byte) (index uint64, term uint64, err error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.role != Leader {
		return 0, 0, fmt.Errorf("not leader; current leader is %q", n.leaderAddr)
	}

	entry := &pb.Entry{
		Index: n.log.nextIndex(),
		Term:  n.currentTerm,
		Data:  data,
	}
	n.log.append(entry)

	if err := n.savePersistentState(); err != nil {
		n.log.truncateTo(entry.Index - 1)
		return 0, 0, fmt.Errorf("persist log entry: %w", err)
	}

	n.matchIndex[n.id] = entry.Index
	go n.sendHeartbeats()

	return entry.Index, entry.Term, nil
}

// ReadIndex implements the ReadIndex read protocol (Raft §6.4). The leader
// first confirms that it still owns a quorum, then returns the commit index
// that the state machine must apply through before serving the read.
//
// Returns an error if this node is not the leader.
func (n *Node) ReadIndex(ctx context.Context) (uint64, error) {
	n.mu.Lock()
	if n.role != Leader {
		leaderAddr := n.leaderAddr
		n.mu.Unlock()
		return 0, fmt.Errorf("not leader; current leader is %q", leaderAddr)
	}
	leaderTerm := n.currentTerm
	n.mu.Unlock()

	if err := n.confirmLeadership(ctx, leaderTerm); err != nil {
		return 0, err
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	if n.role != Leader || n.currentTerm != leaderTerm {
		return 0, fmt.Errorf("not leader; current leader is %q", n.leaderAddr)
	}
	if n.leaderNoopIndex > 0 && n.commitIndex < n.leaderNoopIndex {
		return 0, fmt.Errorf("leader has not committed an entry in its term")
	}

	return n.commitIndex, nil
}

// LeaderAddr returns the advertised client address of the last known leader.
func (n *Node) LeaderAddr() string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.leaderAddr
}

// IsLeader reports whether this node currently believes itself to be leader.
func (n *Node) IsLeader() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.role == Leader
}

// InstallApplicationSnapshot tells the Raft layer to compact the log up to
// (and including) the given index, using the provided serialized state machine
// snapshot. This is called by the KV store after it has serialized its state.
func (n *Node) InstallApplicationSnapshot(meta SnapshotMeta) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	if meta.LastIncludedIndex <= n.log.snapshotIndex() {
		return nil
	}

	n.log.compactThrough(meta.LastIncludedIndex, meta.LastIncludedTerm)

	snap := &pb.SnapshotState{
		LastIncludedIndex: meta.LastIncludedIndex,
		LastIncludedTerm:  meta.LastIncludedTerm,
		Data:              meta.Data,
	}
	if err := n.storage.SaveSnapshot(snap); err != nil {
		return fmt.Errorf("save snapshot: %w", err)
	}
	return n.savePersistentState()
}

// HandleRequestVote processes an incoming RequestVote RPC (§5.2, §5.4).
func (n *Node) HandleRequestVote(req *pb.RequestVoteRequest) *pb.RequestVoteResponse {
	n.mu.Lock()
	defer n.mu.Unlock()

	resp := &pb.RequestVoteResponse{Term: n.currentTerm}

	if req.Term > n.currentTerm {
		n.becomeFollower(req.Term, "")
		resp.Term = n.currentTerm
	}

	if req.Term < n.currentTerm {

		resp.VoteGranted = false
		return resp
	}

	alreadyVotedForSomeoneElse := n.votedFor != "" && n.votedFor != req.CandidateId
	if alreadyVotedForSomeoneElse {
		resp.VoteGranted = false
		return resp
	}

	if !n.candidateLogIsUpToDate(req.LastLogTerm, req.LastLogIndex) {
		resp.VoteGranted = false
		return resp
	}

	n.votedFor = req.CandidateId
	if err := n.savePersistentState(); err != nil {
		n.logger.Error("failed to persist vote", "err", err)
		resp.VoteGranted = false
		return resp
	}

	n.resetElectionTimer()

	resp.VoteGranted = true
	resp.Term = n.currentTerm
	return resp
}

// HandleAppendEntries processes an incoming AppendEntries RPC (§5.2, §5.3).
func (n *Node) HandleAppendEntries(req *pb.AppendEntriesRequest) *pb.AppendEntriesResponse {
	n.mu.Lock()
	defer n.mu.Unlock()

	resp := &pb.AppendEntriesResponse{Term: n.currentTerm, XTerm: -1}

	if req.Term > n.currentTerm {
		n.becomeFollower(req.Term, req.LeaderId)
		resp.Term = n.currentTerm
	}

	if req.Term < n.currentTerm {

		return resp
	}

	n.resetElectionTimer()
	n.leaderAddr = req.LeaderId
	if n.role != Follower {

		n.becomeFollower(req.Term, req.LeaderId)
	}

	if req.PrevLogIndex > 0 {
		prevLogTerm, ok := n.log.termAt(req.PrevLogIndex)
		if !ok {

			resp.Success = false
			resp.XLen = n.log.nextIndex() - 1
			return resp
		}
		if prevLogTerm != req.PrevLogTerm {

			resp.Success = false
			resp.XTerm = int64(prevLogTerm)
			resp.XIndex = n.log.firstIndexOfTerm(prevLogTerm)
			return resp
		}
	}

	for _, incoming := range req.Entries {
		if incoming.Index <= n.log.snapshotIndex() {
			continue
		}

		existing := n.log.entryAt(incoming.Index)
		if existing != nil && existing.Term != incoming.Term {

			n.log.truncateTo(incoming.Index - 1)
		}
		if n.log.entryAt(incoming.Index) == nil {
			if incoming.Index != n.log.nextIndex() {
				resp.Success = false
				resp.XLen = n.log.nextIndex() - 1
				return resp
			}
			n.log.append(incoming)
		}
	}

	if len(req.Entries) > 0 {
		if err := n.savePersistentState(); err != nil {
			n.logger.Error("failed to persist log after AppendEntries", "err", err)
			resp.Success = false
			return resp
		}
	}

	if req.LeaderCommit > n.commitIndex {
		lastNewIndex := n.log.lastIndex()
		if req.LeaderCommit < lastNewIndex {
			n.commitIndex = req.LeaderCommit
		} else {
			n.commitIndex = lastNewIndex
		}
	}

	resp.Success = true
	return resp
}

// HandleInstallSnapshot processes an incoming InstallSnapshot RPC (§7).
func (n *Node) HandleInstallSnapshot(req *pb.InstallSnapshotRequest) *pb.InstallSnapshotResponse {
	n.mu.Lock()
	defer n.mu.Unlock()

	resp := &pb.InstallSnapshotResponse{Term: n.currentTerm}

	if req.Term > n.currentTerm {
		n.becomeFollower(req.Term, req.LeaderId)
		resp.Term = n.currentTerm
	}

	if req.Term < n.currentTerm {
		return resp
	}

	n.resetElectionTimer()
	n.leaderAddr = req.LeaderId
	if n.role != Follower {
		n.becomeFollower(req.Term, req.LeaderId)
	}

	if req.LastIncludedIndex <= n.log.snapshotIndex() {
		return resp
	}

	snap := &pb.SnapshotState{
		LastIncludedIndex: req.LastIncludedIndex,
		LastIncludedTerm:  req.LastIncludedTerm,
		Data:              req.Data,
	}
	if err := n.storage.SaveSnapshot(snap); err != nil {
		n.logger.Error("failed to save received snapshot", "err", err)
		return resp
	}

	shouldApplySnapshot := req.LastIncludedIndex > n.lastApplied
	n.log.installSnapshot(req.LastIncludedIndex, req.LastIncludedTerm)
	if n.commitIndex < req.LastIncludedIndex {
		n.commitIndex = req.LastIncludedIndex
	}
	if n.lastApplied < req.LastIncludedIndex {
		n.lastApplied = req.LastIncludedIndex
	}

	if shouldApplySnapshot {
		n.applyCh <- AppliedEntry{
			Index:    req.LastIncludedIndex,
			Term:     req.LastIncludedTerm,
			Data:     req.Data,
			Snapshot: true,
		}
	}

	if err := n.savePersistentState(); err != nil {
		n.logger.Error("failed to persist state after snapshot install", "err", err)
	}

	return resp
}

func (n *Node) runElectionTimer() {
	defer n.wg.Done()

	heartbeatTicker := time.NewTicker(heartbeatInterval)
	defer heartbeatTicker.Stop()

	for {
		select {
		case <-n.stop:
			return

		case <-n.electionTimer.C:
			n.mu.Lock()
			role := n.role
			n.mu.Unlock()

			if role != Leader {
				go n.startElection()
			}

		case <-heartbeatTicker.C:
			n.mu.Lock()
			role := n.role
			n.mu.Unlock()

			if role == Leader {
				go n.sendHeartbeats()
			}
		}
	}
}

func (n *Node) applyLoop() {
	defer n.wg.Done()

	for {
		select {
		case <-n.stop:
			return
		case <-time.After(5 * time.Millisecond):
			n.maybeApplyEntries()
		}
	}
}

func (n *Node) maybeApplyEntries() {
	n.mu.Lock()

	toApply := make([]*pb.Entry, 0)
	for i := n.lastApplied + 1; i <= n.commitIndex; i++ {
		entry := n.log.entryAt(i)
		if entry == nil {

			break
		}
		toApply = append(toApply, entry)
	}

	n.mu.Unlock()

	for _, entry := range toApply {
		n.applyCh <- AppliedEntry{
			Index: entry.Index,
			Term:  entry.Term,
			Data:  entry.Data,
		}

		n.mu.Lock()
		n.lastApplied = entry.Index
		n.mu.Unlock()
	}
}

func (n *Node) startElection() {
	n.mu.Lock()

	n.currentTerm++
	n.role = Candidate
	n.votedFor = n.id
	n.leaderAddr = ""
	n.leaderNoopIndex = 0
	currentTerm := n.currentTerm
	lastLogIndex := n.log.lastIndex()
	lastLogTerm := n.log.lastTerm()
	peers := append([]string{}, n.peers...)

	if err := n.savePersistentState(); err != nil {
		n.logger.Error("failed to persist state at election start", "err", err)
		n.mu.Unlock()
		return
	}
	n.resetElectionTimer()
	n.mu.Unlock()

	n.logger.Info("starting election", "term", currentTerm)

	votesReceived := 1
	totalNodes := len(peers) + 1
	quorum := totalNodes/2 + 1

	if votesReceived >= quorum {
		n.mu.Lock()
		if n.role == Candidate && n.currentTerm == currentTerm {
			n.becomeLeader()
		}
		n.mu.Unlock()
		return
	}

	var voteMu sync.Mutex
	var wg sync.WaitGroup

	for _, peer := range peers {
		wg.Add(1)
		go func(peerAddr string) {
			defer wg.Done()

			client, err := n.getPeerClient(peerAddr)
			if err != nil {
				return
			}

			ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
			defer cancel()

			resp, err := client.RequestVote(ctx, &pb.RequestVoteRequest{
				Term:         currentTerm,
				CandidateId:  n.id,
				LastLogIndex: lastLogIndex,
				LastLogTerm:  lastLogTerm,
			})
			if err != nil {
				return
			}

			n.mu.Lock()
			defer n.mu.Unlock()

			if resp.Term > n.currentTerm {
				n.becomeFollower(resp.Term, "")
				return
			}

			if n.role != Candidate || n.currentTerm != currentTerm {
				return
			}

			if resp.VoteGranted {
				voteMu.Lock()
				votesReceived++
				won := votesReceived >= quorum
				voteMu.Unlock()

				if won {
					n.becomeLeader()
				}
			}
		}(peer)
	}

	wg.Wait()
}

func (n *Node) becomeLeader() {

	if n.role != Candidate {
		return
	}

	n.role = Leader
	n.leaderAddr = n.advertiseAddr

	n.logger.Info("became leader", "term", n.currentTerm)

	nextIdx := n.log.nextIndex()
	for _, peer := range n.peers {
		n.nextIndex[peer] = nextIdx
		n.matchIndex[peer] = 0
	}

	n.matchIndex[n.id] = n.log.lastIndex()

	noop := &pb.Entry{
		Index: n.log.nextIndex(),
		Term:  n.currentTerm,
	}
	n.log.append(noop)
	n.leaderNoopIndex = noop.Index
	n.matchIndex[n.id] = noop.Index
	if err := n.savePersistentState(); err != nil {
		n.logger.Error("failed to persist leader no-op entry", "err", err)
		n.log.truncateTo(noop.Index - 1)
		n.role = Follower
		n.leaderAddr = ""
		n.leaderNoopIndex = 0
		n.resetElectionTimer()
		return
	}

	go n.sendHeartbeats()
}

func (n *Node) becomeFollower(term uint64, leaderAddr string) {

	if term > n.currentTerm {
		n.currentTerm = term
		n.votedFor = ""
	}
	n.role = Follower
	n.leaderAddr = leaderAddr
	n.leaderNoopIndex = 0

	if err := n.savePersistentState(); err != nil {
		n.logger.Error("failed to persist state on follower transition", "err", err)
	}
	n.resetElectionTimer()
}

func (n *Node) sendHeartbeats() {
	n.mu.Lock()
	if n.role != Leader {
		n.mu.Unlock()
		return
	}
	peers := append([]string{}, n.peers...)
	currentTerm := n.currentTerm
	n.mu.Unlock()

	var wg sync.WaitGroup
	for _, peer := range peers {
		wg.Add(1)
		go func(peerAddr string) {
			defer wg.Done()
			n.replicateToPeer(peerAddr, currentTerm)
		}(peer)
	}
	wg.Wait()

	n.mu.Lock()
	if n.role == Leader && n.currentTerm == currentTerm {
		n.maybeAdvanceCommitIndex()
	}
	n.mu.Unlock()
}

func (n *Node) replicateToPeer(peerAddr string, leaderTerm uint64) bool {
	for {
		n.mu.Lock()
		if n.role != Leader || n.currentTerm != leaderTerm {
			n.mu.Unlock()
			return false
		}

		nextIdx := n.nextIndex[peerAddr]
		snapshotIdx := n.log.snapshotIndex()

		if nextIdx <= snapshotIdx {
			n.mu.Unlock()
			return n.sendSnapshot(peerAddr, leaderTerm)
		}

		prevLogIndex := nextIdx - 1
		prevLogTerm := uint64(0)
		if prevLogIndex > 0 {
			var ok bool
			prevLogTerm, ok = n.log.termAt(prevLogIndex)
			if !ok {
				n.mu.Unlock()
				return false
			}
		}

		entries := n.log.entriesFrom(nextIdx)
		leaderCommit := n.commitIndex
		leaderAddr := n.advertiseAddr
		n.mu.Unlock()

		client, err := n.getPeerClient(peerAddr)
		if err != nil {
			return false
		}

		ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
		resp, err := client.AppendEntries(ctx, &pb.AppendEntriesRequest{
			Term:         leaderTerm,
			LeaderId:     leaderAddr,
			PrevLogIndex: prevLogIndex,
			PrevLogTerm:  prevLogTerm,
			Entries:      entries,
			LeaderCommit: leaderCommit,
		})
		cancel()

		if err != nil {
			return false
		}

		n.mu.Lock()

		if resp.Term > n.currentTerm {
			n.becomeFollower(resp.Term, "")
			n.mu.Unlock()
			return false
		}

		if n.role != Leader || n.currentTerm != leaderTerm {
			n.mu.Unlock()
			return false
		}

		if resp.Success {
			if len(entries) > 0 {
				lastSent := entries[len(entries)-1].Index
				if lastSent >= n.matchIndex[peerAddr] {
					n.matchIndex[peerAddr] = lastSent
				}
				n.nextIndex[peerAddr] = n.matchIndex[peerAddr] + 1
			}
			n.mu.Unlock()
			return true
		}

		if resp.XTerm == -1 {

			n.nextIndex[peerAddr] = resp.XLen + 1
		} else {

			lastInTerm := n.log.lastIndexOfTerm(uint64(resp.XTerm))
			if lastInTerm != 0 {

				n.nextIndex[peerAddr] = lastInTerm + 1
			} else {

				n.nextIndex[peerAddr] = resp.XIndex
			}
		}

		if n.nextIndex[peerAddr] < 1 {
			n.nextIndex[peerAddr] = 1
		}
		n.mu.Unlock()

	}
}

func (n *Node) sendSnapshot(peerAddr string, leaderTerm uint64) bool {
	snap, err := n.storage.LoadSnapshot()
	if err != nil || snap == nil {
		return false
	}

	client, err := n.getPeerClient(peerAddr)
	if err != nil {
		return false
	}

	n.mu.Lock()
	leaderAddr := n.advertiseAddr
	n.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	resp, err := client.InstallSnapshot(ctx, &pb.InstallSnapshotRequest{
		Term:              leaderTerm,
		LeaderId:          leaderAddr,
		LastIncludedIndex: snap.LastIncludedIndex,
		LastIncludedTerm:  snap.LastIncludedTerm,
		Data:              snap.Data,
	})
	cancel()

	if err != nil {
		return false
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	if resp.Term > n.currentTerm {
		n.becomeFollower(resp.Term, "")
		return false
	}

	if snap.LastIncludedIndex >= n.matchIndex[peerAddr] {
		n.matchIndex[peerAddr] = snap.LastIncludedIndex
		n.nextIndex[peerAddr] = snap.LastIncludedIndex + 1
	}
	return true
}

func (n *Node) maybeAdvanceCommitIndex() {

	for idx := n.log.lastIndex(); idx > n.commitIndex; idx-- {
		entry := n.log.entryAt(idx)
		if entry == nil || entry.Term != n.currentTerm {

			continue
		}

		replicatedOn := 1
		for _, peer := range n.peers {
			if n.matchIndex[peer] >= idx {
				replicatedOn++
			}
		}

		totalNodes := len(n.peers) + 1
		quorum := totalNodes/2 + 1
		if replicatedOn >= quorum {
			n.commitIndex = idx
			return
		}
	}
}

func (n *Node) confirmLeadership(ctx context.Context, leaderTerm uint64) error {
	n.mu.Lock()
	if n.role != Leader || n.currentTerm != leaderTerm {
		leaderAddr := n.leaderAddr
		n.mu.Unlock()
		return fmt.Errorf("not leader; current leader is %q", leaderAddr)
	}
	peers := append([]string{}, n.peers...)
	totalNodes := len(peers) + 1
	quorum := totalNodes/2 + 1
	n.mu.Unlock()

	acks := 1
	var acksMu sync.Mutex
	var wg sync.WaitGroup

	for _, peer := range peers {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		wg.Add(1)
		go func(peerAddr string) {
			defer wg.Done()
			if n.replicateToPeer(peerAddr, leaderTerm) {
				acksMu.Lock()
				acks++
				acksMu.Unlock()
			}
		}(peer)
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-ctx.Done():
		return ctx.Err()
	case <-n.stop:
		return fmt.Errorf("node stopped")
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	if n.role != Leader || n.currentTerm != leaderTerm {
		return fmt.Errorf("not leader; current leader is %q", n.leaderAddr)
	}
	n.maybeAdvanceCommitIndex()

	acksMu.Lock()
	defer acksMu.Unlock()
	if acks < quorum {
		return fmt.Errorf("leader could not contact quorum")
	}
	return nil
}

func (n *Node) candidateLogIsUpToDate(candidateLastTerm, candidateLastIndex uint64) bool {

	ourLastIndex := n.log.lastIndex()
	ourLastTerm := n.log.lastTerm()

	if candidateLastTerm != ourLastTerm {
		return candidateLastTerm > ourLastTerm
	}
	return candidateLastIndex >= ourLastIndex
}

func (n *Node) resetElectionTimer() {

	if !n.electionTimer.Stop() {

		select {
		case <-n.electionTimer.C:
		default:
		}
	}
	n.electionTimer.Reset(n.randomElectionTimeout())
}

func (n *Node) randomElectionTimeout() time.Duration {
	spread := int64(electionTimeoutMax - electionTimeoutMin)
	return electionTimeoutMin + time.Duration(rand.Int63n(spread))
}

func (n *Node) savePersistentState() error {

	return n.storage.SavePersistentState(PersistentState{
		CurrentTerm:  n.currentTerm,
		VotedFor:     n.votedFor,
		LogEntries:   n.log.allEntries(),
		SnapshotMeta: n.log.snapshotMeta(),
	})
}

func (n *Node) getPeerClient(addr string) (pb.RaftClient, error) {
	n.mu.Lock()
	if client, ok := n.peerClients[addr]; ok {
		n.mu.Unlock()
		return client, nil
	}
	n.mu.Unlock()

	target := fmt.Sprintf("passthrough:///%s", addr)
	conn, err := grpc.NewClient(target, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}

	client := pb.NewRaftClient(conn)

	n.mu.Lock()

	if existing, ok := n.peerClients[addr]; ok {
		n.mu.Unlock()
		conn.Close()
		return existing, nil
	}
	n.peerClients[addr] = client
	n.peerConns[addr] = conn
	n.mu.Unlock()

	return client, nil
}

func (n *Node) closePeerConnections() {
	n.mu.Lock()
	defer n.mu.Unlock()
	for addr, conn := range n.peerConns {
		conn.Close()
		delete(n.peerConns, addr)
		delete(n.peerClients, addr)
	}
}

// PersistentState is what gets written to disk before any RPC response.
type PersistentState struct {
	CurrentTerm  uint64
	VotedFor     string
	LogEntries   []*pb.Entry
	SnapshotMeta *SnapshotMetaOnDisk
}

// SnapshotMetaOnDisk holds the metadata portion of a snapshot (no data bytes).
type SnapshotMetaOnDisk struct {
	LastIncludedIndex uint64
	LastIncludedTerm  uint64
}

// Storage is the interface for persisting Raft state.
// There is one implementation (DiskStorage) — this interface exists purely
// to make the tests able to inject a fast in-memory implementation.
type Storage interface {
	SavePersistentState(PersistentState) error
	LoadPersistentState() (PersistentState, error)
	SaveSnapshot(*pb.SnapshotState) error
	LoadSnapshot() (*pb.SnapshotState, error)
}
