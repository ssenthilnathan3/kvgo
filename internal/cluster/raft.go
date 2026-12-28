package cluster

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"time"

	pb "github.com/ssenthilnathan3/kvgo/proto"
)

var ErrNotLeader = errors.New("raft: node is not the leader")

type RaftTransport interface {
	PeerIDs() []string
	RequestVote(context.Context, string, *pb.VoteRequest) (*pb.VoteResponse, error)
	AppendEntries(context.Context, string, *pb.AppendRequest) (*pb.AppendResponse, error)
}

type RaftNode struct {
	mu sync.Mutex

	id        string
	transport RaftTransport
	apply     func(*pb.LogEntry) error

	currentTerm int64
	votedFor    string
	role        RoleType
	leaderID    string
	log         []*pb.LogEntry
	commitIndex int64
	lastApplied int64
	nextIndex   map[string]int64
	matchIndex  map[string]int64

	electionMin time.Duration
	electionMax time.Duration
	heartbeat   time.Duration
	resetCh     chan struct{}
	storage     RaftStorage
	failed      error
	pending     map[int64]chan error
}

func NewRaftNode(id string, transport RaftTransport, apply func(*pb.LogEntry) error) *RaftNode {
	node, err := NewRaftNodeWithStorage(id, transport, apply, nil)
	if err != nil {
		panic(err)
	}
	return node
}

func NewRaftNodeWithStorage(id string, transport RaftTransport, apply func(*pb.LogEntry) error, storage RaftStorage) (*RaftNode, error) {
	node := &RaftNode{
		id:          id,
		transport:   transport,
		apply:       apply,
		role:        Follower,
		log:         []*pb.LogEntry{{Index: 0, Term: 0}},
		nextIndex:   make(map[string]int64),
		matchIndex:  make(map[string]int64),
		electionMin: 300 * time.Millisecond,
		electionMax: 600 * time.Millisecond,
		heartbeat:   100 * time.Millisecond,
		resetCh:     make(chan struct{}, 1),
		storage:     storage,
		pending:     make(map[int64]chan error),
	}
	if storage == nil {
		return node, nil
	}

	state, err := storage.Load()
	if err != nil {
		return nil, err
	}
	if len(state.Log) > 0 {
		node.log = cloneEntries(state.Log)
	}
	if node.log[0].Index != 0 || node.log[0].Term != 0 {
		return nil, errors.New("raft: persisted log is missing sentinel entry")
	}
	node.currentTerm = state.CurrentTerm
	node.votedFor = state.VotedFor
	node.commitIndex = state.CommitIndex
	node.lastApplied = state.LastApplied
	if node.commitIndex >= int64(len(node.log)) || node.lastApplied > node.commitIndex {
		return nil, errors.New("raft: invalid persisted commit state")
	}
	return node, nil
}

func (r *RaftNode) persistLocked() error {
	if r.storage == nil {
		return nil
	}
	state := RaftPersistentState{
		CurrentTerm: r.currentTerm,
		VotedFor:    r.votedFor,
		Log:         cloneEntries(r.log),
		CommitIndex: r.commitIndex,
		LastApplied: r.lastApplied,
	}
	if err := r.storage.Save(state); err != nil {
		r.failed = err
		return err
	}
	return nil
}

func (r *RaftNode) Start(ctx context.Context) {
	go r.run(ctx)
}

func (r *RaftNode) run(ctx context.Context) {
	timer := time.NewTimer(r.electionTimeout())
	defer timer.Stop()
	ticker := time.NewTicker(r.heartbeat)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-r.resetCh:
			resetTimer(timer, r.electionTimeout())
		case <-timer.C:
			r.mu.Lock()
			leader := r.role == Leader
			r.mu.Unlock()
			if !leader {
				r.startElection(ctx)
			}
			resetTimer(timer, r.electionTimeout())
		case <-ticker.C:
			r.mu.Lock()
			leader := r.role == Leader
			r.mu.Unlock()
			if leader {
				r.replicateAll(ctx)
			}
		}
	}
}

func resetTimer(timer *time.Timer, timeout time.Duration) {
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	timer.Reset(timeout)
}

func (r *RaftNode) electionTimeout() time.Duration {
	return r.electionMin + time.Duration(rand.Int64N(int64(r.electionMax-r.electionMin)))
}

func (r *RaftNode) startElection(ctx context.Context) {
	r.mu.Lock()
	if r.failed != nil {
		r.mu.Unlock()
		return
	}
	r.role = Candidate
	r.currentTerm++
	term := r.currentTerm
	r.votedFor = r.id
	r.leaderID = ""
	last := cloneEntry(r.log[len(r.log)-1])
	if err := r.persistLocked(); err != nil {
		r.role = Follower
		r.mu.Unlock()
		return
	}
	r.mu.Unlock()

	peers := r.transport.PeerIDs()
	majority := (len(peers)+1)/2 + 1
	if majority == 1 {
		r.becomeLeader(term)
		return
	}

	votes := 1
	var votesMu sync.Mutex
	for _, peerID := range peers {
		peerID := peerID
		go func() {
			rpcCtx, cancel := context.WithTimeout(ctx, r.electionMin)
			defer cancel()
			resp, err := r.transport.RequestVote(rpcCtx, peerID, &pb.VoteRequest{
				Term: term, CandidateId: r.id, LastLogIndex: last.Index, LastLogTerm: last.Term,
			})
			if err != nil {
				return
			}
			r.mu.Lock()
			if resp.Term > r.currentTerm {
				r.becomeFollowerLocked(resp.Term, "")
				_ = r.persistLocked()
				r.mu.Unlock()
				return
			}
			stillCandidate := r.role == Candidate && r.currentTerm == term
			r.mu.Unlock()
			if !stillCandidate || !resp.VoteGranted {
				return
			}
			votesMu.Lock()
			votes++
			won := votes >= majority
			votesMu.Unlock()
			if won {
				r.becomeLeader(term)
			}
		}()
	}
}

func (r *RaftNode) becomeLeader(term int64) {
	r.mu.Lock()
	if r.role != Candidate || r.currentTerm != term {
		r.mu.Unlock()
		return
	}
	r.role = Leader
	r.leaderID = r.id
	lastIndex := r.log[len(r.log)-1].Index
	for _, peerID := range r.transport.PeerIDs() {
		r.nextIndex[peerID] = lastIndex + 1
		r.matchIndex[peerID] = 0
	}
	r.mu.Unlock()
	r.signalReset()
	go r.replicateAll(context.Background())
}

func (r *RaftNode) becomeFollowerLocked(term int64, leaderID string) {
	wasLeader := r.role == Leader
	if term > r.currentTerm {
		r.currentTerm = term
		r.votedFor = ""
	}
	r.role = Follower
	r.leaderID = leaderID
	if wasLeader {
		r.failPendingLocked(ErrNotLeader)
	}
}

func (r *RaftNode) signalReset() {
	select {
	case r.resetCh <- struct{}{}:
	default:
	}
}

func (r *RaftNode) RequestVote(_ context.Context, req *pb.VoteRequest) (*pb.VoteResponse, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if req.Term < r.currentTerm {
		return &pb.VoteResponse{Term: r.currentTerm}, nil
	}
	if req.Term > r.currentTerm {
		r.becomeFollowerLocked(req.Term, "")
	}
	last := r.log[len(r.log)-1]
	upToDate := req.LastLogTerm > last.Term ||
		(req.LastLogTerm == last.Term && req.LastLogIndex >= last.Index)
	grant := upToDate && (r.votedFor == "" || r.votedFor == req.CandidateId)
	if grant {
		r.votedFor = req.CandidateId
	}
	if err := r.persistLocked(); err != nil {
		return nil, err
	}
	if grant {
		r.signalReset()
	}
	return &pb.VoteResponse{Term: r.currentTerm, VoteGranted: grant}, nil
}

func (r *RaftNode) AppendEntries(_ context.Context, req *pb.AppendRequest) (*pb.AppendResponse, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if req.Term < r.currentTerm {
		return &pb.AppendResponse{Term: r.currentTerm}, nil
	}
	changed := req.Term > r.currentTerm
	r.becomeFollowerLocked(req.Term, req.LeaderId)
	r.signalReset()
	if req.PrevLogIndex < 0 || req.PrevLogIndex >= int64(len(r.log)) ||
		r.log[req.PrevLogIndex].Term != req.PrevLogTerm {
		if changed {
			if err := r.persistLocked(); err != nil {
				return nil, err
			}
		}
		return &pb.AppendResponse{Term: r.currentTerm}, nil
	}

	for i, entry := range req.Entries {
		index := req.PrevLogIndex + 1 + int64(i)
		copyEntry := cloneEntry(entry)
		copyEntry.Index = index
		if index < int64(len(r.log)) {
			if r.log[index].Term != copyEntry.Term {
				r.log = append(r.log[:index], copyEntry)
				changed = true
			}
		} else {
			r.log = append(r.log, copyEntry)
			changed = true
		}
	}
	if req.LeaderCommit > r.commitIndex {
		r.commitIndex = min(req.LeaderCommit, int64(len(r.log)-1))
		changed = true
		if err := r.applyCommittedLocked(); err != nil {
			if changed {
				_ = r.persistLocked()
			}
			return nil, err
		}
	}
	if changed {
		if err := r.persistLocked(); err != nil {
			return nil, err
		}
	}
	return &pb.AppendResponse{Term: r.currentTerm, Success: true}, nil
}

func (r *RaftNode) Propose(ctx context.Context, command, key, value string) error {
	r.mu.Lock()
	if r.failed != nil {
		err := r.failed
		r.mu.Unlock()
		return err
	}
	if r.role != Leader {
		r.mu.Unlock()
		return ErrNotLeader
	}
	entry := &pb.LogEntry{
		Term: r.currentTerm, Index: int64(len(r.log)), Command: command, Key: key, Value: value,
	}
	r.log = append(r.log, entry)
	result := make(chan error, 1)
	r.pending[entry.Index] = result
	if err := r.persistLocked(); err != nil {
		delete(r.pending, entry.Index)
		r.log = r.log[:len(r.log)-1]
		r.mu.Unlock()
		return err
	}
	if len(r.transport.PeerIDs()) == 0 {
		r.commitIndex = entry.Index
		err := r.applyCommittedLocked()
		if err == nil {
			err = r.persistLocked()
		}
		r.completePendingLocked(err)
		r.mu.Unlock()
		return err
	}
	r.mu.Unlock()

	r.replicateAll(ctx)
	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		r.mu.Lock()
		if r.pending[entry.Index] == result {
			delete(r.pending, entry.Index)
		}
		r.mu.Unlock()
		return ctx.Err()
	}
}

func (r *RaftNode) replicateAll(ctx context.Context) {
	for _, peerID := range r.transport.PeerIDs() {
		peerID := peerID
		go r.replicatePeer(ctx, peerID)
	}
}

func (r *RaftNode) replicatePeer(ctx context.Context, peerID string) {
	r.mu.Lock()
	if r.role != Leader {
		r.mu.Unlock()
		return
	}
	next := r.nextIndex[peerID]
	if next < 1 {
		next = 1
	}
	prev := r.log[next-1]
	entries := cloneEntries(r.log[next:])
	req := &pb.AppendRequest{
		Term: r.currentTerm, LeaderId: r.id, PrevLogIndex: prev.Index,
		PrevLogTerm: prev.Term, Entries: entries, LeaderCommit: r.commitIndex,
	}
	term := r.currentTerm
	r.mu.Unlock()

	rpcCtx, cancel := context.WithTimeout(ctx, r.electionMin)
	defer cancel()
	resp, err := r.transport.AppendEntries(rpcCtx, peerID, req)
	if err != nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if resp.Term > r.currentTerm {
		r.becomeFollowerLocked(resp.Term, "")
		_ = r.persistLocked()
		r.signalReset()
		return
	}
	if r.role != Leader || r.currentTerm != term {
		return
	}
	if !resp.Success {
		if r.nextIndex[peerID] > 1 {
			r.nextIndex[peerID]--
		}
		return
	}
	r.matchIndex[peerID] = req.PrevLogIndex + int64(len(req.Entries))
	r.nextIndex[peerID] = r.matchIndex[peerID] + 1
	r.advanceCommitLocked()
}

func (r *RaftNode) advanceCommitLocked() {
	majority := (len(r.transport.PeerIDs())+1)/2 + 1
	for index := int64(len(r.log) - 1); index > r.commitIndex; index-- {
		if r.log[index].Term != r.currentTerm {
			continue
		}
		votes := 1
		for _, matched := range r.matchIndex {
			if matched >= index {
				votes++
			}
		}
		if votes >= majority {
			r.commitIndex = index
			err := r.applyCommittedLocked()
			if err == nil {
				err = r.persistLocked()
			}
			if err != nil {
				r.failed = err
			}
			r.completePendingLocked(err)
			return
		}
	}
}

func (r *RaftNode) applyCommittedLocked() error {
	for r.lastApplied < r.commitIndex {
		r.lastApplied++
		if r.apply != nil {
			if err := r.apply(r.log[r.lastApplied]); err != nil {
				r.lastApplied--
				return err
			}
		}
	}
	return nil
}

func (r *RaftNode) completePendingLocked(applyErr error) {
	for index, result := range r.pending {
		if index > r.commitIndex {
			continue
		}
		err := applyErr
		if applyErr == nil && index > r.lastApplied {
			err = errors.New("raft: committed entry was not applied")
		}
		result <- err
		close(result)
		delete(r.pending, index)
	}
}

func (r *RaftNode) failPendingLocked(err error) {
	for index, result := range r.pending {
		result <- err
		close(result)
		delete(r.pending, index)
	}
}

func cloneEntries(entries []*pb.LogEntry) []*pb.LogEntry {
	cloned := make([]*pb.LogEntry, len(entries))
	for i, entry := range entries {
		cloned[i] = cloneEntry(entry)
	}
	return cloned
}

func cloneEntry(entry *pb.LogEntry) *pb.LogEntry {
	return &pb.LogEntry{
		Term: entry.Term, Index: entry.Index, Command: entry.Command,
		Key: entry.Key, Value: entry.Value,
	}
}

func (r *RaftNode) State() RaftInfo {
	r.mu.Lock()
	defer r.mu.Unlock()
	return RaftInfo{
		CurrentTerm: r.currentTerm, VotedFor: r.votedFor, CommitIndex: r.commitIndex,
		LastApplied: r.lastApplied, Role: r.role,
	}
}

type RaftServer struct {
	pb.UnimplementedRaftServiceServer
	Node *RaftNode
}

func (r *RaftServer) RequestVote(ctx context.Context, req *pb.VoteRequest) (*pb.VoteResponse, error) {
	return r.Node.RequestVote(ctx, req)
}

func (r *RaftServer) AppendEntries(ctx context.Context, req *pb.AppendRequest) (*pb.AppendResponse, error) {
	return r.Node.AppendEntries(ctx, req)
}
