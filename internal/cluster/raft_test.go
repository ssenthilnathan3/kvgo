package cluster

import (
	"context"
	"sync"
	"testing"
	"time"

	pb "github.com/ssenthilnathan3/kvgo/proto"
)

type fakeRaftTransport struct {
	peers  []string
	vote   func(string, *pb.VoteRequest) (*pb.VoteResponse, error)
	append func(string, *pb.AppendRequest) (*pb.AppendResponse, error)
}

func (f *fakeRaftTransport) PeerIDs() []string { return f.peers }

func (f *fakeRaftTransport) RequestVote(_ context.Context, id string, req *pb.VoteRequest) (*pb.VoteResponse, error) {
	return f.vote(id, req)
}

func (f *fakeRaftTransport) AppendEntries(_ context.Context, id string, req *pb.AppendRequest) (*pb.AppendResponse, error) {
	return f.append(id, req)
}

func TestRequestVoteEnforcesTermVoteAndLogFreshness(t *testing.T) {
	node := NewRaftNode("node2", &fakeRaftTransport{}, nil)
	node.currentTerm = 2
	node.log = append(node.log, &pb.LogEntry{Term: 2, Index: 1})

	stale, err := node.RequestVote(context.Background(), &pb.VoteRequest{
		Term: 1, CandidateId: "node1", LastLogIndex: 1, LastLogTerm: 2,
	})
	if err != nil || stale.VoteGranted || stale.Term != 2 {
		t.Fatalf("stale vote = %+v, %v", stale, err)
	}

	behind, _ := node.RequestVote(context.Background(), &pb.VoteRequest{
		Term: 3, CandidateId: "node1", LastLogIndex: 9, LastLogTerm: 1,
	})
	if behind.VoteGranted {
		t.Fatal("expected candidate with an older log term to be rejected")
	}

	granted, _ := node.RequestVote(context.Background(), &pb.VoteRequest{
		Term: 3, CandidateId: "node1", LastLogIndex: 1, LastLogTerm: 2,
	})
	if !granted.VoteGranted || granted.Term != 3 {
		t.Fatalf("expected vote in term 3, got %+v", granted)
	}

	second, _ := node.RequestVote(context.Background(), &pb.VoteRequest{
		Term: 3, CandidateId: "node3", LastLogIndex: 1, LastLogTerm: 2,
	})
	if second.VoteGranted {
		t.Fatal("expected a second candidate in the same term to be rejected")
	}
}

func TestAppendEntriesChecksPreviousEntryAndReplacesConflict(t *testing.T) {
	node := NewRaftNode("node2", &fakeRaftTransport{}, nil)
	node.currentTerm = 2
	node.log = append(node.log,
		&pb.LogEntry{Term: 1, Index: 1, Key: "a"},
		&pb.LogEntry{Term: 2, Index: 2, Key: "old"},
	)

	rejected, _ := node.AppendEntries(context.Background(), &pb.AppendRequest{
		Term: 2, PrevLogIndex: 1, PrevLogTerm: 9,
	})
	if rejected.Success {
		t.Fatal("expected mismatched previous term to be rejected")
	}

	accepted, err := node.AppendEntries(context.Background(), &pb.AppendRequest{
		Term: 3, LeaderId: "node1", PrevLogIndex: 1, PrevLogTerm: 1,
		Entries: []*pb.LogEntry{{Term: 3, Index: 2, Key: "new"}},
	})
	if err != nil || !accepted.Success {
		t.Fatalf("append = %+v, %v", accepted, err)
	}
	if len(node.log) != 3 || node.log[2].Term != 3 || node.log[2].Key != "new" {
		t.Fatalf("conflicting suffix was not replaced: %+v", node.log)
	}
	if state := node.State(); state.CurrentTerm != 3 || state.Role != Follower {
		t.Fatalf("unexpected state: %+v", state)
	}
}

func TestAppendEntriesAppliesOnlyCommittedEntries(t *testing.T) {
	var applied []string
	node := NewRaftNode("node2", &fakeRaftTransport{}, func(entry *pb.LogEntry) error {
		applied = append(applied, entry.Key)
		return nil
	})

	_, err := node.AppendEntries(context.Background(), &pb.AppendRequest{
		Term: 1, LeaderId: "node1", PrevLogIndex: 0, PrevLogTerm: 0, LeaderCommit: 1,
		Entries: []*pb.LogEntry{{Term: 1, Index: 1, Command: "PUT", Key: "a"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(applied) != 1 || applied[0] != "a" || node.State().LastApplied != 1 {
		t.Fatalf("applied=%v state=%+v", applied, node.State())
	}
}

func TestElectionWinsWithMajority(t *testing.T) {
	transport := &fakeRaftTransport{peers: []string{"node2", "node3"}}
	transport.vote = func(_ string, req *pb.VoteRequest) (*pb.VoteResponse, error) {
		return &pb.VoteResponse{Term: req.Term, VoteGranted: true}, nil
	}
	transport.append = func(_ string, req *pb.AppendRequest) (*pb.AppendResponse, error) {
		return &pb.AppendResponse{Term: req.Term, Success: true}, nil
	}
	node := NewRaftNode("node1", transport, nil)
	node.startElection(context.Background())

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if node.State().Role == Leader {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("node did not become leader: %+v", node.State())
}

func TestProposalCommitsAfterMajorityReplication(t *testing.T) {
	var mu sync.Mutex
	var applied []string
	transport := &fakeRaftTransport{peers: []string{"node2", "node3"}}
	transport.vote = func(_ string, req *pb.VoteRequest) (*pb.VoteResponse, error) {
		return &pb.VoteResponse{Term: req.Term, VoteGranted: true}, nil
	}
	transport.append = func(_ string, req *pb.AppendRequest) (*pb.AppendResponse, error) {
		return &pb.AppendResponse{Term: req.Term, Success: true}, nil
	}
	node := NewRaftNode("node1", transport, func(entry *pb.LogEntry) error {
		mu.Lock()
		defer mu.Unlock()
		applied = append(applied, entry.Key)
		return nil
	})
	node.startElection(context.Background())

	deadline := time.Now().Add(time.Second)
	for node.State().Role != Leader && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if err := node.Propose(context.Background(), "PUT", "key", "value"); err != nil {
		t.Fatal(err)
	}
	for time.Now().Before(deadline) {
		mu.Lock()
		committed := len(applied) == 1
		mu.Unlock()
		if committed {
			if node.State().CommitIndex != 1 {
				t.Fatalf("unexpected commit index: %+v", node.State())
			}
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("proposal was not committed")
}
