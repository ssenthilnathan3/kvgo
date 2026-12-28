package cluster

import (
	"context"
	"path/filepath"
	"testing"

	pb "github.com/ssenthilnathan3/kvgo/proto"
)

type countingRaftStorage struct {
	state RaftPersistentState
	saves int
}

func (s *countingRaftStorage) Load() (RaftPersistentState, error) { return s.state, nil }
func (s *countingRaftStorage) Save(state RaftPersistentState) error {
	s.state = state
	s.saves++
	return nil
}

func TestHeartbeatDoesNotRewriteUnchangedRaftState(t *testing.T) {
	storage := &countingRaftStorage{}
	node, err := NewRaftNodeWithStorage("node1", &fakeRaftTransport{}, nil, storage)
	if err != nil {
		t.Fatal(err)
	}

	response, err := node.AppendEntries(context.Background(), &pb.AppendRequest{
		Term: 0, LeaderId: "leader", PrevLogIndex: 0, PrevLogTerm: 0,
	})
	if err != nil || !response.Success {
		t.Fatalf("heartbeat = %+v, err = %v", response, err)
	}
	if storage.saves != 0 {
		t.Fatalf("unchanged heartbeat caused %d durable writes", storage.saves)
	}

	_, err = node.AppendEntries(context.Background(), &pb.AppendRequest{
		Term: 1, LeaderId: "leader", PrevLogIndex: 0, PrevLogTerm: 0,
		Entries:      []*pb.LogEntry{{Term: 1, Index: 1, Command: "PUT", Key: "key", Value: "value"}},
		LeaderCommit: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if storage.saves != 1 {
		t.Fatalf("term, log, and commit update caused %d durable writes, want 1", storage.saves)
	}
}

func TestRaftVoteAndLogSurviveRestart(t *testing.T) {
	storage := &FileRaftStorage{Path: filepath.Join(t.TempDir(), "raft.json")}
	transport := &fakeRaftTransport{}

	node, err := NewRaftNodeWithStorage("node1", transport, nil, storage)
	if err != nil {
		t.Fatal(err)
	}
	vote, err := node.RequestVote(context.Background(), &pb.VoteRequest{
		Term: 1, CandidateId: "node2", LastLogIndex: 0, LastLogTerm: 0,
	})
	if err != nil || !vote.VoteGranted {
		t.Fatalf("vote = %+v, err = %v", vote, err)
	}

	restarted, err := NewRaftNodeWithStorage("node1", transport, nil, storage)
	if err != nil {
		t.Fatal(err)
	}
	second, err := restarted.RequestVote(context.Background(), &pb.VoteRequest{
		Term: 1, CandidateId: "node3", LastLogIndex: 0, LastLogTerm: 0,
	})
	if err != nil {
		t.Fatal(err)
	}
	if second.VoteGranted {
		t.Fatal("node granted a second vote after restart")
	}

	restarted.startElection(context.Background())
	if restarted.State().Role != Leader {
		t.Fatalf("single node did not become leader: %+v", restarted.State())
	}
	if err := restarted.Propose(context.Background(), "PUT", "key", "value"); err != nil {
		t.Fatal(err)
	}

	again, err := NewRaftNodeWithStorage("node1", transport, nil, storage)
	if err != nil {
		t.Fatal(err)
	}
	if len(again.log) != 2 || again.log[1].Key != "key" {
		t.Fatalf("persisted log was not restored: %+v", again.log)
	}
	if state := again.State(); state.CommitIndex != 1 || state.LastApplied != 1 {
		t.Fatalf("persisted commit state was not restored: %+v", state)
	}
}
