package cluster

import (
	"context"
	"testing"

	"github.com/ssenthilnathan3/kvgo/internal/store"
	pb "github.com/ssenthilnathan3/kvgo/proto"
)

func TestRaftServerRequestVote(t *testing.T) {
	s := &store.Store{
		CurrentTerm: 2,
		Index:       5,
	}
	server := &RaftServer{Store: s}

	req := &pb.VoteRequest{
		Term:         2,
		CandidateId:  "node1",
		LastLogIndex: 5,
		LastLogTerm:  2,
	}

	resp, err := server.RequestVote(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !resp.VoteGranted {
		t.Fatal("expected vote to be granted")
	}
	if resp.Term != 3 {
		t.Fatalf("expected term 3, got %d", resp.Term)
	}
}
