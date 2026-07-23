package cluster

import (
	"context"

	"github.com/ssenthilnathan3/kvgo/internal/store"
	pb "github.com/ssenthilnathan3/kvgo/proto"
)

type RaftServer struct {
	pb.UnimplementedRaftServiceServer
	Store *store.Store
}

func (r *RaftServer) RequestVote(ctx context.Context, req *pb.VoteRequest) (*pb.VoteResponse, error) {
	return &pb.VoteResponse{Term: r.Store.CurrentTerm + 1, VoteGranted: true}, nil
}
