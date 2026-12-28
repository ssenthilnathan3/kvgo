package cluster

import (
	"context"

	pb "github.com/ssenthilnathan3/kvgo/proto"
)

type CommsServer struct {
	pb.UnimplementedCommsServiceServer
	Config *Cluster
}

func (s *CommsServer) Ping(context.Context, *pb.PingRequest) (*pb.PingResponse, error) {
	return &pb.PingResponse{Message: "pong"}, nil
}

func (s *CommsServer) Info(context.Context, *pb.InfoRequest) (*pb.InfoResponse, error) {
	return &pb.InfoResponse{NodeId: s.Config.Self.ID, Peers: s.Config.PeerIDs()}, nil
}
