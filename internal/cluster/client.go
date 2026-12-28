package cluster

import (
	"context"
	"crypto/tls"
	"fmt"
	"sync"

	pb "github.com/ssenthilnathan3/kvgo/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

type PeerClient struct {
	conn   *grpc.ClientConn
	Client pb.CommsServiceClient
	Raft   pb.RaftServiceClient
	mu     sync.Mutex
}

func ConnectToPeer(node *Node, tlsConfig *tls.Config) (*PeerClient, error) {
	addr := fmt.Sprintf("%s:%d", node.Host, node.Grpc)
	transportCredentials := credentials.TransportCredentials(insecure.NewCredentials())
	if tlsConfig != nil {
		peerTLS := tlsConfig.Clone()
		peerTLS.ServerName = node.Host
		transportCredentials = credentials.NewTLS(peerTLS)
	}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(transportCredentials))
	if err != nil {
		return nil, err
	}
	return &PeerClient{
		conn:   conn,
		Client: pb.NewCommsServiceClient(conn),
		Raft:   pb.NewRaftServiceClient(conn),
	}, nil
}

func (p *PeerClient) Ping(ctx context.Context) error {
	_, err := p.Client.Ping(ctx, &pb.PingRequest{})
	return err
}

func (p *PeerClient) RequestVote(ctx context.Context, req *pb.VoteRequest) (*pb.VoteResponse, error) {
	return p.Raft.RequestVote(ctx, req)
}

func (p *PeerClient) AppendEntries(ctx context.Context, req *pb.AppendRequest) (*pb.AppendResponse, error) {
	return p.Raft.AppendEntries(ctx, req)
}

func (p *PeerClient) Close() {
	p.conn.Close()
}
