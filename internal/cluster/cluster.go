package cluster

import (
	"context"
	"fmt"

	pb "github.com/ssenthilnathan3/kvgo/proto"
)

func (c *Cluster) ConnectAll() {
	c.Clients = make(map[string]*PeerClient)

	for i := range c.Peers {
		client, err := ConnectToPeer(&c.Peers[i])
		if err != nil {
			continue
		}
		c.Clients[c.Peers[i].ID] = client
	}
}

func (c *Cluster) PeerIDs() []string {
	peers := make([]string, 0, len(c.Peers))
	for i := range c.Peers {
		peers = append(peers, c.Peers[i].ID)
	}
	return peers
}

func (c *Cluster) RequestVote(ctx context.Context, peerID string, req *pb.VoteRequest) (*pb.VoteResponse, error) {
	client, ok := c.Clients[peerID]
	if !ok {
		return nil, fmt.Errorf("raft client for peer %q is unavailable", peerID)
	}
	return client.RequestVote(ctx, req)
}

func (c *Cluster) AppendEntries(ctx context.Context, peerID string, req *pb.AppendRequest) (*pb.AppendResponse, error) {
	client, ok := c.Clients[peerID]
	if !ok {
		return nil, fmt.Errorf("raft client for peer %q is unavailable", peerID)
	}
	return client.AppendEntries(ctx, req)
}
