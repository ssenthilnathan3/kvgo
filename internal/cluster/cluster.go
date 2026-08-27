package cluster

import (
	"context"
	"fmt"
	"time"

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

func (c *Cluster) Replicate(key, value string) error {
	for i := range c.Peers {
		p := &c.Peers[i]
		if !p.Alive.Load() {
			continue
		}

		client, exists := c.Clients[p.ID]
		if !exists {
			continue
		}

		ctx, cancel := context.WithTimeout(
			context.Background(),
			2*time.Second,
		)

		_ = client.Broadcast(ctx, key, value)

		cancel()
	}

	return nil
}
