package cluster

import (
	"context"
	"fmt"

	pb "github.com/ssenthilnathan3/kvgo/proto"
)

func (c *Cluster) ConnectAll() {
	clients := make(map[string]*PeerClient)
	for i := range c.Peers {
		client, err := ConnectToPeer(&c.Peers[i], c.ClientTLS)
		if err != nil {
			continue
		}
		clients[c.Peers[i].ID] = client
	}
	c.mu.Lock()
	c.Clients = clients
	c.mu.Unlock()
}

func (c *Cluster) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for id, client := range c.Clients {
		client.Close()
		delete(c.Clients, id)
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
	c.mu.RLock()
	client, ok := c.Clients[peerID]
	c.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("raft client for peer %q is unavailable", peerID)
	}
	return client.RequestVote(ctx, req)
}

func (c *Cluster) AppendEntries(ctx context.Context, peerID string, req *pb.AppendRequest) (*pb.AppendResponse, error) {
	c.mu.RLock()
	client, ok := c.Clients[peerID]
	c.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("raft client for peer %q is unavailable", peerID)
	}
	return client.AppendEntries(ctx, req)
}
