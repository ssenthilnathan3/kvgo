package cluster

import (
	"testing"

	"github.com/ssenthilnathan3/kvgo/internal/persistence"
)

func TestClusterConnectAll(t *testing.T) {
	// ConnectAll with no peers should produce empty Clients map
	c := &Cluster{
		Self: Node{
			ID:   "self",
			Host: "127.0.0.1",
			Port: 8080,
			Grpc: 9090,
		},
		Peers:   []Node{},
		Clients: nil,
	}
	c.ConnectAll()
	if len(c.Clients) != 0 {
		t.Fatalf("expected 0 clients, got %d", len(c.Clients))
	}
}

func TestRoleTypeConstants(t *testing.T) {
	if Unknown != 0 {
		t.Fatal("Unknown should be 0")
	}
	if Follower != 1 {
		t.Fatal("Follower should be 1")
	}
	if Candidate != 2 {
		t.Fatal("Candidate should be 2")
	}
	if Leader != 3 {
		t.Fatal("Leader should be 3")
	}
}

func TestRaftInfoFields(t *testing.T) {
	info := RaftInfo{
		CurrentTerm: 5,
		VotedFor:    "node1",
		CommitIndex: 10,
		LastApplied: 8,
		Role:        Candidate,
	}
	if info.CurrentTerm != 5 {
		t.Fatal("CurrentTerm mismatch")
	}
	if info.VotedFor != "node1" {
		t.Fatal("VotedFor mismatch")
	}
	if info.CommitIndex != 10 {
		t.Fatal("CommitIndex mismatch")
	}
	if info.LastApplied != 8 {
		t.Fatal("LastApplied mismatch")
	}
	if info.Role != Candidate {
		t.Fatal("Role mismatch")
	}
}

func TestNodeAlive(t *testing.T) {
	n := Node{ID: "n1"}
	if n.Alive.Load() {
		t.Fatal("expected node to be not alive initially")
	}
	n.Alive.Store(true)
	if !n.Alive.Load() {
		t.Fatal("expected node to be alive after Store(true)")
	}
}

func TestReplicateNoPeers(t *testing.T) {
	c := &Cluster{
		Self:    Node{ID: "self"},
		Peers:   []Node{},
		Clients: map[string]*PeerClient{},
	}
	err := c.Replicate("key", "value")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestReplicatePeerNotAlive(t *testing.T) {
	peer := Node{ID: "p1"}
	peer.Alive.Store(false)

	c := &Cluster{
		Self:    Node{ID: "self"},
		Peers:   []Node{peer},
		Clients: map[string]*PeerClient{},
	}
	err := c.Replicate("key", "value")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestWALStruct(t *testing.T) {
	w := persistence.WAL{
		Command:     "PUT",
		Index:       "1",
		CurrentTerm: "2",
		Key:         "k",
		Value:       persistence.Entry{Value: "v", Timestamp: 123},
	}
	if w.Command != "PUT" || w.Key != "k" {
		t.Fatal("WAL struct fields mismatch")
	}
}
