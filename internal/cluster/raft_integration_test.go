package cluster

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	pb "github.com/ssenthilnathan3/kvgo/proto"
)

type raftMesh struct {
	mu      sync.RWMutex
	nodes   map[string]*RaftNode
	blocked map[string]map[string]bool
}

type meshTransport struct {
	id   string
	mesh *raftMesh
}

func (t *meshTransport) PeerIDs() []string {
	t.mesh.mu.RLock()
	defer t.mesh.mu.RUnlock()
	peers := make([]string, 0, len(t.mesh.nodes)-1)
	for id := range t.mesh.nodes {
		if id != t.id {
			peers = append(peers, id)
		}
	}
	return peers
}

func (t *meshTransport) RequestVote(ctx context.Context, peer string, request *pb.VoteRequest) (*pb.VoteResponse, error) {
	node, err := t.peer(peer)
	if err != nil {
		return nil, err
	}
	return node.RequestVote(ctx, request)
}

func (t *meshTransport) AppendEntries(ctx context.Context, peer string, request *pb.AppendRequest) (*pb.AppendResponse, error) {
	node, err := t.peer(peer)
	if err != nil {
		return nil, err
	}
	return node.AppendEntries(ctx, request)
}

func (t *meshTransport) peer(peer string) (*RaftNode, error) {
	t.mesh.mu.RLock()
	defer t.mesh.mu.RUnlock()
	if t.mesh.blocked[t.id][peer] {
		return nil, errors.New("network partition")
	}
	node := t.mesh.nodes[peer]
	if node == nil {
		return nil, errors.New("peer unavailable")
	}
	return node, nil
}

type appliedState struct {
	mu   sync.RWMutex
	data map[string]string
}

func (s *appliedState) apply(entry *pb.LogEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch entry.Command {
	case "PUT":
		s.data[entry.Key] = entry.Value
	case "DELETE":
		delete(s.data, entry.Key)
	default:
		return errors.New("unknown command")
	}
	return nil
}

func (s *appliedState) get(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	value, ok := s.data[key]
	return value, ok
}

func TestThreeNodeRaftReplicatesPutDeleteAndSurvivesPartition(t *testing.T) {
	mesh := &raftMesh{nodes: make(map[string]*RaftNode), blocked: make(map[string]map[string]bool)}
	states := make(map[string]*appliedState)
	for _, id := range []string{"node1", "node2", "node3"} {
		state := &appliedState{data: make(map[string]string)}
		states[id] = state
		mesh.blocked[id] = make(map[string]bool)
		mesh.nodes[id] = NewRaftNode(id, &meshTransport{id: id, mesh: mesh}, state.apply)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for _, node := range mesh.nodes {
		node.Start(ctx)
	}

	leaderID := waitForLeader(t, mesh.nodes, "", 3*time.Second)
	leader := mesh.nodes[leaderID]
	proposalCtx, proposalCancel := context.WithTimeout(ctx, 3*time.Second)
	if err := leader.Propose(proposalCtx, "PUT", "shared", "value"); err != nil {
		proposalCancel()
		t.Fatal(err)
	}
	proposalCancel()
	waitForValue(t, states, "shared", "value", true, 2*time.Second)

	deleteCtx, deleteCancel := context.WithTimeout(ctx, 3*time.Second)
	if err := leader.Propose(deleteCtx, "DELETE", "shared", ""); err != nil {
		deleteCancel()
		t.Fatal(err)
	}
	deleteCancel()
	waitForValue(t, states, "shared", "", false, 2*time.Second)

	mesh.mu.Lock()
	for id := range mesh.nodes {
		if id == leaderID {
			continue
		}
		mesh.blocked[leaderID][id] = true
		mesh.blocked[id][leaderID] = true
	}
	mesh.mu.Unlock()

	newLeader := waitForLeader(t, mesh.nodes, leaderID, 3*time.Second)
	if newLeader == leaderID {
		t.Fatal("partitioned leader retained the majority leadership")
	}

	timedCtx, timedCancel := context.WithTimeout(ctx, 400*time.Millisecond)
	defer timedCancel()
	if err := leader.Propose(timedCtx, "PUT", "isolated", "bad"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("isolated proposal error = %v, want deadline exceeded", err)
	}
	for id, state := range states {
		if _, exists := state.get("isolated"); exists {
			t.Fatalf("uncommitted value was applied on %s", id)
		}
	}
}

func waitForLeader(t *testing.T, nodes map[string]*RaftNode, exclude string, timeout time.Duration) string {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for id, node := range nodes {
			if id != exclude && node.State().Role == Leader {
				return id
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("leader election timed out")
	return ""
}

func waitForValue(t *testing.T, states map[string]*appliedState, key, expected string, shouldExist bool, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		matched := true
		for _, state := range states {
			value, exists := state.get(key)
			if exists != shouldExist || (exists && value != expected) {
				matched = false
				break
			}
		}
		if matched {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("replicated state did not converge for key %q", key)
}
