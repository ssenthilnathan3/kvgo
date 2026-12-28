package cluster

import (
	"crypto/tls"
	"sync"
	"sync/atomic"
)

type RoleType int

const (
	Unknown RoleType = iota
	Follower
	Candidate
	Leader
)

type Node struct {
	ID    string
	Host  string
	Port  int
	Grpc  int
	Alive atomic.Bool

	NodeInfo RaftInfo
}

type Cluster struct {
	mu        sync.RWMutex
	Self      Node
	Peers     []Node
	Clients   map[string]*PeerClient
	Raft      *RaftNode
	ClientTLS *tls.Config
}

type RaftInfo struct {
	CurrentTerm int64
	VotedFor    string
	CommitIndex int64
	LastApplied int64
	Role        RoleType
}
