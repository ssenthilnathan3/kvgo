package cluster

import (
	"encoding/json"
	"os"
	"path/filepath"

	pb "github.com/ssenthilnathan3/kvgo/proto"
)

type RaftPersistentState struct {
	CurrentTerm int64          `json:"current_term"`
	VotedFor    string         `json:"voted_for"`
	Log         []*pb.LogEntry `json:"log"`
	CommitIndex int64          `json:"commit_index"`
	LastApplied int64          `json:"last_applied"`
}

type RaftStorage interface {
	Load() (RaftPersistentState, error)
	Save(RaftPersistentState) error
}

type FileRaftStorage struct {
	Path string
}

func (s *FileRaftStorage) Load() (RaftPersistentState, error) {
	data, err := os.ReadFile(s.Path)
	if err != nil {
		if os.IsNotExist(err) {
			return RaftPersistentState{}, nil
		}
		return RaftPersistentState{}, err
	}
	if len(data) == 0 {
		return RaftPersistentState{}, nil
	}

	var state RaftPersistentState
	if err := json.Unmarshal(data, &state); err != nil {
		return RaftPersistentState{}, err
	}
	return state, nil
}

func (s *FileRaftStorage) Save(state RaftPersistentState) error {
	data, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return err
	}

	dir := filepath.Dir(s.Path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".raft-state-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	defer os.Remove(tmpPath)

	if err := tmp.Chmod(0o600); err != nil {
		tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, s.Path); err != nil {
		return err
	}

	dirFile, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer dirFile.Close()
	return dirFile.Sync()
}
