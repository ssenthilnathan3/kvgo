package store

import (
	"fmt"
	"strconv"
	"sync"

	"github.com/ssenthilnathan3/kvgo/internal/persistence"
)

type Store struct {
	mu          sync.RWMutex
	Data        map[string]persistence.Entry
	CurrentTerm int64
	Index       int64
	Persister   persistence.Persister
	WAL         persistence.WALWriter
}

func (s *Store) Get(key string) (string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	entry, exists := s.Data[key]
	if !exists {
		return "", fmt.Errorf("value not found")
	}
	return entry.Value, nil
}

func (s *Store) Put(key string, value string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.applyLocked(s.CurrentTerm, s.Index+1, "PUT", key, value, true)
}

func (s *Store) Delete(key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.applyLocked(s.CurrentTerm, s.Index+1, "DELETE", key, "", true)
}

// Apply applies a committed replicated command at an explicit term and index.
// Reapplying an already durable index is a no-op, which makes restart recovery
// and leader retries safe.
func (s *Store) Apply(term, index int64, command, key, value string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.applyLocked(term, index, command, key, value, false)
}

func (s *Store) applyLocked(term, index int64, command, key, value string, strictDelete bool) error {
	if key == "" {
		return fmt.Errorf("key cannot be empty")
	}
	if index <= s.Index {
		return nil
	}
	if index != s.Index+1 {
		return fmt.Errorf("store index gap: have %d, received %d", s.Index, index)
	}
	if command == "DELETE" && strictDelete {
		if _, exists := s.Data[key]; !exists {
			return fmt.Errorf("key not found")
		}
	}
	if command != "PUT" && command != "DELETE" {
		return fmt.Errorf("invalid command %q", command)
	}

	// The WAL is made durable before the visible in-memory state changes.
	version := strconv.FormatInt(index, 10)
	if err := s.WAL.AppendLog(term, index, version, command, key, value); err != nil {
		return err
	}

	switch command {
	case "PUT":
		s.Data[key] = persistence.Entry{Value: value, Timestamp: index}
	case "DELETE":
		delete(s.Data, key)
	}
	s.CurrentTerm = term
	s.Index = index
	return nil
}

func (s *Store) Exec(commands []persistence.WAL) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, command := range commands {
		index, err := strconv.ParseInt(command.Index, 10, 64)
		if err != nil {
			return fmt.Errorf("invalid WAL index %q: %w", command.Index, err)
		}
		term, err := strconv.ParseInt(command.CurrentTerm, 10, 64)
		if err != nil {
			return fmt.Errorf("invalid WAL term %q: %w", command.CurrentTerm, err)
		}
		if index <= s.Index {
			continue
		}
		if index != s.Index+1 {
			return fmt.Errorf("WAL index gap: have %d, received %d", s.Index, index)
		}

		switch command.Command {
		case "PUT":
			s.Data[command.Key] = command.Value
		case "DELETE":
			delete(s.Data, command.Key)
		default:
			return fmt.Errorf("invalid WAL command %q", command.Command)
		}
		s.Index = index
		s.CurrentTerm = term
	}
	return nil
}

func (s *Store) TakeSnap() error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.Persister.Save(s.snapshotLocked())
}

// Checkpoint serializes snapshot creation with writes, then clears only WAL
// records represented by that snapshot.
func (s *Store) Checkpoint() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if err := s.Persister.Save(s.snapshotLocked()); err != nil {
		return err
	}
	return s.WAL.TruncateLog()
}

func (s *Store) snapshotLocked() persistence.Snapshot {
	data := make(map[string]persistence.Entry, len(s.Data))
	for key, value := range s.Data {
		data[key] = value
	}
	return persistence.Snapshot{
		Data:        data,
		CurrentTerm: s.CurrentTerm,
		Index:       s.Index,
	}
}
