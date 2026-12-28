package store

import (
	"errors"
	"testing"

	"github.com/ssenthilnathan3/kvgo/internal/persistence"
)

type failingWAL struct{}

func (f *failingWAL) AppendLog(int64, int64, string, string, string, string) error {
	return errors.New("disk full")
}
func (f *failingWAL) LoadWAL() ([]persistence.WAL, error) { return nil, nil }
func (f *failingWAL) TruncateLog() error                  { return nil }

func TestPutDoesNotMutateStateWhenWALFails(t *testing.T) {
	s := &Store{
		Data:      make(map[string]persistence.Entry),
		Persister: &mockPersister{data: make(map[string]persistence.Entry)},
		WAL:       &failingWAL{},
	}

	if err := s.Put("key", "value"); err == nil {
		t.Fatal("expected WAL failure")
	}
	if _, err := s.Get("key"); err == nil {
		t.Fatal("failed write became visible")
	}
	if s.Index != 0 {
		t.Fatalf("index advanced after failed WAL write: %d", s.Index)
	}
}

func TestCheckpointPersistsMetadataAndClearsWAL(t *testing.T) {
	persister := &mockPersister{data: make(map[string]persistence.Entry)}
	wal := &trackingWAL{}
	s := &Store{
		Data:        map[string]persistence.Entry{"key": {Value: "value", Timestamp: 4}},
		CurrentTerm: 3,
		Index:       4,
		Persister:   persister,
		WAL:         wal,
	}

	if err := s.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if persister.snapshot.CurrentTerm != 3 || persister.snapshot.Index != 4 {
		t.Fatalf("snapshot metadata mismatch: %+v", persister.snapshot)
	}
	if !wal.truncated {
		t.Fatal("checkpoint did not truncate WAL")
	}
}

type trackingWAL struct {
	truncated bool
}

func (w *trackingWAL) AppendLog(int64, int64, string, string, string, string) error {
	return nil
}
func (w *trackingWAL) LoadWAL() ([]persistence.WAL, error) { return nil, nil }
func (w *trackingWAL) TruncateLog() error {
	w.truncated = true
	return nil
}
