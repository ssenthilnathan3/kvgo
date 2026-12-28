package store

import (
	"os"
	"testing"

	"github.com/ssenthilnathan3/kvgo/internal/persistence"
)

type mockPersister struct {
	data     map[string]persistence.Entry
	snapshot persistence.Snapshot
}

func (m *mockPersister) Load() (persistence.Snapshot, error) {
	return persistence.Snapshot{Data: m.data}, nil
}

func (m *mockPersister) Save(snapshot persistence.Snapshot) error {
	m.snapshot = snapshot
	m.data = snapshot.Data
	return nil
}

type mockWAL struct{}

func (m *mockWAL) AppendLog(currentTerm, index int64, timestamp, command, key, value string) error {
	return nil
}
func (m *mockWAL) LoadWAL() ([]persistence.WAL, error) { return nil, nil }
func (m *mockWAL) TruncateLog() error                  { return nil }

func TestPutAndGet(t *testing.T) {
	s := &Store{
		Data:      make(map[string]persistence.Entry),
		Persister: &mockPersister{data: make(map[string]persistence.Entry)},
		WAL:       &mockWAL{},
	}

	err := s.Put("key1", "value1")
	if err != nil {
		t.Fatalf("Error adding key %v", err)
	}

	val, err := s.Get("key1")
	if err != nil {
		t.Fatalf("Error getting key %v", err)
	}

	if val != "value1" {
		t.Fatalf("The value received for the key %s is not correct: received => %s", "key1", val)
	}
}

func TestGetMissingKey(t *testing.T) {
	s := &Store{
		Data:      make(map[string]persistence.Entry),
		Persister: &mockPersister{data: make(map[string]persistence.Entry)},
		WAL:       &mockWAL{},
	}

	_, err := s.Get("nonexistent")
	if err == nil {
		t.Fatal("Expected error for nonexistent key")
	}
}

func TestDeleteKey(t *testing.T) {
	s := &Store{
		Data:      make(map[string]persistence.Entry),
		Persister: &mockPersister{data: make(map[string]persistence.Entry)},
		WAL:       &mockWAL{},
	}

	err := s.Put("key1", "value1")
	if err != nil {
		t.Fatalf("Error adding key %v", err)
	}

	err = s.Delete("key1")
	if err != nil {
		t.Fatalf("Error deleting key: %v", err)
	}

	_, err = s.Get("key1")
	if err == nil {
		t.Fatal("Expected key to be deleted")
	}
}

func TestDeleteMissingKey(t *testing.T) {
	s := &Store{
		Data:      make(map[string]persistence.Entry),
		Persister: &mockPersister{data: make(map[string]persistence.Entry)},
		WAL:       &mockWAL{},
	}

	err := s.Delete("missing")
	if err == nil {
		t.Fatal("Expected error for missing key")
	}
}

func TestExec(t *testing.T) {
	s := &Store{
		Data:      make(map[string]persistence.Entry),
		Persister: &mockPersister{data: make(map[string]persistence.Entry)},
		WAL:       &mockWAL{},
	}

	commands := []persistence.WAL{
		{Command: "PUT", Key: "a", Index: "1", CurrentTerm: "1", Value: persistence.Entry{Value: "1", Timestamp: 1}},
		{Command: "DELETE", Key: "a", Index: "2", CurrentTerm: "1"},
	}

	if err := s.Exec(commands); err != nil {
		t.Fatalf("exec failed: %v", err)
	}

	_, err := s.Get("a")
	if err == nil {
		t.Fatal("expected key to be deleted after exec")
	}
}

func TestTakeSnap(t *testing.T) {
	mp := &mockPersister{data: make(map[string]persistence.Entry)}
	s := &Store{
		Data: map[string]persistence.Entry{
			"key1": {Value: "value1"},
		},
		Persister: mp,
		WAL:       &mockWAL{},
	}

	if err := s.TakeSnap(); err != nil {
		t.Fatalf("snapshot failed: %v", err)
	}

	if mp.data["key1"].Value != "value1" {
		t.Fatal("expected persister to receive data")
	}
}

func TestIndexIncrement(t *testing.T) {
	s := &Store{
		Data:      make(map[string]persistence.Entry),
		Persister: &mockPersister{data: make(map[string]persistence.Entry)},
		WAL:       &mockWAL{},
	}

	if s.Index != 0 {
		t.Fatalf("expected initial index 0, got %d", s.Index)
	}

	s.Put("k1", "v1")
	if s.Index != 1 {
		t.Fatalf("expected index 1 after put, got %d", s.Index)
	}

	s.Delete("k1")
	if s.Index != 2 {
		t.Fatalf("expected index 2 after delete, got %d", s.Index)
	}
}

func TestExecUpdatesIndexAndTerm(t *testing.T) {
	s := &Store{
		Data:      make(map[string]persistence.Entry),
		Index:     4,
		Persister: &mockPersister{data: make(map[string]persistence.Entry)},
		WAL:       &mockWAL{},
	}

	commands := []persistence.WAL{
		{Command: "PUT", Key: "a", Index: "5", CurrentTerm: "3", Value: persistence.Entry{Value: "1"}},
	}

	if err := s.Exec(commands); err != nil {
		t.Fatalf("exec failed: %v", err)
	}

	if s.Index != 5 {
		t.Fatalf("expected index 5, got %d", s.Index)
	}
	if s.CurrentTerm != 3 {
		t.Fatalf("expected term 3, got %d", s.CurrentTerm)
	}
}

func TestRealWALAppendAndLoad(t *testing.T) {
	tmp := t.TempDir()
	wal := &persistence.WALLoader{
		WALPath: tmp + "/wal.log",
		WALMax:  100,
		WALChan: make(chan struct{}, 1),
	}

	s := &Store{
		Data:      make(map[string]persistence.Entry),
		Persister: &mockPersister{data: make(map[string]persistence.Entry)},
		WAL:       wal,
	}

	err := s.Put("key1", "value1")
	if err != nil {
		t.Fatalf("put failed: %v", err)
	}

	logs, err := wal.LoadWAL()
	if err != nil {
		t.Fatalf("load wal failed: %v", err)
	}
	if len(logs) != 1 {
		t.Fatalf("expected 1 log entry, got %d", len(logs))
	}
	if logs[0].Key != "key1" || logs[0].Value.Value != "value1" {
		t.Fatalf("unexpected log entry: %+v", logs[0])
	}
}

func TestRealWALExec(t *testing.T) {
	tmp := t.TempDir()
	walPath := tmp + "/wal.log"
	wal := &persistence.WALLoader{
		WALPath: walPath,
		WALMax:  100,
		WALChan: make(chan struct{}, 1),
	}

	s1 := &Store{
		Data:      make(map[string]persistence.Entry),
		Persister: &mockPersister{data: make(map[string]persistence.Entry)},
		WAL:       wal,
	}

	s1.Put("a", "1")
	s1.Put("b", "2")

	// Simulate restart by loading WAL into a new store
	logs, err := wal.LoadWAL()
	if err != nil {
		t.Fatalf("load wal failed: %v", err)
	}

	s2 := &Store{
		Data:      make(map[string]persistence.Entry),
		Persister: &mockPersister{data: make(map[string]persistence.Entry)},
		WAL:       wal,
	}
	if err := s2.Exec(logs); err != nil {
		t.Fatalf("exec failed: %v", err)
	}

	v, err := s2.Get("a")
	if err != nil || v != "1" {
		t.Fatalf("expected a=1, got %s, err=%v", v, err)
	}
	v, err = s2.Get("b")
	if err != nil || v != "2" {
		t.Fatalf("expected b=2, got %s, err=%v", v, err)
	}

	os.Remove(walPath)
}
