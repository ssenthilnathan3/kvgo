package store

import (
	"fmt"
	"path/filepath"
	"sync"
	"testing"

	"github.com/ssenthilnathan3/kvgo/internal/persistence"
)

func TestConcurrentWritesAndCheckpointsRecoverExactly(t *testing.T) {
	dir := t.TempDir()
	persister := &persistence.JSONFilePersister{Path: filepath.Join(dir, "data.json")}
	wal := &persistence.WALLoader{
		WALPath: filepath.Join(dir, "wal.log"),
		WALMax:  10_000,
		WALChan: make(chan struct{}, 1),
	}
	store := &Store{
		Data:      make(map[string]persistence.Entry),
		Persister: persister,
		WAL:       wal,
	}

	var group sync.WaitGroup
	for worker := 0; worker < 4; worker++ {
		worker := worker
		group.Add(1)
		go func() {
			defer group.Done()
			for item := 0; item < 25; item++ {
				key := fmt.Sprintf("%d-%d", worker, item)
				if err := store.Put(key, "value"); err != nil {
					t.Errorf("put %s: %v", key, err)
					return
				}
			}
		}()
	}
	for checkpoint := 0; checkpoint < 10; checkpoint++ {
		group.Add(1)
		go func() {
			defer group.Done()
			if err := store.Checkpoint(); err != nil {
				t.Errorf("checkpoint: %v", err)
			}
		}()
	}
	group.Wait()
	if err := store.Checkpoint(); err != nil {
		t.Fatal(err)
	}

	snapshot, err := persister.Load()
	if err != nil {
		t.Fatal(err)
	}
	logs, err := wal.LoadWAL()
	if err != nil {
		t.Fatal(err)
	}
	recovered := &Store{
		Data:        snapshot.Data,
		CurrentTerm: snapshot.CurrentTerm,
		Index:       snapshot.Index,
		Persister:   persister,
		WAL:         wal,
	}
	if err := recovered.Exec(logs); err != nil {
		t.Fatal(err)
	}
	if recovered.Index != 100 || len(recovered.Data) != 100 {
		t.Fatalf("recovered index=%d keys=%d, want 100/100", recovered.Index, len(recovered.Data))
	}
}
