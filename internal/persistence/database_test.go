package persistence

import (
	"testing"
)

func TestJSONFilePersisterLoadMissingFile(t *testing.T) {
	tmp := t.TempDir()
	p := &JSONFilePersister{Path: tmp + "/nonexistent.json"}

	data, err := p.Load()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(data.Data) != 0 {
		t.Fatalf("expected empty map, got %d entries", len(data.Data))
	}
}

func TestJSONFilePersisterSaveAndLoad(t *testing.T) {
	tmp := t.TempDir()
	p := &JSONFilePersister{Path: tmp + "/data.json"}

	data := map[string]Entry{
		"key1": {Value: "value1", Timestamp: 1234567890},
	}

	if err := p.Save(Snapshot{Data: data, CurrentTerm: 2, Index: 3}); err != nil {
		t.Fatalf("save failed: %v", err)
	}

	loaded, err := p.Load()
	if err != nil {
		t.Fatalf("load failed: %v", err)
	}

	if len(loaded.Data) != 1 {
		t.Fatalf("expected 1 entry, got %d", len(loaded.Data))
	}
	if loaded.Data["key1"].Value != "value1" {
		t.Fatalf("expected value1, got %s", loaded.Data["key1"].Value)
	}
	if loaded.CurrentTerm != 2 || loaded.Index != 3 {
		t.Fatalf("snapshot metadata was not preserved: %+v", loaded)
	}
}

func TestParseWALValidPUT(t *testing.T) {
	input := []byte("1234567890\tPUT\t1\t1\tkey1\tvalue1\n")
	logs, count, err := parseWAL(input)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if count != 1 {
		t.Fatalf("expected count 1, got %d", count)
	}
	if len(logs) != 1 {
		t.Fatalf("expected 1 log, got %d", len(logs))
	}
	if logs[0].Command != "PUT" || logs[0].Key != "key1" || logs[0].Value.Value != "value1" {
		t.Fatalf("unexpected log entry: %+v", logs[0])
	}
}

func TestParseWALValidDELETE(t *testing.T) {
	input := []byte("1234567890\tDELETE\t1\t1\tkey1\n")
	logs, count, err := parseWAL(input)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if count != 1 {
		t.Fatalf("expected count 1, got %d", count)
	}
	if len(logs) != 1 || logs[0].Command != "DELETE" {
		t.Fatalf("unexpected log entry: %+v", logs[0])
	}
}

func TestParseWALInvalidEntry(t *testing.T) {
	input := []byte("badentry\n")
	_, _, err := parseWAL(input)
	if err == nil {
		t.Fatal("expected error for invalid entry")
	}
}

func TestWALLoaderLoadWALMissingFile(t *testing.T) {
	ld := &WALLoader{WALPath: "/tmp/nonexistent_wal_" + t.Name()}
	logs, err := ld.LoadWAL()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(logs) != 0 {
		t.Fatalf("expected empty logs, got %d", len(logs))
	}
}

func TestWALLoaderEscapesArbitraryKeyAndValue(t *testing.T) {
	tmp := t.TempDir()
	ld := &WALLoader{
		WALPath: tmp + "/wal.log",
		WALMax:  10,
		WALChan: make(chan struct{}, 1),
	}
	key := "key\twith\nseparators"
	value := "value\twith\nseparators=and unicode ✓"
	if err := ld.AppendLog(1, 1, "1", "PUT", key, value); err != nil {
		t.Fatal(err)
	}
	logs, err := ld.LoadWAL()
	if err != nil {
		t.Fatal(err)
	}
	if len(logs) != 1 || logs[0].Key != key || logs[0].Value.Value != value {
		t.Fatalf("WAL round trip mismatch: %+v", logs)
	}
}

func TestWALLoaderAppendAndLoad(t *testing.T) {
	tmp := t.TempDir()
	ld := &WALLoader{
		WALPath: tmp + "/wal.log",
		WALMax:  10,
		WALChan: make(chan struct{}, 1),
	}

	if err := ld.AppendLog(1, 1, "1234567890", "PUT", "key1", "value1"); err != nil {
		t.Fatalf("append failed: %v", err)
	}

	if ld.WALIndex != 1 {
		t.Fatalf("expected WALIndex 1, got %d", ld.WALIndex)
	}

	logs, err := ld.LoadWAL()
	if err != nil {
		t.Fatalf("load failed: %v", err)
	}
	if len(logs) != 1 {
		t.Fatalf("expected 1 log, got %d", len(logs))
	}
}

func TestWALLoaderTruncateLog(t *testing.T) {
	tmp := t.TempDir()
	path := tmp + "/wal.log"
	ld := &WALLoader{
		WALPath:  path,
		WALMax:   3,
		WALIndex: 0,
		WALChan:  make(chan struct{}, 1),
	}

	for i := int64(1); i <= 5; i++ {
		if err := ld.AppendLog(1, i, "1234567890", "PUT", "key", "value"); err != nil {
			t.Fatalf("append failed: %v", err)
		}
	}

	if err := ld.TruncateLog(); err != nil {
		t.Fatalf("truncate failed: %v", err)
	}

	logs, err := ld.LoadWAL()
	if err != nil {
		t.Fatalf("load after truncate failed: %v", err)
	}
	if len(logs) != 0 {
		t.Fatalf("expected an empty WAL after checkpoint truncation, got %d", len(logs))
	}
}

func TestWALLoaderTruncateLogMissingFile(t *testing.T) {
	ld := &WALLoader{
		WALPath: "/tmp/nonexistent_wal_" + t.Name(),
	}
	if err := ld.TruncateLog(); err != nil {
		t.Fatalf("expected nil error for missing file, got %v", err)
	}
}

func TestWALLoaderAppendLogTriggersChannel(t *testing.T) {
	tmp := t.TempDir()
	ch := make(chan struct{}, 1)
	ld := &WALLoader{
		WALPath:  tmp + "/wal.log",
		WALMax:   2,
		WALIndex: 0,
		WALChan:  ch,
	}

	ld.AppendLog(1, 1, "1", "PUT", "k", "v")
	select {
	case <-ch:
		t.Fatal("should not trigger before WALMax")
	default:
	}

	ld.AppendLog(1, 2, "2", "PUT", "k", "v")
	select {
	case <-ch:
		// expected
	default:
		t.Fatal("expected channel signal after reaching WALMax")
	}
}
