package persistence

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
)

const DB = "data.json"
const WALPath = "wal.log"
const WALMax = 1250

type Entry struct {
	Value     string `json:"string"`
	Timestamp int64  `json:"version"`
}

type WAL struct {
	Command     string `json:"command"`
	Index       string `json:"index"`
	CurrentTerm string `json:"current_term"`
	Key         string `json:"key"`
	Value       Entry  `json:"value"`
}

type WALLoader struct {
	mu       sync.Mutex
	WALPath  string
	WALIndex int64
	WALMax   int64
	WALChan  chan struct{}
}

type Persister interface {
	Load() (map[string]Entry, error)
	Save(map[string]Entry) error
}

type JSONFilePersister struct {
	Path string
}

func (p *JSONFilePersister) Load() (map[string]Entry, error) {
	data := make(map[string]Entry)

	file, err := os.ReadFile(p.Path)
	if err != nil {
		if os.IsNotExist(err) {
			return data, nil
		}
		return nil, err
	}

	if len(file) == 0 {
		return data, nil
	}

	if err := json.Unmarshal(file, &data); err != nil {
		return nil, err
	}
	return data, nil
}

func (p *JSONFilePersister) Save(data map[string]Entry) error {
	encoded, err := json.MarshalIndent(data, "", " ")
	if err != nil {
		return err
	}

	dir := filepath.Dir(p.Path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}

	tmp, err := os.CreateTemp(dir, ".snapshot-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	defer os.Remove(tmpPath)

	if err := tmp.Chmod(0o644); err != nil {
		tmp.Close()
		return err
	}
	if _, err := tmp.Write(encoded); err != nil {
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
	if err := os.Rename(tmpPath, p.Path); err != nil {
		return err
	}

	dirFile, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer dirFile.Close()
	return dirFile.Sync()
}

func parseWAL(file []byte) ([]WAL, int64, error) {
	lines := strings.Split(strings.TrimSpace(string(file)), "\n")
	logs := make([]WAL, 0, len(lines))
	for _, line := range lines {
		if strings.TrimSpace(line) == "" {
			continue
		}

		entry, err := parseWALLine(line)
		if err != nil {
			return nil, 0, err
		}
		logs = append(logs, entry)
	}
	return logs, int64(len(logs)), nil
}

func parseWALLine(line string) (WAL, error) {
	var entry WAL
	if strings.HasPrefix(strings.TrimSpace(line), "{") {
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			return WAL{}, fmt.Errorf("invalid JSON WAL entry: %w", err)
		}
		if err := validateWAL(entry); err != nil {
			return WAL{}, err
		}
		return entry, nil
	}

	// Backward compatibility for WAL files written before JSON-lines was used.
	fields := strings.Split(line, "\t")
	if len(fields) < 5 {
		return WAL{}, fmt.Errorf("invalid WAL entry: %s", line)
	}

	timestamp, err := strconv.ParseInt(fields[0], 10, 64)
	if err != nil {
		return WAL{}, fmt.Errorf("invalid timestamp in WAL entry: %s", line)
	}
	entry = WAL{
		Command:     fields[1],
		Index:       fields[2],
		CurrentTerm: fields[3],
		Key:         fields[4],
		Value:       Entry{Timestamp: timestamp},
	}
	switch entry.Command {
	case "PUT":
		if len(fields) != 6 {
			return WAL{}, fmt.Errorf("invalid PUT WAL entry: %s", line)
		}
		entry.Value.Value = fields[5]
	case "DELETE":
		if len(fields) != 5 && !(len(fields) == 6 && fields[5] == "") {
			return WAL{}, fmt.Errorf("invalid DELETE WAL entry: %s", line)
		}
	default:
		return WAL{}, fmt.Errorf("unknown WAL command %q", entry.Command)
	}
	if err := validateWAL(entry); err != nil {
		return WAL{}, err
	}
	return entry, nil
}

func validateWAL(entry WAL) error {
	if entry.Command != "PUT" && entry.Command != "DELETE" {
		return fmt.Errorf("unknown WAL command %q", entry.Command)
	}
	if entry.Key == "" {
		return fmt.Errorf("WAL key cannot be empty")
	}
	index, err := strconv.ParseInt(entry.Index, 10, 64)
	if err != nil || index <= 0 {
		return fmt.Errorf("invalid WAL index %q", entry.Index)
	}
	term, err := strconv.ParseInt(entry.CurrentTerm, 10, 64)
	if err != nil || term < 0 {
		return fmt.Errorf("invalid WAL term %q", entry.CurrentTerm)
	}
	return nil
}

func (ld *WALLoader) LoadWAL() ([]WAL, error) {
	ld.mu.Lock()
	defer ld.mu.Unlock()

	file, err := os.ReadFile(ld.WALPath)
	if err != nil {
		if os.IsNotExist(err) {
			ld.WALIndex = 0
			return []WAL{}, nil
		}
		return nil, err
	}
	if len(file) == 0 {
		ld.WALIndex = 0
		return []WAL{}, nil
	}

	logs, walCount, err := parseWAL(file)
	if err != nil {
		return nil, err
	}
	ld.WALIndex = walCount
	return logs, nil
}

func (ld *WALLoader) AppendLog(currentTerm int64, index int64, timestamp string, command string, key string, value string) error {
	ld.mu.Lock()
	defer ld.mu.Unlock()

	ts, err := strconv.ParseInt(timestamp, 10, 64)
	if err != nil {
		return fmt.Errorf("invalid WAL timestamp %q: %w", timestamp, err)
	}
	entry := WAL{
		Command:     command,
		Index:       strconv.FormatInt(index, 10),
		CurrentTerm: strconv.FormatInt(currentTerm, 10),
		Key:         key,
		Value:       Entry{Value: value, Timestamp: ts},
	}
	if err := validateWAL(entry); err != nil {
		return err
	}
	encoded, err := json.Marshal(entry)
	if err != nil {
		return err
	}

	f, err := os.OpenFile(ld.WALPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(append(encoded, '\n')); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}

	ld.WALIndex++
	if ld.WALMax > 0 && ld.WALIndex >= ld.WALMax && ld.WALChan != nil {
		select {
		case ld.WALChan <- struct{}{}:
		default:
		}
	}
	return nil
}

func (ld *WALLoader) TruncateLog() error {
	ld.mu.Lock()
	defer ld.mu.Unlock()

	if _, err := os.Stat(ld.WALPath); os.IsNotExist(err) {
		ld.WALIndex = 0
		return nil
	}

	inputFile, err := os.Open(ld.WALPath)
	if err != nil {
		return fmt.Errorf("open WAL: %w", err)
	}

	var lines []string
	scanner := bufio.NewScanner(inputFile)
	for scanner.Scan() {
		if line := strings.TrimSpace(scanner.Text()); line != "" {
			lines = append(lines, line)
		}
	}
	if err := scanner.Err(); err != nil {
		inputFile.Close()
		return fmt.Errorf("read WAL: %w", err)
	}
	if err := inputFile.Close(); err != nil {
		return err
	}

	if ld.WALMax <= 0 || len(lines) <= int(ld.WALMax) {
		ld.WALIndex = int64(len(lines))
		return nil
	}
	lines = lines[len(lines)-int(ld.WALMax):]

	tempPath := ld.WALPath + ".tmp"
	tempFile, err := os.OpenFile(tempPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("create temporary WAL: %w", err)
	}
	writer := bufio.NewWriter(tempFile)
	for _, line := range lines {
		if _, err := writer.WriteString(line + "\n"); err != nil {
			tempFile.Close()
			return fmt.Errorf("write temporary WAL: %w", err)
		}
	}
	if err := writer.Flush(); err != nil {
		tempFile.Close()
		return fmt.Errorf("flush temporary WAL: %w", err)
	}
	if err := tempFile.Sync(); err != nil {
		tempFile.Close()
		return err
	}
	if err := tempFile.Close(); err != nil {
		return err
	}
	if err := os.Rename(tempPath, ld.WALPath); err != nil {
		return fmt.Errorf("replace WAL: %w", err)
	}

	ld.WALIndex = int64(len(lines))
	return nil
}
