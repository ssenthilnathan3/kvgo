package persistence

type WALWriter interface {
	AppendLog(currentTerm int64, index int64, timestamp string, command string, key string, value string) error
	LoadWAL() ([]WAL, error)
	TruncateLog() error
}
