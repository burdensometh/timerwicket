package work

import (
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
)

const traceFile = "attempts.jsonl"
const traceSize = 4 * 1024 * 1024

type TraceJournal struct {
	mu       sync.Mutex
	file     *os.File
	root     string
	bytes    int64
	failures atomic.Uint64
}

func OpenTraceJournal(root string) (*TraceJournal, error) {
	file, err := os.OpenFile(filepath.Join(root, traceFile), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return nil, err
	}
	return &TraceJournal{file: file, root: root}, nil
}

func (j *TraceJournal) Close() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.file == nil {
		return nil
	}
	err := j.file.Close()
	j.file = nil
	return err
}

func (j *TraceJournal) Failures() uint64 {
	return j.failures.Load()
}

func (j *TraceJournal) Record(trace Trace) {
	data, err := json.Marshal(trace)
	if err != nil {
		j.failures.Add(1)
		return
	}
	data = append(data, '\n')
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.file == nil {
		j.failures.Add(1)
		return
	}
	if j.bytes+int64(len(data)) > traceSize {
		if err := j.roll(); err != nil {
			j.failures.Add(1)
			return
		}
	}
	n, err := j.file.Write(data)
	j.bytes += int64(n)
	if err != nil || n != len(data) {
		j.failures.Add(1)
	}
}

func (j *TraceJournal) roll() error {
	path := filepath.Join(j.root, traceFile)
	if err := os.Rename(path, path+".previous"); err != nil {
		return err
	}
	next, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return errors.Join(err, os.Rename(path+".previous", path))
	}
	previous := j.file
	j.file = next
	j.bytes = 0
	return previous.Close()
}

func DecodeTrace(reader io.Reader, visit func(Trace) error) error {
	decoder := json.NewDecoder(reader)
	for {
		var record Trace
		if err := decoder.Decode(&record); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		if err := visit(record); err != nil {
			return err
		}
	}
}
