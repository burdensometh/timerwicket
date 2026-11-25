package observe

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"timerwicket/internal/timing"
)

type Process struct {
	PID          int            `json:"pid"`
	Sampled      timing.Reading `json:"sampled"`
	CollectionNS int64          `json:"collection_ns"`
	UserTicks    uint64         `json:"user_ticks"`
	SystemTicks  uint64         `json:"system_ticks"`
	StartTicks   uint64         `json:"start_ticks"`
	SchedulingNS uint64         `json:"scheduling_ns"`
	WaitingNS    uint64         `json:"waiting_ns"`
	ContextIn    uint64         `json:"voluntary_context_switches"`
	ContextOut   uint64         `json:"involuntary_context_switches"`
	RSSBytes     uint64         `json:"rss_bytes"`
	OpenFDs      int            `json:"open_fds"`
	Threads      uint64         `json:"threads"`
	GoRoutines   int            `json:"goroutines"`
	HeapAlloc    uint64         `json:"heap_alloc_bytes"`
	HeapObjects  uint64         `json:"heap_objects"`
	ReadBytes    uint64         `json:"read_bytes"`
	WriteBytes   uint64         `json:"write_bytes"`
	IOReadCalls  uint64         `json:"read_syscalls"`
	IOWriteCalls uint64         `json:"write_syscalls"`
	Issues       []string       `json:"issues,omitempty"`
}

type Collector struct {
	clock *timing.Clock
	root  string
	pid   int
}

func NewCollector(clock *timing.Clock) *Collector {
	pid := os.Getpid()
	return &Collector{clock: clock, root: filepath.Join("/proc", strconv.Itoa(pid)), pid: pid}
}

func (c *Collector) Take() Process {
	start := time.Now()
	p := Process{PID: c.pid, Sampled: c.clock.Read()}
	for _, item := range []struct {
		name   string
		decode func(string) error
	}{
		{"stat", p.stat},
		{"status", p.status},
		{"io", p.io},
		{"schedstat", p.sched},
	} {
		data, err := readProc(filepath.Join(c.root, item.name))
		if err == nil {
			err = item.decode(data)
		}
		if err != nil {
			p.Issues = append(p.Issues, item.name+": "+err.Error())
		}
	}
	entries, err := os.ReadDir(filepath.Join(c.root, "fd"))
	if err != nil {
		p.Issues = append(p.Issues, "fd: "+err.Error())
	} else {
		p.OpenFDs = max(0, len(entries)-1)
	}
	p.GoRoutines = runtime.NumGoroutine()
	var memory runtime.MemStats
	runtime.ReadMemStats(&memory)
	p.HeapAlloc = memory.HeapAlloc
	p.HeapObjects = memory.HeapObjects
	p.CollectionNS = time.Since(start).Nanoseconds()
	return p
}

func readProc(path string) (string, error) {
	file, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer file.Close()
	const limit = 128 * 1024
	data, err := io.ReadAll(io.LimitReader(file, limit+1))
	if err != nil {
		return "", err
	}
	if len(data) > limit {
		return "", errors.New("proc sample too large")
	}
	return string(data), nil
}

func (p *Process) stat(data string) error {
	closeName := strings.LastIndexByte(data, ')')
	if closeName < 0 {
		return errors.New("missing process name delimiter")
	}
	fields := strings.Fields(data[closeName+1:])
	if len(fields) < 22 {
		return errors.New("short stat sample")
	}
	for _, field := range []struct {
		index  int
		result *uint64
	}{
		{11, &p.UserTicks},
		{12, &p.SystemTicks},
		{17, &p.Threads},
		{19, &p.StartTicks},
	} {
		number, err := strconv.ParseUint(fields[field.index], 10, 64)
		if err != nil {
			return err
		}
		*field.result = number
	}
	return nil
}

func (p *Process) sched(data string) error {
	fields := strings.Fields(data)
	if len(fields) < 2 {
		return errors.New("short schedstat sample")
	}
	var err error
	p.SchedulingNS, err = strconv.ParseUint(fields[0], 10, 64)
	if err != nil {
		return err
	}
	p.WaitingNS, err = strconv.ParseUint(fields[1], 10, 64)
	return err
}

func (p *Process) status(data string) error {
	return parseNamed(data, map[string]processField{
		"VmRSS":                      {&p.RSSBytes, 1024},
		"voluntary_ctxt_switches":    {&p.ContextIn, 1},
		"nonvoluntary_ctxt_switches": {&p.ContextOut, 1},
	})
}

func (p *Process) io(data string) error {
	return parseNamed(data, map[string]processField{
		"read_bytes":  {&p.ReadBytes, 1},
		"write_bytes": {&p.WriteBytes, 1},
		"syscr":       {&p.IOReadCalls, 1},
		"syscw":       {&p.IOWriteCalls, 1},
	})
}

type processField struct {
	result   *uint64
	multiple uint64
}

func parseNamed(data string, pick map[string]processField) error {
	lines := bufio.NewScanner(strings.NewReader(data))
	read := make(map[string]bool)
	for lines.Scan() {
		name, rest, ok := strings.Cut(lines.Text(), ":")
		field, known := pick[name]
		if !ok || !known {
			continue
		}
		parts := strings.Fields(rest)
		if len(parts) == 0 {
			return fmt.Errorf("field %q has no value", name)
		}
		if field.multiple == 1024 && (len(parts) != 2 || parts[1] != "kB") {
			return fmt.Errorf("field %q has an unexpected unit", name)
		}
		value, err := strconv.ParseUint(parts[0], 10, 64)
		if err != nil {
			return err
		}
		*field.result = value * field.multiple
		read[name] = true
	}
	if len(read) != len(pick) {
		return errors.New("requested fields missing")
	}
	return lines.Err()
}
