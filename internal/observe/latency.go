package observe

import (
	"sync"
	"time"
)

var latencyEdges = []time.Duration{
	100 * time.Microsecond, time.Millisecond, 5 * time.Millisecond,
	10 * time.Millisecond, 25 * time.Millisecond, 50 * time.Millisecond,
	100 * time.Millisecond, 250 * time.Millisecond, 500 * time.Millisecond,
	time.Second, 2 * time.Second, 5 * time.Second, 10 * time.Second, time.Minute,
}

type Series struct {
	Counts []uint64 `json:"counts"`
	Total  uint64   `json:"total"`
	MaxNS  int64    `json:"max_ns"`
}

type Histograms struct {
	Queue     map[string]Series `json:"queue"`
	Execution map[string]Series `json:"execution"`
	Terminal  map[string]Series `json:"terminal"`
	EdgesNS   []int64           `json:"edges_ns"`
}

type Latencies struct {
	mu        sync.Mutex
	queue     map[string]*Series
	execution map[string]*Series
	terminal  map[string]*Series
}

func NewLatencies() *Latencies {
	return &Latencies{
		queue:     make(map[string]*Series),
		execution: make(map[string]*Series),
		terminal:  make(map[string]*Series),
	}
}

func (l *Latencies) Queue(lane string, duration time.Duration) {
	l.add(l.queue, lane, duration)
}

func (l *Latencies) Execution(lane string, duration time.Duration) {
	l.add(l.execution, lane, duration)
}

func (l *Latencies) Terminal(status string, duration time.Duration) {
	l.add(l.terminal, status, duration)
}

func (l *Latencies) add(group map[string]*Series, key string, duration time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if duration < 0 {
		return
	}
	series := group[key]
	if series == nil {
		series = &Series{Counts: make([]uint64, len(latencyEdges)+1)}
		group[key] = series
	}
	bucket := len(latencyEdges)
	for i, edge := range latencyEdges {
		if duration <= edge {
			bucket = i
			break
		}
	}
	series.Total++
	series.Counts[bucket]++
	series.MaxNS = max(series.MaxNS, duration.Nanoseconds())
}

func (l *Latencies) Snapshot() Histograms {
	l.mu.Lock()
	defer l.mu.Unlock()
	edges := make([]int64, len(latencyEdges))
	for i, edge := range latencyEdges {
		edges[i] = edge.Nanoseconds()
	}
	return Histograms{
		Queue: snapshot(l.queue), Execution: snapshot(l.execution), Terminal: snapshot(l.terminal),
		EdgesNS: edges,
	}
}

func snapshot(source map[string]*Series) map[string]Series {
	result := make(map[string]Series, len(source))
	for name, series := range source {
		result[name] = Series{
			Counts: append([]uint64(nil), series.Counts...), Total: series.Total, MaxNS: series.MaxNS,
		}
	}
	return result
}
