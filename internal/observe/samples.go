package observe

import (
	"context"
	"errors"
	"math"
	"sync"
	"time"
)

type Sample struct {
	Sequence uint64  `json:"seq"`
	Process  Process `json:"process"`
}

type SamplePage struct {
	Samples []Sample `json:"samples"`
	Oldest  uint64   `json:"oldest"`
	Latest  uint64   `json:"latest"`
	Lost    bool     `json:"lost"`
}

type Sampler struct {
	collector *Collector
	period    time.Duration
	mu        sync.Mutex
	buffer    []Sample
	next      uint64
	used      int
	collect   sync.Mutex
}

func NewSampler(collector *Collector, period time.Duration, capacity int) *Sampler {
	return &Sampler{
		collector: collector,
		period:    period,
		buffer:    make([]Sample, max(2, capacity)),
		next:      1,
	}
}

func (s *Sampler) Take() Sample {
	s.collect.Lock()
	defer s.collect.Unlock()
	process := s.collector.Take()
	s.mu.Lock()
	defer s.mu.Unlock()
	sample := Sample{Sequence: s.next, Process: process}
	s.buffer[(s.next-1)%uint64(len(s.buffer))] = sample
	s.next++
	s.used = min(s.used+1, len(s.buffer))
	return sample
}

func (s *Sampler) Run(ctx context.Context) {
	s.Take()
	ticker := time.NewTicker(s.period)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.Take()
		}
	}
}

func (s *Sampler) Read(after uint64, limit int) (SamplePage, error) {
	if limit < 0 || limit > 128 {
		return SamplePage{}, errors.New("sample limit must be between 0 and 128")
	}
	if limit == 0 {
		limit = 16
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	oldest := s.next - uint64(s.used)
	page := SamplePage{
		Samples: make([]Sample, 0, limit), Oldest: oldest, Latest: s.next - 1,
		Lost: after != 0 && after < oldest-1,
	}
	if after >= s.next-1 {
		return page, nil
	}
	for seq := max(after+1, oldest); seq < s.next && len(page.Samples) < limit; seq++ {
		page.Samples = append(page.Samples, s.buffer[(seq-1)%uint64(len(s.buffer))])
	}
	return page, nil
}

type ProcessDelta struct {
	From          uint64 `json:"from"`
	To            uint64 `json:"to"`
	ElapsedNS     int64  `json:"elapsed_ns"`
	UserTicks     uint64 `json:"user_ticks"`
	SystemTicks   uint64 `json:"system_ticks"`
	ReadCalls     uint64 `json:"read_calls"`
	WriteCalls    uint64 `json:"write_calls"`
	RSSDeltaBytes int64  `json:"rss_delta_bytes"`
	FDDelta       int    `json:"fd_delta"`
}

func (s *Sampler) Compare(from, to uint64) (ProcessDelta, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	oldest := s.next - uint64(s.used)
	if from < oldest || to >= s.next || to <= from {
		return ProcessDelta{}, errors.New("comparison endpoints must be retained in increasing order")
	}
	a := s.buffer[(from-1)%uint64(len(s.buffer))].Process
	b := s.buffer[(to-1)%uint64(len(s.buffer))].Process
	if len(a.Issues) != 0 || len(b.Issues) != 0 {
		return ProcessDelta{}, errors.New("process comparison requires complete samples")
	}
	if a.StartTicks != b.StartTicks || a.PID != b.PID {
		return ProcessDelta{}, errors.New("process comparison endpoints disagree on process identity")
	}
	if b.UserTicks < a.UserTicks || b.SystemTicks < a.SystemTicks ||
		b.IOReadCalls < a.IOReadCalls || b.IOWriteCalls < a.IOWriteCalls {
		return ProcessDelta{}, errors.New("process counters moved backwards")
	}
	if a.RSSBytes > math.MaxInt64 || b.RSSBytes > math.MaxInt64 {
		return ProcessDelta{}, errors.New("RSS delta is out of range")
	}
	return ProcessDelta{
		From: from, To: to, ElapsedNS: int64(b.Sampled.Tick - a.Sampled.Tick),
		UserTicks: b.UserTicks - a.UserTicks, SystemTicks: b.SystemTicks - a.SystemTicks,
		ReadCalls: b.IOReadCalls - a.IOReadCalls, WriteCalls: b.IOWriteCalls - a.IOWriteCalls,
		RSSDeltaBytes: int64(b.RSSBytes) - int64(a.RSSBytes), FDDelta: b.OpenFDs - a.OpenFDs,
	}, nil
}
