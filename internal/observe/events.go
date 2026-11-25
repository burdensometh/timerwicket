package observe

import (
	"context"
	"errors"
	"sync"

	"timerwicket/internal/timing"
)

type Event struct {
	Seq          uint64         `json:"seq"`
	Type         string         `json:"type"`
	Time         timing.Reading `json:"time"`
	Job          uint64         `json:"job,omitempty"`
	Attempt      uint32         `json:"attempt,omitempty"`
	Owner        string         `json:"owner,omitempty"`
	Channel      string         `json:"channel,omitempty"`
	Lane         string         `json:"lane,omitempty"`
	PreviousLane string         `json:"previous_lane,omitempty"`
	Revision     uint64         `json:"policy_generation,omitempty"`
	Deadline     timing.Tick    `json:"deadline_tick_ns,omitempty"`
	Detail       string         `json:"detail,omitempty"`
}

type Filter struct {
	After    uint64       `json:"after,omitempty"`
	Before   uint64       `json:"before,omitempty"`
	FromTick *timing.Tick `json:"from_tick_ns,omitempty"`
	ToTick   *timing.Tick `json:"to_tick_ns,omitempty"`
	Job      uint64       `json:"job,omitempty"`
	Type     string       `json:"type,omitempty"`
	Lane     string       `json:"lane,omitempty"`
	Limit    int          `json:"limit,omitempty"`
}

func (f Filter) Check() error {
	if f.Limit < 0 || f.Limit > 256 {
		return errors.New("event limit must be between 0 and 256")
	}
	if f.Before != 0 && f.Before <= f.After {
		return errors.New("invalid sequence window")
	}
	if f.FromTick != nil && f.ToTick != nil && *f.FromTick > *f.ToTick {
		return errors.New("invalid monotonic window")
	}
	if len(f.Type) > 48 || len(f.Lane) > 24 {
		return errors.New("filter is too long")
	}
	return nil
}

func (f Filter) matches(event Event) bool {
	return (f.Job == 0 || f.Job == event.Job) &&
		(f.Type == "" || f.Type == event.Type) &&
		(f.Lane == "" || f.Lane == event.Lane) &&
		(f.FromTick == nil || event.Time.Tick >= *f.FromTick) &&
		(f.ToTick == nil || event.Time.Tick < *f.ToTick)
}

type Page struct {
	Events []Event `json:"events"`
	Cursor uint64  `json:"cursor"`
	Oldest uint64  `json:"oldest"`
	Latest uint64  `json:"latest"`
	Lost   bool    `json:"lost"`
	More   bool    `json:"more"`
}

// Ring provides immutable snapshots and a waitable publication cursor.
type Ring struct {
	mu      sync.Mutex
	items   []Event
	next    uint64
	used    int
	changed chan struct{}
}

func NewRing(capacity int) *Ring {
	return &Ring{
		items:   make([]Event, max(1, capacity)),
		next:    1,
		changed: make(chan struct{}),
	}
}

func (r *Ring) Append(event Event) uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	event.Seq = r.next
	r.items[(r.next-1)%uint64(len(r.items))] = event
	if r.used < len(r.items) {
		r.used++
	}
	r.next++
	close(r.changed)
	r.changed = make(chan struct{})
	return event.Seq
}

func (r *Ring) Read(f Filter) (Page, error) {
	if err := f.Check(); err != nil {
		return Page{}, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.readLocked(f), nil
}

func (r *Ring) readLocked(f Filter) Page {
	limit := f.Limit
	if limit == 0 {
		limit = 64
	}
	oldest := r.next - uint64(r.used)
	page := Page{
		Events: make([]Event, 0, limit), Cursor: f.After, Oldest: oldest, Latest: r.next - 1,
		Lost: f.After != 0 && f.After < oldest-1,
	}
	if f.After >= page.Latest {
		return page
	}
	end := r.next
	if f.Before != 0 && f.Before < end {
		end = f.Before
	}
	for seq := max(oldest, f.After+1); seq < end; seq++ {
		event := r.items[(seq-1)%uint64(len(r.items))]
		if f.matches(event) {
			if len(page.Events) == limit {
				page.More = true
				break
			}
			page.Events = append(page.Events, event)
		}
		page.Cursor = seq
	}
	return page
}

func (r *Ring) Wait(ctx context.Context, f Filter) (Page, error) {
	if err := f.Check(); err != nil {
		return Page{}, err
	}
	for {
		r.mu.Lock()
		page := r.readLocked(f)
		changed := r.changed
		r.mu.Unlock()
		if len(page.Events) != 0 || page.Lost || f.Before != 0 && page.Latest >= f.Before {
			return page, nil
		}
		f.After = page.Cursor
		select {
		case <-ctx.Done():
			return page, ctx.Err()
		case <-changed:
		}
	}
}

func (r *Ring) Bounds() (oldest, latest uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.next - uint64(r.used), r.next - 1
}
