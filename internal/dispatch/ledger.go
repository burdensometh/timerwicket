package dispatch

import (
	"errors"
	"sort"
	"time"

	"timerwicket/internal/policy"
	"timerwicket/internal/timing"
)

type LedgerCursor struct {
	Deadline timing.Tick `json:"deadline_tick_ns"`
	Job      uint64      `json:"job"`
}

type LedgerFilter struct {
	Lane     policy.Lane    `json:"lane,omitempty"`
	Channel  policy.Channel `json:"channel,omitempty"`
	State    Status         `json:"state,omitempty"`
	WithinMS int64          `json:"within_ms,omitempty"`
	After    LedgerCursor   `json:"after,omitempty"`
	Limit    int            `json:"limit,omitempty"`
}

type LedgerEntry struct {
	Cursor             LedgerCursor   `json:"cursor"`
	State              Status         `json:"state"`
	Channel            policy.Channel `json:"channel"`
	BookedLane         policy.Lane    `json:"booked_lane"`
	PolicyRoute        policy.Lane    `json:"current_route"`
	Accepted           timing.Tick    `json:"accepted_tick_ns"`
	AcceptedGeneration uint64         `json:"accepted_generation"`
	RemainingNS        int64          `json:"remaining_ns"`
	EligibleAt         timing.Tick    `json:"eligible_tick_ns,omitempty"`
	RetryMinimumNS     int64          `json:"retry_minimum_ns,omitempty"`
	Attempts           int            `json:"attempts"`
	HeldSlot           bool           `json:"held_slot"`
	ReservationID      uint64         `json:"reservation_id,omitempty"`
	EffectCommitted    bool           `json:"effect_committed"`
	Capacity           string         `json:"capacity"`
}

type LedgerPage struct {
	Reading          timing.Reading `json:"reading"`
	PolicyGeneration uint64         `json:"policy_generation"`
	Selected         int            `json:"selected"`
	Entries          []LedgerEntry  `json:"entries"`
	Next             LedgerCursor   `json:"next"`
	More             bool           `json:"more"`
}

func (f LedgerFilter) validate() error {
	if f.Limit < 0 || f.Limit > 128 || f.WithinMS < 0 || f.WithinMS > 600000 {
		return errors.New("deadline ledger filter exceeds supported limits")
	}
	if f.After.Job == 0 && f.After.Deadline != 0 || f.After.Job != 0 && f.After.Deadline <= 0 {
		return errors.New("deadline cursor needs both job and tick")
	}
	if f.Lane != "" {
		known := false
		for _, lane := range policy.Lanes() {
			known = known || lane == f.Lane
		}
		if !known {
			return errors.New("unknown deadline ledger lane")
		}
	}
	if f.Channel != "" && !policy.IsChannel(f.Channel) {
		return errors.New("unknown deadline ledger channel")
	}
	switch f.State {
	case "", Queued, Running, Backoff:
		return nil
	default:
		return errors.New("deadline ledger only lists active jobs")
	}
}

// Ledger summarizes live deadline debt in deadline order. Subsequent pages
// reflect their own snapshot, since terminal and canceled jobs disappear.
func (s *Supervisor) Ledger(filter LedgerFilter) (LedgerPage, error) {
	if err := filter.validate(); err != nil {
		return LedgerPage{}, err
	}
	now, generation, entries := s.ledgerEntries(filter)
	sort.Slice(entries, func(i, j int) bool {
		left, right := entries[i].Cursor, entries[j].Cursor
		if left.Deadline != right.Deadline {
			return left.Deadline < right.Deadline
		}
		return left.Job < right.Job
	})
	limit := filter.Limit
	if limit == 0 {
		limit = 32
	}
	page := LedgerPage{
		Reading: now, PolicyGeneration: generation, Selected: len(entries),
		Next: filter.After, More: len(entries) > limit,
		Entries: entries[:min(len(entries), limit)],
	}
	if count := len(page.Entries); count > 0 {
		page.Next = page.Entries[count-1].Cursor
	}
	return page, nil
}

func (s *Supervisor) ledgerEntries(filter LedgerFilter) (timing.Reading, uint64, []LedgerEntry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.clock.Read()
	s.processDueLocked(now.Tick)
	revision := s.book.Current()
	until := now.Tick.Add(time.Duration(filter.WithinMS) * time.Millisecond)
	entries := make([]LedgerEntry, 0, min(s.active, 128))
	for _, j := range s.jobs {
		view := &j.view
		if view.Status.Terminal() ||
			filter.State != "" && filter.State != view.Status ||
			filter.Channel != "" && filter.Channel != view.Channel ||
			filter.Lane != "" && filter.Lane != view.Lane {
			continue
		}
		if filter.WithinMS != 0 && view.Deadline > until {
			continue
		}
		if view.Deadline < filter.After.Deadline ||
			view.Deadline == filter.After.Deadline && view.ID <= filter.After.Job {
			continue
		}
		entries = append(entries, s.makeLedgerEntry(j, now.Tick, revision.Config))
	}
	return now, revision.Generation, entries
}

func (s *Supervisor) makeLedgerEntry(j *job, now timing.Tick, cfg policy.Config) LedgerEntry {
	view := &j.view
	entry := LedgerEntry{
		Cursor: LedgerCursor{Deadline: view.Deadline, Job: view.ID},
		State:  view.Status, Channel: view.Channel, BookedLane: view.Lane,
		PolicyRoute: cfg.Routes[view.Channel], Accepted: view.Acceptance.Tick,
		AcceptedGeneration: view.OriginalPolicy, RemainingNS: view.Deadline.Remaining(now).Nanoseconds(),
		Attempts: len(view.Attempts), HeldSlot: j.cancel != nil, ReservationID: j.reserved,
	}
	if view.RetryEnabled {
		entry.RetryMinimumNS = j.retry.MinimumRun().Nanoseconds()
	}
	switch view.Status {
	case Backoff:
		entry.Capacity = "backoff"
		entry.EligibleAt = view.RetryAt
	case Running:
		entry.Capacity = "in_flight"
		entry.EffectCommitted = j.activeAttempt().Effect != ""
	default:
		entry.EligibleAt = j.queuedAt
		limits := cfg.Lanes[view.Lane]
		switch {
		case limits.Paused:
			entry.Capacity = "paused"
		case s.running >= cfg.Workers:
			entry.Capacity = "global_capacity"
		case s.byLane[view.Lane] >= limits.Workers:
			entry.Capacity = "lane_capacity"
		case s.reservationForLocked(view.Channel, view.Lane) != nil:
			entry.Capacity = "reserved"
		default:
			entry.Capacity = "eligible"
		}
	}
	return entry
}
