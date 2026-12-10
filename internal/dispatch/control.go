package dispatch

import (
	"sort"

	"timerwicket/internal/observe"
	"timerwicket/internal/policy"
	"timerwicket/internal/timing"
)

type PolicyResult struct {
	Revision policy.Revision `json:"revision"`
	Changes  []policy.Change `json:"changes"`
	Remapped int             `json:"remapped"`
}

func (s *Supervisor) Policy() policy.Revision {
	s.mu.Lock()
	defer s.mu.Unlock()
	current := s.book.Current()
	current.Config = current.Config.Clone()
	return current
}

func (s *Supervisor) Preview(patch policy.Patch) (PolicyResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	config, changes, err := s.book.Preview(patch)
	if err != nil {
		return PolicyResult{}, err
	}
	current := s.book.Current()
	current.Config = config
	current.Reason = patch.Reason
	var moved int
	for _, j := range s.jobs {
		if j.view.Status == Queued && config.Routes[j.view.Channel] != j.view.Lane {
			moved++
		}
	}
	return PolicyResult{Revision: current, Changes: changes, Remapped: moved}, nil
}

func (s *Supervisor) Apply(patch policy.Patch) (PolicyResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stop {
		return PolicyResult{}, problem("stopping", "service is stopping")
	}
	at := s.clock.Read()
	s.processDueLocked(at.Tick)
	revision, changes, err := s.book.Apply(patch, at)
	if err != nil {
		return PolicyResult{}, err
	}
	return s.afterPolicyLocked(revision, changes), nil
}

func (s *Supervisor) Rollback(expected, target uint64, reason string) (PolicyResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stop {
		return PolicyResult{}, problem("stopping", "service is stopping")
	}
	at := s.clock.Read()
	s.processDueLocked(at.Tick)
	revision, changes, err := s.book.Rollback(expected, target, reason, at)
	if err != nil {
		return PolicyResult{}, err
	}
	return s.afterPolicyLocked(revision, changes), nil
}

func (s *Supervisor) afterPolicyLocked(revision policy.Revision, changes []policy.Change) PolicyResult {
	var remapped int
	if len(changes) != 0 {
		s.events.Append(observe.Event{
			Type: "policy_applied", Time: revision.Changed,
			Revision: revision.Generation, Detail: revision.Reason,
		})
		// Reconcile before remapping: reservations that no longer match the
		// new routing stop promising slots, while slots already handed to
		// running jobs stay with those jobs.
		s.reconcileReservationsLocked(revision.Config.Routes)
		remapped = s.reassignLocked()
		s.trimHistoryLocked()
		s.signal()
	}
	revision.Config = revision.Config.Clone()
	return PolicyResult{Revision: revision, Changes: changes, Remapped: remapped}
}

func (s *Supervisor) History(after uint64, limit int) ([]policy.Revision, bool, error) {
	if limit < 0 || limit > 64 {
		return nil, false, problem("invalid", "policy history limit must be between 0 and 64")
	}
	if limit == 0 {
		limit = 16
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	revisions, lost := s.book.After(after, limit)
	return revisions, lost, nil
}

func (s *Supervisor) Wall(millis int64, reason string) (timing.Reading, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stop {
		return timing.Reading{}, problem("stopping", "service is stopping")
	}
	old := s.clock.Read()
	read, err := s.clock.SetOffset(millis, reason)
	if err != nil {
		return timing.Reading{}, err
	}
	if old.Epoch != read.Epoch {
		s.events.Append(observe.Event{
			Type: "wall_adjusted", Time: read, Revision: s.book.Current().Generation, Detail: reason,
		})
	}
	s.signal()
	return read, nil
}

func (s *Supervisor) List(owner string, filter ListFilter) (JobPage, error) {
	if err := filter.validate(); err != nil {
		return JobPage{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.processDueLocked(s.clock.Now())
	ids := make([]uint64, 0, len(s.jobs))
	for id, j := range s.jobs {
		if id <= filter.After || owner != "" && j.owner != owner {
			continue
		}
		if filter.Status != "" && j.view.Status != filter.Status {
			continue
		}
		if filter.Channel != "" && j.view.Channel != filter.Channel {
			continue
		}
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	limit := filter.Limit
	if limit == 0 {
		limit = 32
	}
	page := JobPage{Jobs: make([]View, 0, min(limit, len(ids))), Cursor: filter.After, More: len(ids) > limit}
	for _, id := range ids[:min(len(ids), limit)] {
		page.Jobs = append(page.Jobs, s.jobs[id].snapshot())
		page.Cursor = id
	}
	return page, nil
}

func (s *Supervisor) Overview() Overview {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.clock.Read()
	s.processDueLocked(now.Tick)
	revision := s.book.Current()
	result := Overview{
		Now: now, Generation: revision.Generation, Active: s.active, Running: s.running,
		Backoff: s.pendingRetry, Retained: s.history.Len(), Workers: revision.Config.Workers,
		Stopping: s.stop, Agenda: s.agenda.Counts(), Lanes: make(map[policy.Lane]LaneView),
		Counters: s.counters, EffectsWritten: s.effects, TraceFailures: s.executor.Faults(),
	}
	result.Counters.Terminal = make(map[Status]uint64)
	for status, count := range s.counters.Terminal {
		result.Counters.Terminal[status] = count
	}
	for lane, limits := range revision.Config.Lanes {
		queue := s.queues[lane]
		state := LaneView{
			Queued: queue.Len(), Running: s.byLane[lane], Paused: limits.Paused,
			Workers: limits.Workers, QueueLimit: limits.QueueLimit,
			ReservedSlots: s.reservedRemainingLocked(lane), ReservedHeld: s.reservedHeldLocked(lane),
		}
		if first := queue.Front(); first != nil {
			state.OldestQueued = first.Value.(*job).queuedAt
		}
		result.Lanes[lane] = state
	}
	return result
}

func (s *Supervisor) Histograms() observe.Histograms {
	return s.latencies.Snapshot()
}
