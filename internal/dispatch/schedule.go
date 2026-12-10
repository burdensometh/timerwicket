package dispatch

import (
	"context"
	"errors"
	"sort"
	"time"

	"timerwicket/internal/observe"
	"timerwicket/internal/policy"
	"timerwicket/internal/timing"
	"timerwicket/internal/work"
)

func (s *Supervisor) eventLocked(j *job, label string, previous policy.Lane, detail string) {
	s.events.Append(observe.Event{
		Type: label, Time: s.clock.Read(), Job: j.view.ID,
		Owner: j.owner, Channel: string(j.view.Channel), Lane: string(j.view.Lane),
		Attempt: uint32(len(j.view.Attempts)), PreviousLane: string(previous),
		Revision: s.book.Current().Generation, Deadline: j.view.Deadline, Detail: detail,
	})
}

func (s *Supervisor) enqueueLocked(j *job, now timing.Tick) {
	s.queueOrder++
	j.queueOrder = s.queueOrder
	j.queuedAt = now
	j.view.Status = Queued
	j.entry = s.queues[j.view.Lane].PushBack(j)
}

func (s *Supervisor) dequeueLocked(j *job) {
	if j.entry != nil {
		s.queues[j.view.Lane].Remove(j.entry)
		j.entry = nil
	}
}

func (s *Supervisor) reassignLocked() int {
	routes := s.book.Current().Config.Routes
	queued := make([]*job, 0, s.active)
	for _, j := range s.jobs {
		if j.view.Status == Queued {
			queued = append(queued, j)
		}
	}
	sort.Slice(queued, func(i, j int) bool { return queued[i].queueOrder < queued[j].queueOrder })
	for _, j := range queued {
		s.dequeueLocked(j)
	}
	var moved int
	for _, j := range queued {
		previous := j.view.Lane
		j.view.Lane = routes[j.view.Channel]
		j.entry = s.queues[j.view.Lane].PushBack(j)
		if previous != j.view.Lane {
			moved++
			s.eventLocked(j, "remapped", previous, "")
		}
	}
	s.counters.Remapped += uint64(moved)
	return moved
}

func (s *Supervisor) tickLocked(now timing.Tick) {
	s.processDueLocked(now)
	for {
		config := s.book.Current().Config
		if s.running >= config.Workers {
			return
		}
		j := s.nextLocked(config)
		if j == nil {
			return
		}
		now = s.clock.Now()
		if !s.launchableLocked(j, now) {
			continue
		}
		s.launchLocked(j, now)
	}
}

func (s *Supervisor) processDueLocked(now timing.Tick) {
	for {
		alarm, found := s.agenda.PopDue(now)
		if !found {
			return
		}
		j := s.jobs[alarm.Ticket.Job]
		if j == nil {
			continue
		}
		switch alarm.Ticket.Kind {
		case timing.Deadline:
			s.expireLocked(j, now)
		case timing.Retry:
			s.retryReadyLocked(j, now)
		case timing.Forget:
			s.forgetLocked(j)
		}
	}
}

func (s *Supervisor) expireLocked(j *job, now timing.Tick) {
	if j.view.Status.Terminal() {
		return
	}
	attempt := j.activeAttempt()
	if attempt != nil && attempt.Effect != "" {
		return
	}
	cause := "deadline while queued"
	switch j.view.Status {
	case Running:
		cause = "deadline during execution"
	case Backoff:
		cause = "deadline during retry backoff"
	}
	s.finalizeLocked(j, Expired, now, cause)
}

func (s *Supervisor) retryReadyLocked(j *job, now timing.Tick) {
	if j.view.Status != Backoff {
		return
	}
	j.view.RetryAt = 0
	if j.view.Deadline.Remaining(now) < j.retry.MinimumRun() {
		s.finalizeLocked(j, Failed, now, "insufficient execution budget when retry became ready")
		return
	}
	s.pendingRetry--
	previous := j.view.Lane
	j.view.Lane = s.book.Current().Config.Routes[j.view.Channel]
	s.enqueueLocked(j, now)
	s.eventLocked(j, "retry_ready", previous, "")
}

func (s *Supervisor) nextLocked(cfg policy.Config) *job {
	for _, lane := range cfg.Order {
		limit := cfg.Lanes[lane]
		queue := s.queues[lane]
		if limit.Paused || queue.Len() == 0 || s.byLane[lane] >= limit.Workers {
			continue
		}
		// The reservation footprint (unconserved promises plus physically
		// occupied reserved slots) is drawn from the lane's own workers, so it
		// can never raise the in-flight total. Non-target work may only fill
		// the unreserved remainder; target work gets the promised portion.
		total := s.reservedTotalLocked(lane)
		occupied := s.reservedOccupancyLocked(lane)
		unreserved := limit.Workers - total
		nonReserved := s.byLane[lane] - occupied
		front := queue.Front().Value.(*job)
		if s.reservationForLocked(front.view.Channel, lane) != nil {
			return front
		}
		if nonReserved < unreserved {
			return front
		}
		// The free slots are promised to target channels: skip non-target jobs
		// and return the earliest queued request that holds a reservation.
		for element := queue.Front(); element != nil; element = element.Next() {
			candidate := element.Value.(*job)
			if s.reservationForLocked(candidate.view.Channel, lane) != nil {
				return candidate
			}
		}
	}
	return nil
}

func (s *Supervisor) launchableLocked(j *job, now timing.Tick) bool {
	if now >= j.view.Deadline {
		s.expireLocked(j, now)
		return false
	}
	if len(j.view.Attempts) > 0 && j.view.Deadline.Remaining(now) < j.retry.MinimumRun() {
		s.finalizeLocked(j, Failed, now, "insufficient execution budget at retry launch")
		return false
	}
	return true
}

func (s *Supervisor) launchLocked(j *job, now timing.Tick) {
	s.dequeueLocked(j)
	j.view.Status = Running
	ctx, cancel := context.WithCancel(context.Background())
	j.cancel = cancel
	attempt := Attempt{
		Number: uint32(len(j.view.Attempts) + 1), Lane: j.view.Lane,
		Generation: s.book.Current().Generation, Started: now,
	}
	j.view.Attempts = append(j.view.Attempts, attempt)
	identity := work.Identity{
		Job: j.view.ID, Attempt: attempt.Number, Lane: string(attempt.Lane),
		Channel: string(j.view.Channel), Generation: attempt.Generation,
	}
	s.running++
	s.byLane[attempt.Lane]++
	s.consumeReservationLocked(j, attempt.Lane)
	s.counters.Launched++
	if attempt.Number == 2 {
		s.counters.RetryStarted++
	}
	s.latencies.Queue(identity.Lane, time.Duration(now-j.queuedAt))
	s.eventLocked(j, "launched", "", "")
	s.workers.Add(1)
	go func(spec work.Spec) {
		defer s.workers.Done()
		result := s.executor.Run(ctx, identity, spec, s.commitEffect)
		s.complete(identity, result)
	}(j.request.Work)
}

func (s *Supervisor) commitEffect(identity work.Identity, name string, apply func() error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	j := s.jobs[identity.Job]
	if j == nil || j.view.Status != Running {
		return work.ErrPermit
	}
	attempt := j.activeAttempt()
	if attempt == nil || attempt.Number != identity.Attempt || attempt.Effect != "" || s.stop {
		return work.ErrPermit
	}
	now := s.clock.Now()
	if now >= j.view.Deadline {
		s.expireLocked(j, now)
		return work.ErrPermit
	}
	if s.effects == 8192 {
		return errors.New("run effect quota exhausted")
	}
	if err := apply(); err != nil {
		return err
	}
	attempt.Effect = name
	attempt.EffectTick = now
	s.effects++
	s.counters.Committed++
	s.eventLocked(j, "effect_committed", "", name)
	return nil
}

func (s *Supervisor) complete(identity work.Identity, result work.Result) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j := s.jobs[identity.Job]
	if j == nil {
		return
	}
	attempt := j.activeAttempt()
	if attempt == nil || attempt.Number != identity.Attempt {
		return
	}
	now := s.clock.Now()
	attempt.Result = &result
	attempt.Released = now
	j.cancel()
	j.cancel = nil
	s.running--
	s.byLane[attempt.Lane]--
	s.releaseReservationLocked(j)
	s.counters.Released++
	s.latencies.Execution(identity.Lane, time.Duration(now-attempt.Started))
	s.eventLocked(j, "released", "", string(result.Code))
	switch {
	case j.view.Status.Terminal():
		if now >= j.view.RetainUntil {
			s.forgetLocked(j)
		}
	case attempt.Effect != "":
		s.finalizeLocked(j, Succeeded, attempt.EffectTick, "")
	case result.Tick >= j.view.Deadline:
		s.expireLocked(j, now)
	case result.Code == work.Done:
		s.finalizeLocked(j, Succeeded, result.Tick, "")
	case result.Code == work.Temporary && s.scheduleRetryLocked(j, now):
		// The new alarm retains the original deadline.
	default:
		s.finalizeLocked(j, Failed, now, string(result.Code))
	}
	s.trimHistoryLocked()
	s.signal()
}

func (s *Supervisor) scheduleRetryLocked(j *job, now timing.Tick) bool {
	if s.stop || !j.view.RetryEnabled || len(j.view.Attempts) != 1 {
		return false
	}
	retryAt := now.Add(j.retry.Backoff())
	if j.view.Deadline.Remaining(retryAt) < j.retry.MinimumRun() {
		return false
	}
	j.view.Status = Backoff
	j.view.RetryAt = retryAt
	s.pendingRetry++
	s.counters.RetryScheduled++
	s.agenda.Set(s.ticket(j, timing.Retry), retryAt)
	s.eventLocked(j, "retry_scheduled", "", "")
	return true
}

func (s *Supervisor) finalizeLocked(j *job, status Status, when timing.Tick, reason string) {
	if j.view.Status.Terminal() {
		return
	}
	s.dequeueLocked(j)
	if j.view.Status == Backoff {
		s.pendingRetry--
	}
	if j.cancel != nil {
		j.cancel()
	}
	s.agenda.Remove(s.ticket(j, timing.Deadline))
	s.agenda.Remove(s.ticket(j, timing.Retry))
	j.view.Status = status
	j.view.FinishedAt = when
	j.view.RetryAt = 0
	j.view.Reason = reason
	j.view.RetainUntil = s.clock.Now().Add(j.retention)
	j.history = s.history.PushBack(j)
	s.agenda.Set(s.ticket(j, timing.Forget), j.view.RetainUntil)
	s.active--
	s.perOwner[j.owner]--
	if s.perOwner[j.owner] == 0 {
		delete(s.perOwner, j.owner)
	}
	s.counters.Terminal[status]++
	s.latencies.Terminal(string(status), time.Duration(when-j.view.Acceptance.Tick))
	s.eventLocked(j, "terminal", "", string(status))
	j.notify()
	s.trimHistoryLocked()
}

func (s *Supervisor) trimHistoryLocked() {
	limit := s.book.Current().Config.Admission.HistoryLimit
	for cursor := s.history.Front(); s.history.Len() > limit && cursor != nil; {
		j := cursor.Value.(*job)
		cursor = cursor.Next()
		s.forgetLocked(j)
	}
}

func (s *Supervisor) forgetLocked(j *job) {
	if !j.view.Status.Terminal() || j.cancel != nil {
		return
	}
	if j.history != nil {
		s.history.Remove(j.history)
		j.history = nil
	}
	s.agenda.Remove(s.ticket(j, timing.Forget))
	delete(s.jobs, j.view.ID)
	if j.view.Token != "" {
		delete(s.byToken, ownerToken{owner: j.owner, token: j.view.Token})
	}
}
