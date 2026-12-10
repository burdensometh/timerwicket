package dispatch

import (
	"container/list"
	"context"
	"errors"
	"sync"
	"time"

	"timerwicket/internal/observe"
	"timerwicket/internal/policy"
	"timerwicket/internal/timing"
	"timerwicket/internal/work"
)

type Supervisor struct {
	mu        sync.Mutex
	clock     *timing.Clock
	book      *policy.Book
	agenda    *timing.Agenda
	events    *observe.Ring
	latencies *observe.Latencies
	executor  *work.Executor
	wake      chan struct{}
	stopped   chan struct{}
	stopOnce  sync.Once
	closeErr  error
	workers   sync.WaitGroup

	jobs         map[uint64]*job
	byToken      map[ownerToken]*job
	perOwner     map[string]int
	queues       map[policy.Lane]*list.List
	byLane       map[policy.Lane]int
	history      *list.List
	active       int
	pendingRetry int
	running      int
	receipts     int
	effects      int
	sequence     uint64
	queueOrder   uint64
	stop         bool
	counters     Counters
}

func New(clock *timing.Clock, config policy.Config, workdir string, events *observe.Ring) (*Supervisor, error) {
	book, err := policy.NewBook(config, clock.Read(), 64)
	if err != nil {
		return nil, err
	}
	s := &Supervisor{
		clock: clock, book: book, agenda: timing.NewAgenda(), events: events,
		latencies: observe.NewLatencies(), wake: make(chan struct{}, 1), stopped: make(chan struct{}),
		jobs: make(map[uint64]*job), byToken: make(map[ownerToken]*job),
		perOwner: make(map[string]int), queues: make(map[policy.Lane]*list.List),
		byLane: make(map[policy.Lane]int), history: list.New(),
		counters: Counters{Terminal: make(map[Status]uint64)},
	}
	for _, lane := range policy.Lanes() {
		s.queues[lane] = list.New()
	}
	executor, err := work.NewExecutor(clock, workdir, s.workerEvent)
	if err != nil {
		return nil, err
	}
	s.executor = executor
	go s.run()
	return s, nil
}

func (s *Supervisor) workerEvent(trace work.Trace) {
	s.events.Append(observe.Event{
		Type: "work_" + string(trace.Phase), Time: trace.Moment, Job: trace.Job,
		Attempt: trace.Attempt, Channel: trace.Channel, Lane: trace.Lane,
		Revision: trace.Generation, Detail: string(trace.Code),
	})
}

func (s *Supervisor) signal() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *Supervisor) run() {
	defer close(s.stopped)
	var w timing.Wake
	defer w.Close()
	for {
		s.mu.Lock()
		if s.stop {
			s.mu.Unlock()
			return
		}
		s.tickLocked(s.clock.Now())
		next, found := s.agenda.Next()
		w.Arm(next.Remaining(s.clock.Now()), found)
		s.mu.Unlock()
		select {
		case <-s.wake:
		case <-w.C():
		}
	}
}

func (s *Supervisor) Close() error {
	s.stopOnce.Do(func() {
		s.mu.Lock()
		s.stop = true
		now := s.clock.Now()
		for _, j := range s.jobs {
			if j.view.Status.Terminal() {
				continue
			}
			attempt := j.activeAttempt()
			if attempt != nil && attempt.Effect != "" {
				j.cancel()
				continue
			}
			s.finalizeLocked(j, Canceled, now, "service shutdown")
		}
		s.mu.Unlock()
		s.signal()
		<-s.stopped
		s.workers.Wait()
		s.closeErr = s.executor.Close()
	})
	return s.closeErr
}

func (s *Supervisor) ticket(j *job, kind timing.TimerKind) timing.Ticket {
	return timing.Ticket{Job: j.view.ID, Kind: kind}
}

func (s *Supervisor) Submit(owner string, input Request) (View, bool, error) {
	if !ValidOwner(owner) {
		return View{}, false, problem("invalid", "invalid client identity")
	}
	if err := input.check(); err != nil {
		return View{}, false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stop {
		return View{}, false, problem("stopping", "service is stopping")
	}
	accepted := s.clock.Read()
	s.processDueLocked(accepted.Tick)
	token := ownerToken{owner: owner, token: input.Token}
	if input.Token != "" {
		if original := s.byToken[token]; original != nil {
			if original.request != input {
				s.counters.Rejected++
				return View{}, false, problem("conflict", "token already used for different work")
			}
			s.counters.Duplicates++
			return original.snapshot(), true, nil
		}
	}
	revision := s.book.Current()
	cfg := revision.Config
	lifetime, err := cfg.Admission.Lifetime(input.DeadlineMS)
	if err != nil {
		s.counters.Rejected++
		return View{}, false, err
	}
	var receipt time.Duration
	if input.ReceiptMS != 0 {
		receipt, err = policy.ReceiptLifetime(input.ReceiptMS)
		if err != nil {
			s.counters.Rejected++
			return View{}, false, problem("invalid", "%s", err.Error())
		}
		// The reservation quota is checked before admission so that an
		// over-quota resend can never enqueue or start new work.
		if s.receipts >= cfg.Admission.ReceiptLimit {
			s.counters.Rejected++
			return View{}, false, problem("receipt_limit", "receipt reservation limit reached")
		}
	}
	lane := cfg.Routes[input.Channel]
	if s.active >= cfg.Admission.ActiveLimit || s.perOwner[owner] >= cfg.Admission.ActivePerOwner ||
		s.queues[lane].Len() >= cfg.Lanes[lane].QueueLimit {
		s.counters.Rejected++
		return View{}, false, problem("busy", "admission limit reached for this request")
	}
	if input.Retry && !cfg.Retry.Enabled {
		s.counters.Rejected++
		return View{}, false, problem("retry_disabled", "retry requests are disabled by current policy")
	}
	s.sequence++
	j := &job{
		owner: owner, request: input, retry: cfg.Retry,
		retention: time.Duration(cfg.Admission.RetainMS) * time.Millisecond,
		receipt:   receipt, reserved: input.ReceiptMS != 0, wake: make(chan struct{}),
		view: View{
			ID: s.sequence, Token: input.Token, Operation: input.Work.Operation, Channel: input.Channel,
			Lane: lane, Acceptance: accepted, Deadline: accepted.Tick.Add(lifetime),
			OriginalPolicy: revision.Generation, RetryEnabled: input.Retry, Attempts: make([]Attempt, 0, 2),
		},
	}
	s.jobs[j.view.ID] = j
	if input.Token != "" {
		s.byToken[token] = j
	}
	s.active++
	s.perOwner[owner]++
	s.counters.Accepted++
	if j.reserved {
		s.receipts++
		s.counters.Receipts++
	}
	s.enqueueLocked(j, accepted.Tick)
	s.agenda.Set(s.ticket(j, timing.Deadline), j.view.Deadline)
	s.eventLocked(j, "accepted", "", "")
	s.signal()
	return j.snapshot(), false, nil
}

func (s *Supervisor) Status(owner string, id uint64) (View, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.processDueLocked(s.clock.Now())
	j, err := s.findLocked(owner, id)
	if err != nil {
		return View{}, err
	}
	return j.snapshot(), nil
}

func (s *Supervisor) findLocked(owner string, id uint64) (*job, error) {
	j := s.jobs[id]
	if j == nil || owner != "" && j.owner != owner {
		return nil, problem("unknown_job", "job %d is not available", id)
	}
	return j, nil
}

func (s *Supervisor) Cancel(owner string, id uint64) (View, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.clock.Now()
	s.processDueLocked(now)
	j, err := s.findLocked(owner, id)
	if err != nil {
		return View{}, false, err
	}
	if j.view.Status.Terminal() {
		if j.reserved {
			// An explicit cancel of an already finished job releases the
			// reservation early; the job still follows ordinary retention.
			s.releaseReceiptLocked(j)
			s.trimHistoryLocked()
			s.signal()
		}
		return j.snapshot(), false, nil
	}
	attempt := j.activeAttempt()
	if attempt != nil && attempt.Effect != "" {
		return j.snapshot(), false, nil
	}
	s.finalizeLocked(j, Canceled, now, "canceled by client")
	s.signal()
	return j.snapshot(), true, nil
}

func (s *Supervisor) Wait(ctx context.Context, owner string, id uint64) (View, error) {
	s.mu.Lock()
	s.processDueLocked(s.clock.Now())
	j, err := s.findLocked(owner, id)
	if err != nil {
		s.mu.Unlock()
		return View{}, err
	}
	for !j.view.Status.Terminal() {
		wake := j.wake
		s.mu.Unlock()
		select {
		case <-ctx.Done():
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return View{}, problem("wait_elapsed", "job is still pending")
			}
			return View{}, ctx.Err()
		case <-wake:
		}
		s.mu.Lock()
	}
	result := j.snapshot()
	s.mu.Unlock()
	return result, nil
}
