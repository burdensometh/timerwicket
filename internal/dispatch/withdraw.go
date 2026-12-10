package dispatch

import (
	"timerwicket/internal/timing"
)

// WithdrawAttempt revokes the commit permit of one in-flight, not yet
// committed attempt and swaps in the job's single permitted retry, keeping
// the original request and its frozen deadline. The client keeps waiting on
// the same job. The withdrawn worker keeps its lane and worker slots until
// it physically exits, and its permit stays revoked even if it recovers, so
// it can never write an effect. An attempt past the commit decision is never
// replaced, and a duplicate or late withdrawal leaves the job's current
// attempt untouched. When the retry eligibility or the remaining deadline
// budget is already exhausted, the job ends truthfully instead.
func (s *Supervisor) WithdrawAttempt(id uint64, number uint32) (View, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stop {
		return View{}, false, problem("stopping", "service is stopping")
	}
	now := s.clock.Now()
	s.processDueLocked(now)
	j := s.jobs[id]
	if j == nil {
		return View{}, false, problem("unknown_job", "job %d is not available", id)
	}
	attempt := j.activeAttempt()
	if j.view.Status != Running || attempt == nil || attempt.Number != number {
		// Duplicate or late withdrawal: nothing in flight under that number,
		// and the current attempt must not be touched.
		return j.snapshot(), false, nil
	}
	if attempt.Effect != "" {
		// An execution past the commit decision is never replaced.
		return j.snapshot(), false, nil
	}
	attempt.Withdrawn = true
	j.cancelAttempt(number)
	s.counters.Withdrawn++
	s.eventLocked(j, "attempt_withdrawn", "", "withdrawn by operator")
	if reason := s.replacementLocked(j, now); reason != "" {
		s.finalizeLocked(j, Failed, now, reason)
	}
	s.signal()
	return j.snapshot(), true, nil
}

// replacementLocked schedules the job's one permitted retry after a
// withdrawal, governed by the original backoff, minimum launch budget, and
// frozen deadline. It returns the truthful terminal reason when the retry
// eligibility or the remaining budget is already exhausted.
func (s *Supervisor) replacementLocked(j *job, now timing.Tick) string {
	switch {
	case !j.view.RetryEnabled:
		return "attempt withdrawn and the job did not opt in to retry"
	case len(j.view.Attempts) != 1:
		return "attempt withdrawn and the single retry was already spent"
	}
	if s.scheduleRetryLocked(j, now) {
		return ""
	}
	return "attempt withdrawn and the remaining deadline cannot fit a replacement"
}
