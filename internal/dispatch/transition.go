package dispatch

import (
	"fmt"

	"timerwicket/internal/observe"
	"timerwicket/internal/policy"
	"timerwicket/internal/timing"
	"timerwicket/internal/work"
)

type WallPatch struct {
	ExpectedEpoch uint64 `json:"expected_epoch"`
	OffsetMS      int64  `json:"offset_ms"`
	Reason        string `json:"reason"`
}

type Transition struct {
	Policy policy.Patch `json:"policy"`
	Wall   WallPatch    `json:"wall"`
}

type TransitionResult struct {
	Policy PolicyResult   `json:"policy"`
	Clock  timing.Reading `json:"clock"`
	Before timing.Reading `json:"before"`
}

func (s *Supervisor) Transition(input Transition) (TransitionResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stop {
		return TransitionResult{}, problem("stopping", "service is stopping")
	}
	before := s.clock.Read()
	if input.Wall.ExpectedEpoch != before.Epoch {
		return TransitionResult{}, problem("conflict", "current clock epoch is %d", before.Epoch)
	}
	if err := timing.CheckOffset(input.Wall.OffsetMS, input.Wall.Reason); err != nil {
		return TransitionResult{}, err
	}
	if _, _, err := s.book.Preview(input.Policy); err != nil {
		return TransitionResult{}, err
	}
	// Evaluate before changing projections or routing. Due tickets retain their
	// pre-transition sources of authority.
	s.processDueLocked(before.Tick)
	now, err := s.clock.SetOffset(input.Wall.OffsetMS, input.Wall.Reason)
	if err != nil {
		return TransitionResult{}, err
	}
	if now.Epoch != before.Epoch {
		s.events.Append(observe.Event{
			Type: "wall_adjusted", Time: now, Revision: s.book.Current().Generation,
			Detail: input.Wall.Reason,
		})
	}
	revision, changes, err := s.book.Apply(input.Policy, now)
	if err != nil {
		return TransitionResult{}, fmt.Errorf("validated transition became invalid: %w", err)
	}
	s.signal()
	return TransitionResult{Policy: s.afterPolicyLocked(revision, changes), Before: before, Clock: now}, nil
}

func (s *Supervisor) ArmGate(name string, holdMS int64) (work.GateView, error) {
	return s.executor.Gates().Arm(name, holdMS)
}

func (s *Supervisor) ReleaseGate(name string) (work.GateView, error) {
	return s.executor.Gates().Release(name)
}

func (s *Supervisor) ForgetGate(name string) (work.GateView, error) {
	return s.executor.Gates().Forget(name)
}

func (s *Supervisor) GateViews() []work.GateView {
	return s.executor.Gates().List()
}
