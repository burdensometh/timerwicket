package dispatch

import (
	"fmt"
	"sort"
	"time"

	"timerwicket/internal/observe"
	"timerwicket/internal/policy"
	"timerwicket/internal/timing"
)

// TrialStatus is the lifecycle state of a scheduled policy trial.
type TrialStatus string

const (
	TrialActive    TrialStatus = "active"
	TrialExpired   TrialStatus = "expired"
	TrialStopped   TrialStatus = "stopped"
	TrialConfirmed TrialStatus = "confirmed"

	trialHistoryLimit = 32
	maxTrialMS        = 3_600_000
)

// TrialRequest starts a temporary policy change that is fenced and reverted
// automatically once the monotonic trial duration elapses.
type TrialRequest struct {
	policy.Patch
	DurationMS int64 `json:"duration_ms"`
}

// FieldReversion reports how one originally changed field was handled when
// the trial ended.
type FieldReversion struct {
	Field    string `json:"field"`
	Reverted bool   `json:"reverted"`
	Detail   string `json:"detail"`
}

// TrialView is the externally visible state of one trial.
type TrialView struct {
	ID              uint64           `json:"id"`
	Status          TrialStatus      `json:"status"`
	Reason          string           `json:"reason"`
	Started         timing.Reading   `json:"started"`
	DurationNS      int64            `json:"duration_ns"`
	ExpiryTick      timing.Tick      `json:"expiry_tick_ns"`
	EndedTick       timing.Tick      `json:"ended_tick_ns,omitempty"`
	BaseGeneration  uint64           `json:"base_generation"`
	TrialGeneration uint64           `json:"trial_generation"`
	EndGeneration   uint64           `json:"end_generation,omitempty"`
	ChangedFields   []string         `json:"changed_fields"`
	Reversions      []FieldReversion `json:"reversions,omitempty"`
	EndReason       string           `json:"end_reason,omitempty"`
	Expired         bool             `json:"expired"`
}

// TrialResult is returned by start, confirm, stop, and the expiry alarm.
type TrialResult struct {
	Trial  TrialView    `json:"trial"`
	Policy PolicyResult `json:"policy"`
}

type trial struct {
	id              uint64
	status          TrialStatus
	reason          string
	started         timing.Reading
	duration        time.Duration
	expiry          timing.Tick
	ended           timing.Tick
	baseGeneration  uint64
	trialGeneration uint64
	endGeneration   uint64
	fields          []string
	owned           map[string]uint64
	before          policy.Config
	reversions      []FieldReversion
	endReason       string
}

func (t *trial) view() TrialView {
	return TrialView{
		ID: t.id, Status: t.status, Reason: t.reason, Started: t.started,
		DurationNS: t.duration.Nanoseconds(), ExpiryTick: t.expiry, EndedTick: t.ended,
		BaseGeneration: t.baseGeneration, TrialGeneration: t.trialGeneration,
		EndGeneration: t.endGeneration, ChangedFields: append([]string(nil), t.fields...),
		Reversions: append([]FieldReversion(nil), t.reversions...),
		EndReason:  t.endReason, Expired: t.status != TrialActive,
	}
}

func configFields() []string {
	fields := []string{"workers", "retry", "admission", "order"}
	for _, lane := range policy.Lanes() {
		fields = append(fields, "lanes."+string(lane))
	}
	for _, channel := range policy.Channels() {
		fields = append(fields, "routes."+string(channel))
	}
	return fields
}

func (s *Supervisor) initFieldGenerationsLocked() {
	if s.fieldGeneration != nil {
		return
	}
	s.fieldGeneration = make(map[string]uint64, 16)
	for _, field := range configFields() {
		s.fieldGeneration[field] = 1
	}
}

// notePolicyChangeLocked records which fields a revision actually changed.
// Fields absent from the change list keep their previous owner generation,
// including no-op applies and rollbacks that leave a value untouched.
func (s *Supervisor) notePolicyChangeLocked(changes []policy.Change, generation uint64) {
	s.initFieldGenerationsLocked()
	for _, change := range changes {
		s.fieldGeneration[change.Field] = generation
	}
}

func (s *Supervisor) trialTicket(id uint64) timing.Ticket {
	return timing.Ticket{Job: id, Kind: timing.TrialExpiry}
}

// StartTrial applies the patch immediately and schedules a fenced automatic
// reversion on the monotonic process clock.
func (s *Supervisor) StartTrial(request TrialRequest) (TrialResult, error) {
	if request.DurationMS < 1 || request.DurationMS > maxTrialMS {
		return TrialResult{}, problem("invalid", "trial duration must be between 1 and %d ms", maxTrialMS)
	}
	if !policy.ValidReason(request.Reason) {
		return TrialResult{}, problem("invalid", "trial reason must have 1–120 bytes")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stop {
		return TrialResult{}, problem("stopping", "service is stopping")
	}
	s.initFieldGenerationsLocked()
	if s.activeTrial != nil {
		return TrialResult{}, problem("conflict",
			"trial %d is still active; confirm or stop it first", s.activeTrial.id)
	}
	at := s.clock.Read()
	s.processDueLocked(at.Tick)
	base := s.book.Current()
	revision, changes, err := s.book.Apply(request.Patch, at)
	if err != nil {
		return TrialResult{}, err
	}
	if len(changes) == 0 {
		return TrialResult{}, problem("invalid", "a trial must change at least one policy field")
	}
	policyResult := s.afterPolicyLocked(revision, changes)

	s.trialSequence++
	t := &trial{
		id: s.trialSequence, status: TrialActive, reason: revision.Reason,
		started: at, duration: time.Duration(request.DurationMS) * time.Millisecond,
		expiry:         at.Tick.Add(time.Duration(request.DurationMS) * time.Millisecond),
		baseGeneration: base.Generation, trialGeneration: revision.Generation,
		fields: make([]string, 0, len(changes)), owned: make(map[string]uint64, len(changes)),
		before: base.Config.Clone(),
	}
	for _, change := range changes {
		t.fields = append(t.fields, change.Field)
		t.owned[change.Field] = revision.Generation
	}
	sort.Strings(t.fields)
	s.trials[t.id] = t
	s.trialOrder = append(s.trialOrder, t.id)
	s.activeTrial = t
	s.agenda.Set(s.trialTicket(t.id), t.expiry)
	s.events.Append(observe.Event{
		Type: "trial_started", Time: at, Revision: revision.Generation,
		Detail: t.reason,
	})
	s.signal()
	return TrialResult{Trial: t.view(), Policy: policyResult}, nil
}

// ConfirmTrial keeps the trial settings and cancels the scheduled reversion.
func (s *Supervisor) ConfirmTrial(id uint64, reason string) (TrialResult, error) {
	if reason == "" {
		reason = "operator confirmation"
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	t, err := s.requireActiveTrialLocked(id)
	if err != nil {
		return TrialResult{}, err
	}
	now := s.clock.Now()
	s.agenda.Remove(s.trialTicket(t.id))
	t.status = TrialConfirmed
	t.ended = now
	t.endGeneration = s.book.Current().Generation
	t.endReason = reason
	t.reversions = make([]FieldReversion, 0, len(t.fields))
	for _, field := range t.fields {
		t.reversions = append(t.reversions, FieldReversion{
			Field: field, Reverted: false, Detail: "retained by operator confirmation",
		})
	}
	s.activeTrial = nil
	s.events.Append(observe.Event{
		Type: "trial_confirmed", Time: s.clock.Read(),
		Revision: t.endGeneration, Detail: reason,
	})
	s.signal()
	return TrialResult{Trial: t.view(), Policy: s.policySnapshotLocked()}, nil
}

// StopTrial ends the trial early and reverts exactly the fields the trial
// still owns, preserving every later operator decision.
func (s *Supervisor) StopTrial(id uint64, reason string) (TrialResult, error) {
	if reason == "" {
		reason = "operator stopped the trial"
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	t, err := s.requireActiveTrialLocked(id)
	if err != nil {
		return TrialResult{}, err
	}
	// Flush any due alarms first so an expiry that arrived just before this
	// call wins consistently instead of being preempted by the stop.
	s.processDueLocked(s.clock.Now())
	if t.status != TrialActive {
		return TrialResult{}, problem("conflict", "trial %d already ended as %s", id, t.status)
	}
	return s.finishTrialLocked(t, TrialStopped, reason)
}

func (s *Supervisor) requireActiveTrialLocked(id uint64) (*trial, error) {
	t := s.trials[id]
	if t == nil {
		return nil, problem("unknown_trial", "trial %d does not exist", id)
	}
	if t.status != TrialActive {
		return nil, problem("conflict", "trial %d already ended as %s", id, t.status)
	}
	return t, nil
}

// trialExpiryLocked handles a due TrialExpiry alarm. A stale alarm cannot
// affect a trial that an operator already confirmed, stopped, or replaced.
func (s *Supervisor) trialExpiryLocked(id uint64, now timing.Tick) {
	t := s.trials[id]
	if t == nil || t.status != TrialActive {
		return
	}
	if t.expiry > now {
		// Re-arm rather than drop an alarm delivered before its own deadline.
		s.agenda.Set(s.trialTicket(id), t.expiry)
		return
	}
	if _, err := s.finishTrialLocked(t, TrialExpired, "monotonic trial duration elapsed"); err != nil {
		s.events.Append(observe.Event{
			Type: "trial_revert_failed", Time: s.clock.Read(),
			Revision: s.book.Current().Generation, Detail: err.Error(),
		})
	}
}

func (s *Supervisor) finishTrialLocked(t *trial, status TrialStatus, reason string) (TrialResult, error) {
	nowTick := s.clock.Now()
	s.agenda.Remove(s.trialTicket(t.id))
	current := s.book.Current()

	patch := policy.Patch{Expected: current.Generation, Reason: clippedTrialReason(t, reason)}
	owned := 0
	for _, field := range t.fields {
		reversion := FieldReversion{Field: field}
		if s.fieldGeneration[field] == t.owned[field] {
			applyBaseline(&patch, field, t.before)
			reversion.Reverted = true
			reversion.Detail = "still owned by this trial"
			owned++
		} else {
			reversion.Reverted = false
			reversion.Detail = fmt.Sprintf("field changed at generation %d after the trial", s.fieldGeneration[field])
		}
		t.reversions = append(t.reversions, reversion)
	}

	var policyResult PolicyResult
	if owned == 0 {
		policyResult = s.policySnapshotLocked()
	} else {
		revision, changes, applyErr := s.book.Apply(patch, s.clock.Read())
		if applyErr != nil {
			// The stored baseline was a previously validated configuration; a
			// failure means internal state is corrupt, so report it explicitly.
			return TrialResult{}, fmt.Errorf("trial %d reversion failed: %w", t.id, applyErr)
		}
		s.notePolicyChangeLocked(changes, revision.Generation)
		policyResult = s.afterPolicyLocked(revision, changes)
	}

	t.status = status
	t.ended = nowTick
	t.endGeneration = s.book.Current().Generation
	t.endReason = reason
	if s.activeTrial == t {
		s.activeTrial = nil
	}
	s.trimTrialHistoryLocked()
	s.events.Append(observe.Event{
		Type: "trial_reverted", Time: s.clock.Read(),
		Revision: t.endGeneration, Detail: reason,
	})
	s.signal()
	return TrialResult{Trial: t.view(), Policy: policyResult}, nil
}

func clippedTrialReason(t *trial, reason string) string {
	prefix := fmt.Sprintf("revert trial %d: ", t.id)
	limit := 120 - len(prefix)
	if len(reason) > limit {
		reason = reason[:limit]
	}
	return prefix + reason
}

func applyBaseline(patch *policy.Patch, field string, baseline policy.Config) {
	switch field {
	case "workers":
		value := baseline.Workers
		patch.Workers = &value
	case "retry":
		retry := baseline.Retry
		patch.Retry = &retry
	case "admission":
		admission := baseline.Admission
		patch.Admission = &admission
	case "order":
		patch.Order = append([]policy.Lane(nil), baseline.Order...)
	default:
		if patch.Lanes == nil {
			patch.Lanes = make(map[policy.Lane]policy.LaneLimits)
		}
		if patch.Routes == nil {
			patch.Routes = make(map[policy.Channel]policy.Lane)
		}
		if lane, ok := cutPrefix(field, "lanes."); ok {
			patch.Lanes[policy.Lane(lane)] = baseline.Lanes[policy.Lane(lane)]
		} else if channel, ok := cutPrefix(field, "routes."); ok {
			patch.Routes[policy.Channel(channel)] = baseline.Routes[policy.Channel(channel)]
		}
	}
}

func cutPrefix(value, prefix string) (string, bool) {
	if len(value) >= len(prefix) && value[:len(prefix)] == prefix {
		return value[len(prefix):], true
	}
	return "", false
}

func (s *Supervisor) policySnapshotLocked() PolicyResult {
	revision := s.book.Current()
	revision.Config = revision.Config.Clone()
	return PolicyResult{Revision: revision}
}

func (s *Supervisor) trimTrialHistoryLocked() {
	finished := 0
	for _, id := range s.trialOrder {
		if s.trials[id].status != TrialActive {
			finished++
		}
	}
	for finished > trialHistoryLimit {
		oldest := s.trialOrder[0]
		s.trialOrder = s.trialOrder[1:]
		delete(s.trials, oldest)
		finished--
	}
}

// Trials pages retained trials in start order.
type TrialFilter struct {
	After uint64 `json:"after,omitempty"`
	Limit int    `json:"limit,omitempty"`
}

// Trials lists retained trials in start order, paged by trial id.
func (s *Supervisor) Trials(filter TrialFilter) ([]TrialView, error) {
	if filter.Limit < 0 || filter.Limit > 128 {
		return nil, problem("invalid", "trial limit must be between 0 and 128")
	}
	limit := filter.Limit
	if limit == 0 {
		limit = 16
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	views := make([]TrialView, 0, min(limit, len(s.trialOrder)))
	for _, id := range s.trialOrder {
		if id <= filter.After {
			continue
		}
		views = append(views, s.trials[id].view())
		if len(views) == limit {
			break
		}
	}
	return views, nil
}

// InspectTrial returns one trial by identifier.
func (s *Supervisor) InspectTrial(id uint64) (TrialView, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t := s.trials[id]
	if t == nil {
		return TrialView{}, problem("unknown_trial", "trial %d does not exist", id)
	}
	return t.view(), nil
}

// ActiveTrial reports the current trial view when one is scheduled.
func (s *Supervisor) ActiveTrial() (TrialView, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.activeTrial == nil {
		return TrialView{}, false
	}
	return s.activeTrial.view(), true
}
