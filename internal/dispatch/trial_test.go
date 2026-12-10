package dispatch

import (
	"testing"
	"time"

	"timerwicket/internal/observe"
	"timerwicket/internal/policy"
	"timerwicket/internal/timing"
)

func newTestSupervisor(t *testing.T) (*Supervisor, *timing.Clock) {
	t.Helper()
	clock := timing.NewClock(8)
	events := observe.NewRing(256)
	supervisor, err := New(clock, policy.Default(), t.TempDir(), events)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := supervisor.Close(); err != nil {
			t.Fatalf("close: %v", err)
		}
	})
	return supervisor, clock
}

func waitFor(t *testing.T, condition func() bool, message string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal(message)
}

func routeOf(s *Supervisor, channel policy.Channel) policy.Lane {
	return s.Policy().Config.Routes[channel]
}

func TestTrialExpiresAndRevertsOnlyOwnedFields(t *testing.T) {
	s, clock := newTestSupervisor(t)
	before := s.Policy().Generation

	start, err := s.StartTrial(TrialRequest{
		Patch: policy.Patch{
			Expected: before, Reason: "duty trial",
			Routes: map[policy.Channel]policy.Lane{
				policy.Background: policy.High,
				policy.Standard:   policy.Bulk,
			},
		},
		DurationMS: 40,
	})
	if err != nil {
		t.Fatalf("start trial: %v", err)
	}
	if start.Trial.ID == 0 || start.Trial.Status != TrialActive ||
		start.Trial.TrialGeneration != before+1 || start.Policy.Revision.Generation != before+1 {
		t.Fatalf("unexpected start result: %+v", start)
	}
	if routeOf(s, policy.Background) != policy.High || routeOf(s, policy.Standard) != policy.Bulk {
		t.Fatal("trial patch did not take effect immediately")
	}
	active, ok := s.ActiveTrial()
	if !ok || active.ID != start.Trial.ID {
		t.Fatal("active trial not reported")
	}

	// Another operator changes one of the trial fields while the trial runs.
	if _, err := s.Apply(policy.Patch{
		Expected: start.Trial.TrialGeneration, Reason: "duty override",
		Routes: map[policy.Channel]policy.Lane{policy.Standard: policy.High},
	}); err != nil {
		t.Fatalf("operator apply: %v", err)
	}
	if routeOf(s, policy.Standard) != policy.High {
		t.Fatal("operator override missing")
	}

	waitFor(t, func() bool {
		return clock.Now() > start.Trial.ExpiryTick
	}, "monotonic trial deadline never passed")
	waitFor(t, func() bool {
		view, err := s.InspectTrial(start.Trial.ID)
		return err == nil && view.Status == TrialExpired
	}, "trial did not expire")

	view, err := s.InspectTrial(start.Trial.ID)
	if err != nil {
		t.Fatal(err)
	}
	if view.EndGeneration == 0 || len(view.Reversions) != 2 {
		t.Fatalf("unexpected finalized trial: %+v", view)
	}
	reverted := map[string]bool{}
	for _, r := range view.Reversions {
		reverted[r.Field] = r.Reverted
	}
	if !reverted["routes.background"] {
		t.Fatal("trial-owned route was not reverted")
	}
	if reverted["routes.standard"] {
		t.Fatal("operator decision on routes.standard was overwritten by expiry")
	}
	if routeOf(s, policy.Background) != policy.Bulk {
		t.Fatal("background route not restored to baseline")
	}
	if routeOf(s, policy.Standard) != policy.High {
		t.Fatal("other operator's route change was lost")
	}
	if _, ok := s.ActiveTrial(); ok {
		t.Fatal("expired trial still reported active")
	}
}

func TestTrialRestoresValueChangedBackToSameValue(t *testing.T) {
	s, _ := newTestSupervisor(t)
	generation := s.Policy().Generation

	start, err := s.StartTrial(TrialRequest{
		Patch: policy.Patch{
			Expected: generation, Reason: "promote lane",
			Routes: map[policy.Channel]policy.Lane{policy.Background: policy.High},
		},
		DurationMS: 2000,
	})
	if err != nil {
		t.Fatal(err)
	}
	current := start.Trial.TrialGeneration

	// Another operator moves the route away, then restores the exact value
	// the trial had set. Value comparison would wrongly treat this as owned.
	first, err := s.Apply(policy.Patch{
		Expected: current, Reason: "move away",
		Routes: map[policy.Channel]policy.Lane{policy.Background: policy.Bulk},
	})
	if err != nil {
		t.Fatal(err)
	}
	second, err := s.Apply(policy.Patch{
		Expected: first.Revision.Generation, Reason: "restore same value",
		Routes: map[policy.Channel]policy.Lane{policy.Background: policy.High},
	})
	if err != nil {
		t.Fatal(err)
	}
	if second.Revision.Generation <= current {
		t.Fatal("expected further policy generations")
	}

	stop, err := s.StopTrial(start.Trial.ID, "early stop")
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range stop.Trial.Reversions {
		if r.Field == "routes.background" && r.Reverted {
			t.Fatalf("later decision reverted despite matching value: %+v", r)
		}
	}
	if routeOf(s, policy.Background) != policy.High {
		t.Fatal("later operator's restored value must remain in place")
	}
	if stop.Trial.Status != TrialStopped {
		t.Fatalf("status = %s", stop.Trial.Status)
	}
}

func TestConfirmTrialKeepsSettingsAndCancelsAlarm(t *testing.T) {
	s, clock := newTestSupervisor(t)
	generation := s.Policy().Generation
	start, err := s.StartTrial(TrialRequest{
		Patch: policy.Patch{
			Expected: generation, Reason: "kept trial",
			Routes: map[policy.Channel]policy.Lane{policy.Urgent: policy.Regular},
		},
		DurationMS: 30,
	})
	if err != nil {
		t.Fatal(err)
	}
	confirmed, err := s.ConfirmTrial(start.Trial.ID, "looks good")
	if err != nil {
		t.Fatal(err)
	}
	if confirmed.Trial.Status != TrialConfirmed {
		t.Fatalf("status = %s", confirmed.Trial.Status)
	}
	for _, r := range confirmed.Trial.Reversions {
		if r.Reverted {
			t.Fatalf("confirmed trial must not revert: %+v", r)
		}
	}

	waitFor(t, func() bool { return clock.Now() > start.Trial.ExpiryTick }, "deadline passed")
	time.Sleep(40 * time.Millisecond)
	view, err := s.InspectTrial(start.Trial.ID)
	if err != nil || view.Status != TrialConfirmed {
		t.Fatalf("stale expiry alarm changed a confirmed trial: %+v err=%v", view, err)
	}
	if routeOf(s, policy.Urgent) != policy.Regular {
		t.Fatal("confirmed setting must persist past the deadline")
	}
}

func TestTrialFencingRejectsStaleAndOverlappingActions(t *testing.T) {
	s, _ := newTestSupervisor(t)
	generation := s.Policy().Generation
	first, err := s.StartTrial(TrialRequest{
		Patch: policy.Patch{
			Expected: generation, Reason: "first trial",
			Routes: map[policy.Channel]policy.Lane{policy.Standard: policy.High},
		},
		DurationMS: 2000,
	})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := s.StartTrial(TrialRequest{
		Patch: policy.Patch{
			Expected: first.Trial.TrialGeneration, Reason: "second trial",
			Routes: map[policy.Channel]policy.Lane{policy.Urgent: policy.Bulk},
		},
		DurationMS: 2000,
	}); ErrorKind(err) != "conflict" {
		t.Fatalf("overlapping trial conflict missing, got %v", err)
	}

	stopped, err := s.StopTrial(first.Trial.ID, "")
	if err != nil {
		t.Fatal(err)
	}
	if stopped.Trial.Status != TrialStopped {
		t.Fatalf("status = %s", stopped.Trial.Status)
	}
	// Every lifecycle action on an ended trial must be fenced out.
	if _, err := s.StopTrial(first.Trial.ID, "again"); ErrorKind(err) != "conflict" {
		t.Fatalf("double stop not fenced: %v", err)
	}
	if _, err := s.ConfirmTrial(first.Trial.ID, "late"); ErrorKind(err) != "conflict" {
		t.Fatalf("late confirm not fenced: %v", err)
	}
	if _, err := s.InspectTrial(first.Trial.ID + 99); ErrorKind(err) != "unknown_trial" {
		t.Fatalf("unknown trial error missing: %v", err)
	}
	if _, err := s.StartTrial(TrialRequest{
		Patch: policy.Patch{
			Expected: s.Policy().Generation, Reason: "follow-up trial",
			Routes: map[policy.Channel]policy.Lane{policy.Urgent: policy.Bulk},
		},
		DurationMS: 2000,
	}); err != nil {
		t.Fatalf("a finished trial must allow a follow-up: %v", err)
	}
}

func TestTrialValidationRejectsEmptyAndBadInput(t *testing.T) {
	s, _ := newTestSupervisor(t)
	generation := s.Policy().Generation
	if _, err := s.StartTrial(TrialRequest{
		Patch:      policy.Patch{Expected: generation, Reason: "no-op"},
		DurationMS: 100,
	}); ErrorKind(err) != "invalid" {
		t.Fatalf("no-op trial not rejected: %v", err)
	}
	if _, err := s.StartTrial(TrialRequest{
		Patch: policy.Patch{
			Expected: generation, Reason: "bad duration",
			Routes: map[policy.Channel]policy.Lane{policy.Urgent: policy.Bulk},
		},
		DurationMS: 0,
	}); ErrorKind(err) != "invalid" {
		t.Fatalf("zero duration not rejected: %v", err)
	}
	if _, err := s.StartTrial(TrialRequest{
		Patch: policy.Patch{
			Expected: generation + 7, Reason: "stale generation",
			Routes: map[policy.Channel]policy.Lane{policy.Urgent: policy.Bulk},
		},
		DurationMS: 100,
	}); ErrorKind(err) != "conflict" {
		t.Fatalf("stale expected generation not reported as conflict: %v", err)
	}
}

func TestTrialReversionUsesNewGenerationsAndHistory(t *testing.T) {
	s, _ := newTestSupervisor(t)
	generation := s.Policy().Generation
	start, err := s.StartTrial(TrialRequest{
		Patch: policy.Patch{
			Expected: generation, Reason: "worker trial",
			Workers: ptr(8),
		},
		DurationMS: 2000,
	})
	if err != nil {
		t.Fatal(err)
	}
	if workers := s.Policy().Config.Workers; workers != 8 {
		t.Fatalf("workers = %d", workers)
	}
	stop, err := s.StopTrial(start.Trial.ID, "done")
	if err != nil {
		t.Fatal(err)
	}
	if stop.Policy.Revision.Generation <= start.Trial.TrialGeneration {
		t.Fatal("reversion must create a new policy revision")
	}
	if workers := s.Policy().Config.Workers; workers != policy.Default().Workers {
		t.Fatalf("workers not restored: %d", workers)
	}
	pages, err := s.Trials(TrialFilter{Limit: 16})
	if err != nil || len(pages) != 1 || pages[0].ID != start.Trial.ID {
		t.Fatalf("trial history = %+v err=%v", pages, err)
	}
}

func ptr[T any](value T) *T { return &value }

func TestOverviewAndEventsTrackTrialLifecycle(t *testing.T) {
	clock := timing.NewClock(8)
	events := observe.NewRing(256)
	s, err := New(clock, policy.Default(), t.TempDir(), events)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })

	generation := s.Policy().Generation
	start, err := s.StartTrial(TrialRequest{
		Patch: policy.Patch{
			Expected: generation, Reason: "observable trial",
			Routes: map[policy.Channel]policy.Lane{policy.Background: policy.High},
		},
		DurationMS: 40,
	})
	if err != nil {
		t.Fatal(err)
	}

	overview := s.Overview()
	if overview.ActiveTrial == nil || overview.ActiveTrial.ID != start.Trial.ID {
		t.Fatalf("overview missing active trial: %+v", overview.ActiveTrial)
	}
	if overview.Agenda[timing.TrialExpiry] != 1 {
		t.Fatalf("agenda missing trial expiry: %+v", overview.Agenda)
	}

	waitFor(t, func() bool {
		view, viewErr := s.InspectTrial(start.Trial.ID)
		return viewErr == nil && view.Status == TrialExpired
	}, "trial did not expire")

	if after := s.Overview(); after.ActiveTrial != nil {
		t.Fatal("active trial still present in overview after expiry")
	}
	page, err := events.Read(observe.Filter{Limit: 64})
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, event := range page.Events {
		seen[event.Type] = true
	}
	for _, required := range []string{"trial_started", "trial_reverted", "policy_applied"} {
		if !seen[required] {
			t.Fatalf("missing event %q in %v", required, seen)
		}
	}
}
