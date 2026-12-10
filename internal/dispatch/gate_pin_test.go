package dispatch

import (
	"testing"
	"time"

	"timerwicket/internal/observe"
	"timerwicket/internal/policy"
	"timerwicket/internal/timing"
	"timerwicket/internal/work"
)

func newGateSupervisor(t *testing.T) (*Supervisor, string) {
	t.Helper()
	clock := timing.NewClock(8)
	workdir := t.TempDir()
	supervisor, err := New(clock, policy.Default(), workdir, observe.NewRing(256))
	if err != nil {
		t.Fatalf("supervisor: %v", err)
	}
	t.Cleanup(func() { _ = supervisor.Close() })
	return supervisor, workdir
}

func waitForStatus(t *testing.T, supervisor *Supervisor, id uint64, want Status, timeout time.Duration) View {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		view, err := supervisor.Status("", id)
		if err != nil {
			t.Fatalf("status job %d: %v", id, err)
		}
		if view.Status == want {
			return view
		}
		time.Sleep(2 * time.Millisecond)
	}
	view, _ := supervisor.Status("", id)
	t.Fatalf("job %d never reached %q (last status %q)", id, want, view.Status)
	return View{}
}

func waitForGateWaiting(t *testing.T, supervisor *Supervisor, name string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for _, view := range supervisor.GateViews() {
			if view.Name == name && view.Waiting > 0 {
				return
			}
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("no waiter arrived at gate %q", name)
}

func gateRequest(channel policy.Channel, gate string, phase work.GatePhase) Request {
	return Request{
		Channel:    channel,
		DeadlineMS: 15000,
		Work: work.Spec{
			Operation: work.Publish, Input: "payload",
			Gate: gate, GatePhase: phase,
		},
	}
}

// An accepted request must answer to the gate instance armed at admission.
// When the old gate was released and then replaced by a held gate of the same
// name, the old job still writes its single result; the new job keeps waiting
// for its own release.
func TestReleasedGateReplacedWithHeldSameName(t *testing.T) {
	supervisor, effectsDir := newGateSupervisor(t)
	const name = "wicket-a"

	if _, err := supervisor.ArmGate(name, 30000); err != nil {
		t.Fatalf("arm old gate: %v", err)
	}
	oldJob, _, err := supervisor.Submit("owner-1", gateRequest(policy.Background, name, work.GateBeforeEffect))
	if err != nil {
		t.Fatalf("submit old job: %v", err)
	}
	waitForGateWaiting(t, supervisor, name, time.Second)

	if _, err := supervisor.ReleaseGate(name); err != nil {
		t.Fatalf("release old gate: %v", err)
	}
	oldView := waitForStatus(t, supervisor, oldJob.ID, Succeeded, time.Second)
	if len(oldView.Attempts) == 0 || oldView.Attempts[len(oldView.Attempts)-1].Effect == "" {
		t.Fatalf("old job did not commit its effect once, view=%+v", oldView)
	}
	if names, _ := work.EffectIndex(effectsDir); len(names) != 1 {
		t.Fatalf("expected exactly one committed effect, got %v", names)
	}

	if _, err := supervisor.ForgetGate(name); err != nil {
		t.Fatalf("forget released gate: %v", err)
	}
	if _, err := supervisor.ArmGate(name, 30000); err != nil {
		t.Fatalf("arm new gate: %v", err)
	}
	newJob, _, err := supervisor.Submit("owner-2", gateRequest(policy.Background, name, work.GateBeforeEffect))
	if err != nil {
		t.Fatalf("submit new job: %v", err)
	}
	waitForGateWaiting(t, supervisor, name, time.Second)

	if view, _ := supervisor.Status("", newJob.ID); view.Status != Running {
		t.Fatalf("new job should be held by its own gate, status=%q", view.Status)
	}
	if names, _ := work.EffectIndex(effectsDir); len(names) != 1 {
		t.Fatalf("new gate must not leak another effect, got %v", names)
	}
	if _, err := supervisor.ReleaseGate(name); err != nil {
		t.Fatalf("release new gate: %v", err)
	}
	waitForStatus(t, supervisor, newJob.ID, Succeeded, time.Second)
	if names, _ := work.EffectIndex(effectsDir); len(names) != 2 {
		t.Fatalf("new job should write only after its own release, got %v", names)
	}
}

// A gate that expires without being released withdraws the authorization. A
// later gate of the same name must not let the stranded request publish, even
// when that new gate is released.
func TestExpiredGateCannotBeRescuedByRearm(t *testing.T) {
	supervisor, effectsDir := newGateSupervisor(t)
	const name = "wicket-b"

	if _, err := supervisor.ArmGate(name, 40); err != nil {
		t.Fatalf("arm short-lived gate: %v", err)
	}
	oldJob, _, err := supervisor.Submit("owner-1", gateRequest(policy.Background, name, work.GateBeforeEffect))
	if err != nil {
		t.Fatalf("submit old job: %v", err)
	}
	waitForGateWaiting(t, supervisor, name, time.Second)

	// Let the captured gate expire unreleased.
	waitForStatus(t, supervisor, oldJob.ID, Failed, time.Second)
	if names, _ := work.EffectIndex(effectsDir); len(names) != 0 {
		t.Fatalf("expired gate must not authorize an effect, got %v", names)
	}
	// The expired instance has no waiters left, so the operator can clear it
	// before arming a fresh generation under the same name.
	if _, err := supervisor.ForgetGate(name); err != nil {
		t.Fatalf("forget expired gate: %v", err)
	}

	if _, err := supervisor.ArmGate(name, 30000); err != nil {
		t.Fatalf("arm replacement gate: %v", err)
	}
	newJob, _, err := supervisor.Submit("owner-2", gateRequest(policy.Background, name, work.GateBeforeEffect))
	if err != nil {
		t.Fatalf("submit new job: %v", err)
	}
	waitForGateWaiting(t, supervisor, name, time.Second)
	if _, err := supervisor.ReleaseGate(name); err != nil {
		t.Fatalf("release replacement gate: %v", err)
	}
	waitForStatus(t, supervisor, newJob.ID, Succeeded, time.Second)

	// The old job remains terminal and never wrote; only the new job did.
	oldView, err := supervisor.Status("", oldJob.ID)
	if err != nil {
		t.Fatalf("old job retention: %v", err)
	}
	if !oldView.Status.Terminal() || oldView.Status == Succeeded {
		t.Fatalf("old job must stay failed, got %q", oldView.Status)
	}
	if names, _ := work.EffectIndex(effectsDir); len(names) != 1 {
		t.Fatalf("released replacement gate must only serve the new job, got %v", names)
	}
}

// Gate churn on one lane must not block or misroute unrelated requests, and
// the data-facing connection keeps accepting work throughout.
func TestGateChurnLeavesUnrelatedTrafficWorking(t *testing.T) {
	supervisor, effectsDir := newGateSupervisor(t)
	const name = "wicket-c"

	if _, err := supervisor.ArmGate(name, 30000); err != nil {
		t.Fatalf("arm gate: %v", err)
	}
	held, _, err := supervisor.Submit("owner-1", gateRequest(policy.Background, name, work.GateBeforeEffect))
	if err != nil {
		t.Fatalf("submit held job: %v", err)
	}
	waitForGateWaiting(t, supervisor, name, time.Second)

	// A separate lane never touches the gate and completes during the hold.
	plain := Request{
		Channel:    policy.Standard,
		DeadlineMS: 15000,
		Work:       work.Spec{Operation: work.Wait, WorkMS: 5},
	}
	plainJob, _, err := supervisor.Submit("owner-2", plain)
	if err != nil {
		t.Fatalf("submit unrelated job: %v", err)
	}
	waitForStatus(t, supervisor, plainJob.ID, Succeeded, time.Second)

	// A second gated request queues behind the single bulk worker while the
	// first is still parked at the gate.
	queued, _, err := supervisor.Submit("owner-3", gateRequest(policy.Background, name, work.GateBeforeEffect))
	if err != nil {
		t.Fatalf("submit queued job: %v", err)
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if view, _ := supervisor.Status("", queued.ID); view.Status == Queued {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	if view, _ := supervisor.Status("", queued.ID); view.Status != Queued {
		t.Fatalf("second background job should queue behind the held worker, got %q", view.Status)
	}
	if names, _ := work.EffectIndex(effectsDir); len(names) != 0 {
		t.Fatalf("held gate must not allow an effect before release, got %v", names)
	}

	if _, err := supervisor.ReleaseGate(name); err != nil {
		t.Fatalf("release gate: %v", err)
	}
	waitForStatus(t, supervisor, held.ID, Succeeded, time.Second)
	waitForStatus(t, supervisor, queued.ID, Succeeded, 2*time.Second)

	if names, _ := work.EffectIndex(effectsDir); len(names) != 2 {
		t.Fatalf("both gated publish jobs should each commit once, got %v", names)
	}
	overview := supervisor.Overview()
	if overview.Counters.Accepted != 3 || overview.Counters.Terminal[Succeeded] != 3 {
		t.Fatalf("unexpected counters: %+v", overview.Counters)
	}
}
