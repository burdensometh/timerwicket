package dispatch

import (
	"testing"
	"time"

	"timerwicket/internal/observe"
	"timerwicket/internal/policy"
	"timerwicket/internal/timing"
	"timerwicket/internal/work"
)

func pausedGateSupervisor(t *testing.T) (*Supervisor, string) {
	t.Helper()
	clock := timing.NewClock(8)
	workdir := t.TempDir()
	supervisor, err := New(clock, policy.Default(), workdir, observe.NewRing(256))
	if err != nil {
		t.Fatalf("supervisor: %v", err)
	}
	t.Cleanup(func() { _ = supervisor.Close() })
	if _, err := supervisor.Apply(policy.Patch{
		Expected: 1, Reason: "hold lane while gates rotate",
		Lanes: map[policy.Lane]policy.LaneLimits{
			policy.Bulk:     {Workers: 1, Paused: true, QueueLimit: 128},
			policy.Regular:  {Workers: 2, Paused: false, QueueLimit: 128},
			policy.High:     {Workers: 2, Paused: false, QueueLimit: 128},
		},
	}); err != nil {
		t.Fatalf("pause bulk lane: %v", err)
	}
	return supervisor, workdir
}

func resumeBulk(t *testing.T, supervisor *Supervisor, generation uint64) {
	t.Helper()
	if _, err := supervisor.Apply(policy.Patch{
		Expected: generation, Reason: "resume lane after gate rotation",
		Lanes: map[policy.Lane]policy.LaneLimits{
			policy.Bulk:     {Workers: 1, Paused: false, QueueLimit: 128},
			policy.Regular:  {Workers: 2, Paused: false, QueueLimit: 128},
			policy.High:     {Workers: 2, Paused: false, QueueLimit: 128},
		},
	}); err != nil {
		t.Fatalf("resume bulk lane: %v", err)
	}
}

// A request accepted while the old gate is held must not be transferred to a
// freshly armed gate of the same name. The old gate was released, so the
// queued request keeps its original authorization and writes exactly one
// result after the lane resumes; the new gate never held it.
func TestQueuedJobPinnedToReleasedOldGate(t *testing.T) {
	supervisor, workdir := pausedGateSupervisor(t)
	const name = "rotate-rel"

	if _, err := supervisor.ArmGate(name, 30000); err != nil {
		t.Fatalf("arm old gate: %v", err)
	}
	job, _, err := supervisor.Submit("owner-1", gateRequest(policy.Background, name, work.GateBeforeEffect))
	if err != nil {
		t.Fatalf("submit queued job: %v", err)
	}
	if view, _ := supervisor.Status("", job.ID); view.Status != Queued {
		t.Fatalf("job should stay queued on paused lane, got %q", view.Status)
	}

	// Rotate the gate while the request has never reached it.
	if _, err := supervisor.ReleaseGate(name); err != nil {
		t.Fatalf("release old gate: %v", err)
	}
	if _, err := supervisor.ForgetGate(name); err != nil {
		t.Fatalf("forget old gate: %v", err)
	}
	if _, err := supervisor.ArmGate(name, 30000); err != nil {
		t.Fatalf("arm new held gate: %v", err)
	}

	resumeBulk(t, supervisor, 2)
	view := waitForStatus(t, supervisor, job.ID, Succeeded, 2*time.Second)
	if effect := view.Attempts[len(view.Attempts)-1].Effect; effect == "" {
		t.Fatalf("job pinned to released gate should commit once, view=%+v", view)
	}
	if names, _ := work.EffectIndex(workdir); len(names) != 1 {
		t.Fatalf("expected one effect from the released old gate, got %v", names)
	}

	// A request admitted after the rotation is bound to the new gate and must
	// keep waiting even though the old gate was released.
	later, _, err := supervisor.Submit("owner-2", gateRequest(policy.Background, name, work.GateBeforeEffect))
	if err != nil {
		t.Fatalf("submit later job: %v", err)
	}
	waitForGateWaiting(t, supervisor, name, time.Second)
	if names, _ := work.EffectIndex(workdir); len(names) != 1 {
		t.Fatalf("new gate must hold the later request, got %v", names)
	}
	if _, err := supervisor.ReleaseGate(name); err != nil {
		t.Fatalf("release new gate: %v", err)
	}
	waitForStatus(t, supervisor, later.ID, Succeeded, time.Second)
	if names, _ := work.EffectIndex(workdir); len(names) != 2 {
		t.Fatalf("later request writes only after its own gate releases, got %v", names)
	}
}

// If the gate captured at admission expires without a release and is replaced
// by a released gate of the same name, the queued request still has no
// authorization and must fail without publishing.
func TestQueuedJobPinnedToExpiredOldGate(t *testing.T) {
	supervisor, workdir := pausedGateSupervisor(t)
	const name = "rotate-exp"

	if _, err := supervisor.ArmGate(name, 40); err != nil {
		t.Fatalf("arm short-lived gate: %v", err)
	}
	job, _, err := supervisor.Submit("owner-1", gateRequest(policy.Background, name, work.GateBeforeEffect))
	if err != nil {
		t.Fatalf("submit queued job: %v", err)
	}

	// Expire the old gate unreleased, clear it, then arm and release a new one
	// before the lane lets the queued request run.
	time.Sleep(60 * time.Millisecond)
	if _, err := supervisor.ForgetGate(name); err != nil {
		t.Fatalf("forget expired gate: %v", err)
	}
	if _, err := supervisor.ArmGate(name, 30000); err != nil {
		t.Fatalf("arm replacement gate: %v", err)
	}
	if _, err := supervisor.ReleaseGate(name); err != nil {
		t.Fatalf("release replacement gate: %v", err)
	}

	resumeBulk(t, supervisor, 2)
	view := waitForStatus(t, supervisor, job.ID, Failed, 2*time.Second)
	if view.Status == Succeeded {
		t.Fatalf("expired gate authorization must not transfer to the new gate")
	}
	if names, _ := work.EffectIndex(workdir); len(names) != 0 {
		t.Fatalf("unauthorized queued request must not write a file, got %v", names)
	}
}
