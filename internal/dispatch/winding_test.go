package dispatch

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"
	"time"

	"timerwicket/internal/observe"
	"timerwicket/internal/policy"
	"timerwicket/internal/timing"
	"timerwicket/internal/work"
)

func newTestSupervisor(t *testing.T) (*Supervisor, *timing.Clock, string) {
	t.Helper()
	workdir := t.TempDir()
	clock := timing.NewClock(8)
	events := observe.NewRing(256)
	supervisor, err := New(clock, policy.Default(), workdir, events)
	if err != nil {
		t.Fatalf("supervisor: %v", err)
	}
	t.Cleanup(func() { _ = supervisor.Close() })
	return supervisor, clock, workdir
}

// singleWorkerLaneConfig allows exactly one in-flight job per lane so a
// winding worker observably blocks the next submission on the same lane.
func singleWorkerLaneConfig() policy.Config {
	cfg := policy.Default()
	for lane, limits := range cfg.Lanes {
		limits.Workers = 1
		cfg.Lanes[lane] = limits
	}
	cfg.Workers = len(policy.Lanes())
	return cfg
}

func newSingleWorkerSupervisor(t *testing.T) (*Supervisor, *timing.Clock, string) {
	t.Helper()
	workdir := t.TempDir()
	clock := timing.NewClock(8)
	events := observe.NewRing(256)
	supervisor, err := New(clock, singleWorkerLaneConfig(), workdir, events)
	if err != nil {
		t.Fatalf("supervisor: %v", err)
	}
	t.Cleanup(func() { _ = supervisor.Close() })
	return supervisor, clock, workdir
}

func effectPath(workdir string, id uint64) string {
	return filepath.Join(workdir, "effects", "job-"+padJobID(id)+".txt")
}

func padJobID(id uint64) string {
	digits := []byte("00000000000000000000")
	value := id
	for i := len(digits) - 1; i >= 0; i-- {
		digits[i] = byte('0' + value%10)
		value /= 10
	}
	return string(digits)
}

func listStageFiles(t *testing.T, workdir string) []string {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(workdir, "effects"))
	if err != nil {
		t.Fatalf("read effects: %v", err)
	}
	var staged []string
	for _, entry := range entries {
		if filepath.Ext(entry.Name()) == "" && len(entry.Name()) > 0 && entry.Name()[0] == '.' {
			staged = append(staged, entry.Name())
		}
	}
	return staged
}

// A publish that commits its file inside the deadline but whose worker keeps
// winding down (held at the before-result gate) must still report the same
// success through both wait and status, carrying the committed file identity,
// while the physical worker slot stays occupied until the worker returns.
func TestCommittedPublishSucceedsWhileWorkerWinds(t *testing.T) {
	supervisor, _, workdir := newTestSupervisor(t)
	const gate = "hold-result"
	if _, err := supervisor.ArmGate(gate, 30000); err != nil {
		t.Fatalf("arm gate: %v", err)
	}
	req := Request{
		Token: "tok-commit", Channel: policy.Standard, DeadlineMS: 400, Retry: false,
		Work: work.Spec{
			Operation: work.Publish, WorkMS: 10, Input: "published-body",
			Gate: gate, GatePhase: work.GateBeforeResult,
		},
	}
	accepted, duplicate, err := supervisor.Submit("owner-1", req)
	if err != nil || duplicate {
		t.Fatalf("submit: duplicate=%v err=%v", duplicate, err)
	}
	id := accepted.ID

	view := waitFor(t, supervisor, "owner-1", id, 2*time.Second)
	if view.Status != Succeeded {
		t.Fatalf("expected committed publish to be succeeded, got %s (%s)", view.Status, view.Reason)
	}
	if len(view.Attempts) != 1 || view.Attempts[0].Effect == "" {
		t.Fatalf("expected one attempt with a committed effect: %+v", view.Attempts)
	}
	effectName := view.Attempts[0].Effect
	body, err := os.ReadFile(filepath.Join(workdir, "effects", effectName))
	if err != nil {
		t.Fatalf("committed effect file missing: %v", err)
	}
	if string(body) != "published-body" {
		t.Fatalf("effect body mismatch: %q", body)
	}
	// The view itself must carry the same file identity and digest while the
	// worker is still parked on the gate.
	if view.Effect != effectName || view.EffectTick == 0 {
		t.Fatalf("view must project the committed effect identity: %+v", view)
	}
	if view.EffectBytes != int64(len("published-body")) ||
		view.EffectSHA256 != sha256Hex("published-body") {
		t.Fatalf("view effect digest mismatch: bytes=%d sha=%q", view.EffectBytes, view.EffectSHA256)
	}

	// The same success must be observable through the status query entry point.
	status, err := supervisor.Status("owner-1", id)
	if err != nil {
		t.Fatalf("status: %v", err)
	}
	if status.Status != Succeeded || status.FinishedAt != view.FinishedAt {
		t.Fatalf("status disagrees with wait result: %+v", status)
	}
	if got := status.Attempts[0].Effect; got != effectName || status.Effect != effectName {
		t.Fatalf("status effect identity %q/%q != %q", got, status.Effect, effectName)
	}

	// The worker is still parked on the gate, so the physical slot remains held.
	if overview := supervisor.Overview(); overview.Running != 1 {
		t.Fatalf("winding worker must keep holding the slot, running=%d", overview.Running)
	}
	if overview := supervisor.Overview(); overview.Active != 0 || overview.Counters.Terminal[Succeeded] != 1 {
		t.Fatalf("logical job is terminal but counters disagree: %+v", overview)
	}
	if _, err := supervisor.ReleaseGate(gate); err != nil {
		t.Fatalf("release gate: %v", err)
	}
	waitUntil(t, time.Second, func() bool { return supervisor.Overview().Running == 0 })

	// After physical release the late worker report must not change the result:
	// the terminal tick and file identity stay identical, and the attempt's
	// result names the same committed file.
	final, err := supervisor.Status("owner-1", id)
	if err != nil {
		t.Fatalf("final status: %v", err)
	}
	if final.Status != Succeeded || final.FinishedAt != view.FinishedAt || final.Effect != effectName {
		t.Fatalf("late worker report changed the decided result: %+v", final)
	}
	if final.Attempts[0].Result == nil || final.Attempts[0].Result.EffectName != effectName {
		t.Fatalf("attempt result must name the same file: %+v", final.Attempts[0].Result)
	}
	if overview := supervisor.Overview(); overview.Running != 0 || overview.Counters.Released != 1 {
		t.Fatalf("slot accounting must balance after release: %+v", overview)
	}
}

func sha256Hex(payload string) string {
	sum := sha256.Sum256([]byte(payload))
	return hex.EncodeToString(sum[:])
}

// A second job on the same lane must not be dispatched into a slot still held
// by a succeeded-but-winding publish; it launches only after physical release.
func TestWindingWorkerBlocksNextSameLaneJob(t *testing.T) {
	supervisor, _, workdir := newSingleWorkerSupervisor(t)
	const gate = "hold-lane"
	if _, err := supervisor.ArmGate(gate, 30000); err != nil {
		t.Fatalf("arm gate: %v", err)
	}
	first, _, err := supervisor.Submit("owner-1", Request{
		Token: "tok-first", Channel: policy.Standard, DeadlineMS: 500,
		Work: work.Spec{
			Operation: work.Publish, WorkMS: 10, Input: "first",
			Gate: gate, GatePhase: work.GateBeforeResult,
		},
	})
	if err != nil {
		t.Fatalf("submit first: %v", err)
	}
	waitFor(t, supervisor, "owner-1", first.ID, 2*time.Second)
	if overview := supervisor.Overview(); overview.Running != 1 {
		t.Fatalf("first job should still hold a slot: %+v", overview)
	}

	second, _, err := supervisor.Submit("owner-1", Request{
		Token: "tok-second", Channel: policy.Standard, DeadlineMS: 4000,
		Work:  work.Spec{Operation: work.Wait, WorkMS: 10},
	})
	if err != nil {
		t.Fatalf("submit second: %v", err)
	}
	// Give the scheduler a generous moment; it must not over-dispatch the lane.
	time.Sleep(80 * time.Millisecond)
	if pending, err := supervisor.Status("owner-1", second.ID); err != nil || pending.Status != Queued {
		t.Fatalf("second job must stay queued while slot is held, status=%+v err=%v", pending, err)
	}
	if overview := supervisor.Overview(); overview.Running != 1 {
		t.Fatalf("only the winding worker may count as running, got %d", overview.Running)
	}

	if _, err := supervisor.ReleaseGate(gate); err != nil {
		t.Fatalf("release gate: %v", err)
	}
	done := waitFor(t, supervisor, "owner-1", second.ID, 2*time.Second)
	if done.Status != Succeeded {
		t.Fatalf("second job should succeed after slot release: %s", done.Status)
	}
	if _, err := os.Stat(effectPath(workdir, first.ID)); err != nil {
		t.Fatalf("first effect must remain committed: %v", err)
	}
}

// A request that never reaches the commit decision before its deadline must
// terminate as expired and leave no committed or staged file behind.
func TestExpiredBeforeCommitLeavesNoFile(t *testing.T) {
	supervisor, _, workdir := newTestSupervisor(t)
	const gate = "hold-effect"
	if _, err := supervisor.ArmGate(gate, 30000); err != nil {
		t.Fatalf("arm gate: %v", err)
	}
	req := Request{
		Token: "tok-expire", Channel: policy.Standard, DeadlineMS: 300,
		Work: work.Spec{
			Operation: work.Publish, WorkMS: 10, Input: "never-committed",
			Gate: gate, GatePhase: work.GateBeforeEffect,
		},
	}
	accepted, _, err := supervisor.Submit("owner-2", req)
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	view := waitFor(t, supervisor, "owner-2", accepted.ID, 2*time.Second)
	if view.Status != Expired {
		t.Fatalf("expected expired, got %s (%s)", view.Status, view.Reason)
	}
	for _, attempt := range view.Attempts {
		if attempt.Effect != "" {
			t.Fatalf("expired job must not carry an effect: %+v", attempt)
		}
	}
	// Releasing the gate lets the canceled worker finish; it must not commit.
	if _, err := supervisor.ReleaseGate(gate); err != nil {
		t.Fatalf("release gate: %v", err)
	}
	waitUntil(t, time.Second, func() bool { return supervisor.Overview().Running == 0 })
	if files := listStageFiles(t, workdir); len(files) != 0 {
		t.Fatalf("expired job left staged files: %v", files)
	}
	committed, err := filepath.Glob(filepath.Join(workdir, "effects", "job-*.txt"))
	if err != nil {
		t.Fatalf("glob effects: %v", err)
	}
	if len(committed) != 0 {
		t.Fatalf("expired job left committed files: %v", committed)
	}

	// A late worker report must not change the immutable terminal result.
	again, err := supervisor.Status("owner-2", accepted.ID)
	if err != nil {
		t.Fatalf("status after wind down: %v", err)
	}
	if again.Status != Expired || again.FinishedAt != view.FinishedAt {
		t.Fatalf("terminal result changed after worker release: %+v", again)
	}
}

// Canceling a publish whose commit already passed must preserve the success
// and the file rather than mark it canceled.
func TestCancelAfterCommitPreservesSuccess(t *testing.T) {
	supervisor, _, workdir := newTestSupervisor(t)
	const gate = "hold-cancel"
	if _, err := supervisor.ArmGate(gate, 30000); err != nil {
		t.Fatalf("arm gate: %v", err)
	}
	accepted, _, err := supervisor.Submit("owner-3", Request{
		Token: "tok-cancel", Channel: policy.Standard, DeadlineMS: 5000,
		Work: work.Spec{
			Operation: work.Publish, WorkMS: 10, Input: "kept",
			Gate: gate, GatePhase: work.GateBeforeResult,
		},
	})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	// Wait until the effect is committed while the worker remains on the gate.
	waitUntil(t, 2*time.Second, func() bool {
		view, err := supervisor.Status("owner-3", accepted.ID)
		return err == nil && len(view.Attempts) > 0 && view.Attempts[0].Effect != ""
	})
	cancellation, acceptedCancel, err := supervisor.Cancel("owner-3", accepted.ID)
	if err != nil {
		t.Fatalf("cancel: %v", err)
	}
	if acceptedCancel {
		t.Fatalf("cancel after commit must not be accepted as a new decision")
	}
	if cancellation.Status != Succeeded {
		t.Fatalf("committed publish must remain succeeded, got %s", cancellation.Status)
	}
	effectName := cancellation.Attempts[0].Effect
	if body, err := os.ReadFile(filepath.Join(workdir, "effects", effectName)); err != nil || string(body) != "kept" {
		t.Fatalf("committed file must survive cancel, body=%q err=%v", body, err)
	}
	if _, err := supervisor.ReleaseGate(gate); err != nil {
		t.Fatalf("release gate: %v", err)
	}
	waitUntil(t, time.Second, func() bool { return supervisor.Overview().Running == 0 })
}

// A non-publish job whose work outlives its deadline is expired, its worker is
// interrupted, and no effect file is ever created; the slot is fully released.
func TestRunningWaitJobExpiresAndReleasesSlot(t *testing.T) {
	supervisor, _, workdir := newTestSupervisor(t)
	accepted, _, err := supervisor.Submit("owner-4", Request{
		Token: "tok-wait-expire", Channel: policy.Standard, DeadlineMS: 200,
		Work:  work.Spec{Operation: work.Wait, WorkMS: 1500},
	})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	view := waitFor(t, supervisor, "owner-4", accepted.ID, 2*time.Second)
	if view.Status != Expired {
		t.Fatalf("expected expired, got %s (%s)", view.Status, view.Reason)
	}
	waitUntil(t, 2*time.Second, func() bool { return supervisor.Overview().Running == 0 })
	overview := supervisor.Overview()
	if overview.Running != 0 || overview.Active != 0 || overview.Counters.Released != 1 {
		t.Fatalf("slot accounting must balance after expiry: %+v", overview)
	}
	if overview.Counters.Committed != 0 || overview.EffectsWritten != 0 {
		t.Fatalf("expired wait job must not write effects: %+v", overview)
	}
	committed, err := filepath.Glob(filepath.Join(workdir, "effects", "job-*.txt"))
	if err != nil {
		t.Fatalf("glob effects: %v", err)
	}
	if len(committed) != 0 {
		t.Fatalf("expired job left committed files: %v", committed)
	}
}

// Closing the service while a committed publish is still winding down must
// interrupt the worker, wait for physical completion, and preserve the file.
func TestCloseWaitsForWindingWorkerAndPreservesFile(t *testing.T) {
	workdir := t.TempDir()
	clock := timing.NewClock(8)
	events := observe.NewRing(256)
	supervisor, err := New(clock, policy.Default(), workdir, events)
	if err != nil {
		t.Fatalf("supervisor: %v", err)
	}
	const gate = "hold-shutdown"
	if _, err := supervisor.ArmGate(gate, 30000); err != nil {
		t.Fatalf("arm gate: %v", err)
	}
	accepted, _, err := supervisor.Submit("owner-5", Request{
		Token: "tok-shutdown", Channel: policy.Standard, DeadlineMS: 400,
		Work: work.Spec{
			Operation: work.Publish, WorkMS: 10, Input: "survives-shutdown",
			Gate: gate, GatePhase: work.GateBeforeResult,
		},
	})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	view := waitFor(t, supervisor, "owner-5", accepted.ID, 2*time.Second)
	if view.Status != Succeeded {
		t.Fatalf("expected committed success before close, got %s", view.Status)
	}
	if err := supervisor.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	body, err := os.ReadFile(filepath.Join(workdir, "effects", view.Effect))
	if err != nil {
		t.Fatalf("committed file must survive shutdown: %v", err)
	}
	if string(body) != "survives-shutdown" {
		t.Fatalf("effect body mismatch: %q", body)
	}
}

func waitFor(t *testing.T, supervisor *Supervisor, owner string, id uint64, budget time.Duration) View {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), budget)
	defer cancel()
	view, err := supervisor.Wait(ctx, owner, id)
	if err != nil {
		t.Fatalf("wait for job %d: %v", id, err)
	}
	return view
}

func waitUntil(t *testing.T, budget time.Duration, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(budget)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("condition not met within %s", budget)
}
