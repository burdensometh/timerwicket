package dispatch_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"timerwicket/internal/dispatch"
	"timerwicket/internal/observe"
	"timerwicket/internal/policy"
	"timerwicket/internal/timing"
	"timerwicket/internal/work"
)

func startSupervisor(t *testing.T, cfg policy.Config) (*dispatch.Supervisor, string) {
	t.Helper()
	root := t.TempDir()
	supervisor, err := dispatch.New(timing.NewClock(8), cfg, root, observe.NewRing(256))
	if err != nil {
		t.Fatalf("new supervisor: %v", err)
	}
	t.Cleanup(func() { _ = supervisor.Close() })
	return supervisor, root
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func parkedAt(supervisor *dispatch.Supervisor, gate string) bool {
	for _, view := range supervisor.GateViews() {
		if view.Name == gate && view.Waiting == 1 {
			return true
		}
	}
	return false
}

func submitJob(t *testing.T, supervisor *dispatch.Supervisor, request dispatch.Request) dispatch.View {
	t.Helper()
	view, duplicate, err := supervisor.Submit("tester", request)
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	if duplicate {
		t.Fatal("unexpected duplicate submission")
	}
	return view
}

func waitTerminal(t *testing.T, supervisor *dispatch.Supervisor, id uint64) dispatch.View {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	view, err := supervisor.Wait(ctx, "tester", id)
	if err != nil {
		t.Fatalf("wait for job %d: %v", id, err)
	}
	return view
}

func gatedPublish(gate string, phase work.GatePhase, retry bool, deadlineMS int64) dispatch.Request {
	return dispatch.Request{
		Channel: policy.Standard, DeadlineMS: deadlineMS, Retry: retry,
		Work: work.Spec{
			Operation: work.Publish, Input: "withdrawal payload",
			Gate: gate, GatePhase: phase,
		},
	}
}

func effectFile(t *testing.T, root string, id uint64) string {
	t.Helper()
	path := filepath.Join(root, "effects", fmt.Sprintf("job-%020d.txt", id))
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read committed effect: %v", err)
	}
	return string(data)
}

func stageLeftovers(t *testing.T, root string) {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(root, "effects"))
	if err != nil {
		t.Fatalf("read effects dir: %v", err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".stage-") {
			t.Errorf("staged file %q was not discarded", entry.Name())
		}
	}
}

// A stuck pre-commit execution is withdrawn and replaced by the job's single
// retry under the original request; the client keeps waiting on the same job.
func TestWithdrawAttemptSwapsStuckExecution(t *testing.T) {
	supervisor, root := startSupervisor(t, policy.Default())
	if _, err := supervisor.ArmGate("hold", 5000); err != nil {
		t.Fatalf("arm gate: %v", err)
	}
	id := submitJob(t, supervisor, gatedPublish("hold", work.GateBeforeEffect, true, 5000)).ID
	waitFor(t, "worker to park at the gate", func() bool { return parkedAt(supervisor, "hold") })

	view, withdrawn, err := supervisor.WithdrawAttempt(id, 1)
	if err != nil || !withdrawn {
		t.Fatalf("withdraw attempt: withdrawn=%v err=%v", withdrawn, err)
	}
	if view.Status != dispatch.Backoff || len(view.Attempts) != 1 || !view.Attempts[0].Withdrawn {
		t.Fatalf("view after withdrawal: status=%s attempts=%+v", view.Status, view.Attempts)
	}

	// The client keeps waiting on the original request: a short wait budget
	// elapses because the job is still pending its replacement.
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	if _, err := supervisor.Wait(ctx, "tester", id); dispatch.ErrorKind(err) != "wait_elapsed" {
		t.Fatalf("pending wait should elapse, got %v", err)
	}

	// The old execution recovers when the gate opens; its permit is revoked,
	// so only the replacement may write the effect.
	if _, err := supervisor.ReleaseGate("hold"); err != nil {
		t.Fatalf("release gate: %v", err)
	}
	final := waitTerminal(t, supervisor, id)
	if final.Status != dispatch.Succeeded {
		t.Fatalf("job ended as %s (%s)", final.Status, final.Reason)
	}
	if len(final.Attempts) != 2 {
		t.Fatalf("expected 2 attempts, got %+v", final.Attempts)
	}
	old, replacement := final.Attempts[0], final.Attempts[1]
	if !old.Withdrawn || old.Effect != "" || old.Result == nil || old.Result.Code != work.Interrupted {
		t.Fatalf("withdrawn attempt must exit interrupted without an effect: %+v", old)
	}
	if replacement.Withdrawn || replacement.Effect == "" || replacement.Result == nil || replacement.Result.Code != work.Done {
		t.Fatalf("replacement attempt must commit: %+v", replacement)
	}
	if content := effectFile(t, root, id); content != "withdrawal payload" {
		t.Fatalf("effect content %q", content)
	}
	if names, err := work.EffectIndex(root); err != nil || len(names) != 1 {
		t.Fatalf("exactly one committed effect expected: %v %v", names, err)
	}
	stageLeftovers(t, root)
	if got := supervisor.Overview().Counters.Withdrawn; got != 1 {
		t.Fatalf("withdrawn_attempts counter = %d", got)
	}
}

// Duplicate or late withdrawals must not affect the replacement attempt.
func TestWithdrawAttemptDuplicateAndLateAreInert(t *testing.T) {
	supervisor, _ := startSupervisor(t, policy.Default())
	if _, err := supervisor.ArmGate("hold", 5000); err != nil {
		t.Fatalf("arm gate: %v", err)
	}
	id := submitJob(t, supervisor, gatedPublish("hold", work.GateBeforeEffect, true, 5000)).ID
	waitFor(t, "worker to park at the gate", func() bool { return parkedAt(supervisor, "hold") })

	if _, withdrawn, err := supervisor.WithdrawAttempt(id, 1); err != nil || !withdrawn {
		t.Fatalf("first withdrawal: withdrawn=%v err=%v", withdrawn, err)
	}
	if _, withdrawn, err := supervisor.WithdrawAttempt(id, 1); err != nil || withdrawn {
		t.Fatalf("duplicate withdrawal must be inert: withdrawn=%v err=%v", withdrawn, err)
	}

	// Wait for the replacement to be in flight, then aim stale withdrawals at it.
	waitFor(t, "replacement attempt in flight", func() bool {
		view, err := supervisor.Status("tester", id)
		return err == nil && view.Status == dispatch.Running && len(view.Attempts) == 2
	})
	for _, attempt := range []uint32{1, 7} {
		view, withdrawn, err := supervisor.WithdrawAttempt(id, attempt)
		if err != nil || withdrawn {
			t.Fatalf("late withdrawal of attempt %d must be inert: withdrawn=%v err=%v", attempt, withdrawn, err)
		}
		if view.Status != dispatch.Running || len(view.Attempts) != 2 || view.Attempts[1].Withdrawn {
			t.Fatalf("replacement attempt was touched: %+v", view.Attempts)
		}
	}

	if _, err := supervisor.ReleaseGate("hold"); err != nil {
		t.Fatalf("release gate: %v", err)
	}
	final := waitTerminal(t, supervisor, id)
	if final.Status != dispatch.Succeeded || len(final.Attempts) != 2 || final.Attempts[1].Withdrawn {
		t.Fatalf("job should succeed via the untouched replacement: %s %+v", final.Status, final.Attempts)
	}
	for _, attempt := range []uint32{1, 2} {
		if _, withdrawn, err := supervisor.WithdrawAttempt(id, attempt); err != nil || withdrawn {
			t.Fatalf("withdrawal of a terminal job must be inert: withdrawn=%v err=%v", withdrawn, err)
		}
	}
	if _, _, err := supervisor.WithdrawAttempt(id+1000, 1); dispatch.ErrorKind(err) != "unknown_job" {
		t.Fatalf("unknown job must be reported, got %v", err)
	}
}

// Without retry eligibility the withdrawal still stops the stuck execution
// and the job ends truthfully instead of being replaced.
func TestWithdrawAttemptWithoutRetryEndsTruthfully(t *testing.T) {
	supervisor, root := startSupervisor(t, policy.Default())
	if _, err := supervisor.ArmGate("hold", 5000); err != nil {
		t.Fatalf("arm gate: %v", err)
	}
	id := submitJob(t, supervisor, gatedPublish("hold", work.GateBeforeEffect, false, 5000)).ID
	waitFor(t, "worker to park at the gate", func() bool { return parkedAt(supervisor, "hold") })

	view, withdrawn, err := supervisor.WithdrawAttempt(id, 1)
	if err != nil || !withdrawn {
		t.Fatalf("withdraw attempt: withdrawn=%v err=%v", withdrawn, err)
	}
	if view.Status != dispatch.Failed || !strings.Contains(view.Reason, "did not opt in to retry") {
		t.Fatalf("expected truthful failure, got %s (%s)", view.Status, view.Reason)
	}
	if _, err := supervisor.ReleaseGate("hold"); err != nil {
		t.Fatalf("release gate: %v", err)
	}
	final := waitTerminal(t, supervisor, id)
	if final.Status != dispatch.Failed || len(final.Attempts) != 1 || !final.Attempts[0].Withdrawn {
		t.Fatalf("job must stay failed with one withdrawn attempt: %s %+v", final.Status, final.Attempts)
	}
	if names, err := work.EffectIndex(root); err != nil || len(names) != 0 {
		t.Fatalf("no effect may be written: %v %v", names, err)
	}
	stageLeftovers(t, root)
}

// An execution that already passed the commit decision is never replaced.
func TestWithdrawAttemptNeverReplacesCommittedExecution(t *testing.T) {
	supervisor, root := startSupervisor(t, policy.Default())
	if _, err := supervisor.ArmGate("hold", 5000); err != nil {
		t.Fatalf("arm gate: %v", err)
	}
	id := submitJob(t, supervisor, gatedPublish("hold", work.GateBeforeResult, true, 5000)).ID
	waitFor(t, "effect to commit behind the result gate", func() bool {
		view, err := supervisor.Status("tester", id)
		return err == nil && len(view.Attempts) == 1 && view.Attempts[0].Effect != ""
	})

	view, withdrawn, err := supervisor.WithdrawAttempt(id, 1)
	if err != nil || withdrawn {
		t.Fatalf("committed attempt must not be withdrawn: withdrawn=%v err=%v", withdrawn, err)
	}
	if view.Attempts[0].Withdrawn || view.Attempts[0].Effect == "" {
		t.Fatalf("committed attempt was touched: %+v", view.Attempts[0])
	}
	if _, err := supervisor.ReleaseGate("hold"); err != nil {
		t.Fatalf("release gate: %v", err)
	}
	final := waitTerminal(t, supervisor, id)
	if final.Status != dispatch.Succeeded || len(final.Attempts) != 1 {
		t.Fatalf("committed execution must complete untouched: %s %+v", final.Status, final.Attempts)
	}
	if content := effectFile(t, root, id); content != "withdrawal payload" {
		t.Fatalf("committed effect content %q", content)
	}
}

// The old worker keeps its lane and worker slots until it physically exits;
// only then may the replacement take a workstation.
func TestWithdrawAttemptHoldsSlotUntilPhysicalExit(t *testing.T) {
	config := policy.Default()
	config.Workers = 1
	config.Lanes[policy.Regular] = policy.LaneLimits{Workers: 1, QueueLimit: 128}
	supervisor, root := startSupervisor(t, config)
	if _, err := supervisor.ArmGate("hold", 5000); err != nil {
		t.Fatalf("arm gate: %v", err)
	}
	id := submitJob(t, supervisor, gatedPublish("hold", work.GateBeforeEffect, true, 5000)).ID
	waitFor(t, "worker to park at the gate", func() bool { return parkedAt(supervisor, "hold") })

	if _, withdrawn, err := supervisor.WithdrawAttempt(id, 1); err != nil || !withdrawn {
		t.Fatalf("withdraw attempt: withdrawn=%v err=%v", withdrawn, err)
	}
	if _, err := supervisor.ReleaseGate("hold"); err != nil {
		t.Fatalf("release gate: %v", err)
	}
	final := waitTerminal(t, supervisor, id)
	if final.Status != dispatch.Succeeded || len(final.Attempts) != 2 {
		t.Fatalf("job should succeed via the replacement: %s %+v", final.Status, final.Attempts)
	}

	// With a single workstation the physical journal must show the old worker
	// finished before the replacement started: the slot is never shared.
	file, err := os.Open(filepath.Join(root, "attempts.jsonl"))
	if err != nil {
		t.Fatalf("open trace journal: %v", err)
	}
	defer file.Close()
	finishedOld, startedReplacement := -1, -1
	index := 0
	err = work.DecodeTrace(file, func(record work.Trace) error {
		switch {
		case record.Attempt == 1 && record.Phase == work.Finished && finishedOld < 0:
			finishedOld = index
		case record.Attempt == 2 && record.Phase == work.Started && startedReplacement < 0:
			startedReplacement = index
		}
		index++
		return nil
	})
	if err != nil {
		t.Fatalf("decode trace journal: %v", err)
	}
	if finishedOld < 0 || startedReplacement < 0 || finishedOld > startedReplacement {
		t.Fatalf("old worker must physically exit before the replacement starts: finished=%d started=%d",
			finishedOld, startedReplacement)
	}
	if got := supervisor.Overview().Counters.Released; got != 2 {
		t.Fatalf("both workers must be physically released, got %d", got)
	}
	if got := supervisor.Overview().Running; got != 0 {
		t.Fatalf("no worker may remain physically running, got %d", got)
	}
}

// When the remaining deadline cannot fit the backoff and minimum run budget,
// the withdrawal ends the job truthfully instead of scheduling a replacement.
func TestWithdrawAttemptWithExhaustedBudgetEndsTruthfully(t *testing.T) {
	config := policy.Default()
	config.Retry.BackoffMS = 4000
	supervisor, root := startSupervisor(t, config)
	if _, err := supervisor.ArmGate("hold", 10000); err != nil {
		t.Fatalf("arm gate: %v", err)
	}
	id := submitJob(t, supervisor, gatedPublish("hold", work.GateBeforeEffect, true, 2000)).ID
	waitFor(t, "worker to park at the gate", func() bool { return parkedAt(supervisor, "hold") })

	view, withdrawn, err := supervisor.WithdrawAttempt(id, 1)
	if err != nil || !withdrawn {
		t.Fatalf("withdraw attempt: withdrawn=%v err=%v", withdrawn, err)
	}
	if view.Status != dispatch.Failed || !strings.Contains(view.Reason, "remaining deadline cannot fit") {
		t.Fatalf("expected truthful budget failure, got %s (%s)", view.Status, view.Reason)
	}
	if _, err := supervisor.ReleaseGate("hold"); err != nil {
		t.Fatalf("release gate: %v", err)
	}
	if final := waitTerminal(t, supervisor, id); final.Status != dispatch.Failed || len(final.Attempts) != 1 {
		t.Fatalf("job must stay failed without a replacement: %s %+v", final.Status, final.Attempts)
	}
	if names, err := work.EffectIndex(root); err != nil || len(names) != 0 {
		t.Fatalf("no effect may be written: %v %v", names, err)
	}
}

// When the deadline already passed, the job has ended truthfully and a late
// withdrawal changes nothing.
func TestWithdrawAttemptAfterExpiryIsInert(t *testing.T) {
	supervisor, root := startSupervisor(t, policy.Default())
	if _, err := supervisor.ArmGate("hold", 5000); err != nil {
		t.Fatalf("arm gate: %v", err)
	}
	id := submitJob(t, supervisor, gatedPublish("hold", work.GateBeforeEffect, true, 60)).ID
	waitFor(t, "job to expire at the gate", func() bool {
		view, err := supervisor.Status("tester", id)
		return err == nil && view.Status == dispatch.Expired
	})
	view, withdrawn, err := supervisor.WithdrawAttempt(id, 1)
	if err != nil || withdrawn {
		t.Fatalf("withdrawal after expiry must be inert: withdrawn=%v err=%v", withdrawn, err)
	}
	if view.Status != dispatch.Expired {
		t.Fatalf("expired job must stay expired, got %s", view.Status)
	}
	if _, err := supervisor.ReleaseGate("hold"); err != nil {
		t.Fatalf("release gate: %v", err)
	}
	if final := waitTerminal(t, supervisor, id); final.Status != dispatch.Expired {
		t.Fatalf("job must stay expired, got %s", final.Status)
	}
	if names, err := work.EffectIndex(root); err != nil || len(names) != 0 {
		t.Fatalf("no effect may be written: %v %v", names, err)
	}
}

// Withdrawing the replacement itself consumes the last retry and ends the
// job truthfully; no third attempt is scheduled.
func TestWithdrawAttemptWithSpentRetryEndsTruthfully(t *testing.T) {
	supervisor, root := startSupervisor(t, policy.Default())
	if _, err := supervisor.ArmGate("hold", 5000); err != nil {
		t.Fatalf("arm gate: %v", err)
	}
	request := gatedPublish("hold", work.GateBeforeEffect, true, 5000)
	request.Work.FailFirst = true
	id := submitJob(t, supervisor, request).ID
	waitFor(t, "second attempt to park at the gate", func() bool {
		view, err := supervisor.Status("tester", id)
		return err == nil && view.Status == dispatch.Running && len(view.Attempts) == 2 && parkedAt(supervisor, "hold")
	})

	view, withdrawn, err := supervisor.WithdrawAttempt(id, 2)
	if err != nil || !withdrawn {
		t.Fatalf("withdraw attempt: withdrawn=%v err=%v", withdrawn, err)
	}
	if view.Status != dispatch.Failed || !strings.Contains(view.Reason, "retry was already spent") {
		t.Fatalf("expected truthful retry exhaustion, got %s (%s)", view.Status, view.Reason)
	}
	if _, err := supervisor.ReleaseGate("hold"); err != nil {
		t.Fatalf("release gate: %v", err)
	}
	final := waitTerminal(t, supervisor, id)
	if final.Status != dispatch.Failed || len(final.Attempts) != 2 || !final.Attempts[1].Withdrawn {
		t.Fatalf("job must stay failed with the second attempt withdrawn: %s %+v", final.Status, final.Attempts)
	}
	if names, err := work.EffectIndex(root); err != nil || len(names) != 0 {
		t.Fatalf("no effect may be written: %v %v", names, err)
	}
}

// The automatic retry path is unchanged by the per-attempt bookkeeping.
func TestAutomaticRetryStillWorks(t *testing.T) {
	supervisor, root := startSupervisor(t, policy.Default())
	request := dispatch.Request{
		Channel: policy.Standard, DeadlineMS: 5000, Retry: true,
		Work: work.Spec{Operation: work.Publish, Input: "retry payload", FailFirst: true},
	}
	id := submitJob(t, supervisor, request).ID
	final := waitTerminal(t, supervisor, id)
	if final.Status != dispatch.Succeeded || len(final.Attempts) != 2 {
		t.Fatalf("automatic retry should succeed on the second attempt: %s %+v", final.Status, final.Attempts)
	}
	if final.Attempts[0].Result == nil || final.Attempts[0].Result.Code != work.Temporary {
		t.Fatalf("first attempt must fail temporarily: %+v", final.Attempts[0])
	}
	if content := effectFile(t, root, id); content != "retry payload" {
		t.Fatalf("effect content %q", content)
	}
}
