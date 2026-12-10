package dispatch

import (
	"testing"
	"time"

	"timerwicket/internal/observe"
	"timerwicket/internal/policy"
	"timerwicket/internal/timing"
	"timerwicket/internal/work"
)

func newTestSupervisor(t *testing.T) *Supervisor {
	t.Helper()
	clock := timing.NewClock(64)
	events := observe.NewRing(256)
	supervisor, err := New(clock, policy.Default(), t.TempDir(), events)
	if err != nil {
		t.Fatalf("supervisor: %v", err)
	}
	t.Cleanup(func() { _ = supervisor.Close() })
	return supervisor
}

func waitCondition(t *testing.T, supervisor *Supervisor, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		if condition() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("condition was not reached before timeout")
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func gatedRequest(channel policy.Channel, token, gate string) Request {
	return Request{
		Token: token, Channel: channel, DeadlineMS: 30000,
		Work: work.Spec{Operation: work.Wait, WorkMS: 5, Gate: gate, GatePhase: work.GateBeforeResult},
	}
}

func mustSubmit(t *testing.T, supervisor *Supervisor, owner string, request Request) View {
	t.Helper()
	view, duplicate, err := supervisor.Submit(owner, request)
	if err != nil || duplicate {
		t.Fatalf("submit %s: duplicate=%v err=%v", request.Token, duplicate, err)
	}
	return view
}

func routeStandardToHigh(t *testing.T, supervisor *Supervisor) uint64 {
	t.Helper()
	generation := supervisor.Policy().Generation
	result, err := supervisor.Apply(policy.Patch{
		Expected: generation, Reason: "move standard to high",
		Routes: map[policy.Channel]policy.Lane{policy.Standard: policy.High},
	})
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	return result.Revision.Generation
}

func laneRunning(supervisor *Supervisor, lane policy.Lane) int {
	return supervisor.Overview().Lanes[lane].Running
}

// widenHighLane gives the high lane three workers so one unreserved slot can
// stay occupied while reserved behavior is observed deterministically.
func widenHighLane(t *testing.T, supervisor *Supervisor) uint64 {
	t.Helper()
	generation := supervisor.Policy().Generation
	config := supervisor.Policy().Config
	high := config.Lanes[policy.High]
	high.Workers = 3
	workers := 6
	result, err := supervisor.Apply(policy.Patch{
		Expected: generation, Reason: "widen high lane", Workers: &workers,
		Lanes:  map[policy.Lane]policy.LaneLimits{policy.High: high},
		Routes: map[policy.Channel]policy.Lane{policy.Standard: policy.High},
	})
	if err != nil {
		t.Fatalf("apply widen: %v", err)
	}
	return result.Revision.Generation
}

// A reservation offers the next freed slots to the target channel's queued
// requests before other channels, even when they queue later.
func TestReservationPrioritizesTargetChannel(t *testing.T) {
	supervisor := newTestSupervisor(t)
	generation := widenHighLane(t, supervisor)

	// One long-running urgent job permanently occupies the unreserved slot.
	if _, err := supervisor.ArmGate("anchor", 30000); err != nil {
		t.Fatal(err)
	}
	anchor := mustSubmit(t, supervisor, "owner", gatedRequest(policy.Urgent, "anchor", "anchor"))
	waitCondition(t, supervisor, func() bool {
		view, _ := supervisor.Status("", anchor.ID)
		return view.Status == Running
	})
	// Two more urgent jobs fill the remaining two workers of the high lane.
	// Separate gates let the test free a single slot at a time, so the
	// reservation's priority can be observed without a second free slot.
	if _, err := supervisor.ArmGate("fill-a", 30000); err != nil {
		t.Fatal(err)
	}
	if _, err := supervisor.ArmGate("fill-b", 30000); err != nil {
		t.Fatal(err)
	}
	fillA := mustSubmit(t, supervisor, "owner", gatedRequest(policy.Urgent, "u1", "fill-a"))
	fillB := mustSubmit(t, supervisor, "owner", gatedRequest(policy.Urgent, "u2", "fill-b"))
	waitCondition(t, supervisor, func() bool { return laneRunning(supervisor, policy.High) == 3 })

	if _, err := supervisor.Reserve(ReserveRequest{
		Expected: generation, Channel: policy.Standard, Slots: 1, Reason: "keep standard slot",
	}); err != nil {
		t.Fatalf("reserve: %v", err)
	}
	if _, err := supervisor.ArmGate("hold", 30000); err != nil {
		t.Fatal(err)
	}
	queuedUrgent := mustSubmit(t, supervisor, "owner", gatedRequest(policy.Urgent, "u3", "hold"))
	queuedStandard := mustSubmit(t, supervisor, "owner", gatedRequest(policy.Standard, "s1", "hold"))

	// Free exactly one worker: it must go to the reserved standard request,
	// not the earlier urgent one, while the anchor holds the unreserved slot.
	if _, err := supervisor.ReleaseGate("fill-a"); err != nil {
		t.Fatal(err)
	}
	waitCondition(t, supervisor, func() bool {
		standard, _ := supervisor.Status("", queuedStandard.ID)
		return standard.Status == Running
	})
	urgent, _ := supervisor.Status("", queuedUrgent.ID)
	if urgent.Status != Queued {
		t.Fatalf("urgent job consumed a reserved slot: status=%s", urgent.Status)
	}
	overview := supervisor.Overview()
	if overview.Running > overview.Workers {
		t.Fatalf("in-flight %d exceeds worker count %d", overview.Running, overview.Workers)
	}
	if overview.Lanes[policy.High].ReservedSlots != 0 || overview.Lanes[policy.High].ReservedHeld != 1 {
		t.Fatalf("reserved slot accounting wrong: %+v", overview.Lanes[policy.High])
	}

	if _, err := supervisor.ReleaseGate("hold"); err != nil {
		t.Fatal(err)
	}
	waitCondition(t, supervisor, func() bool {
		view, _ := supervisor.Status("", queuedUrgent.ID)
		return view.Status == Succeeded
	})
	if _, err := supervisor.ReleaseGate("fill-b"); err != nil {
		t.Fatal(err)
	}
	if _, err := supervisor.ReleaseGate("anchor"); err != nil {
		t.Fatal(err)
	}
	waitCondition(t, supervisor, func() bool {
		view, _ := supervisor.Status("", anchor.ID)
		return view.Status.Terminal()
	})
	waitCondition(t, supervisor, func() bool {
		view, _ := supervisor.Status("", fillA.ID)
		return view.Status.Terminal()
	})
	waitCondition(t, supervisor, func() bool {
		view, _ := supervisor.Status("", fillB.ID)
		return view.Status.Terminal()
	})
}

// The unreserved remainder of a lane stays available to every other channel.
func TestReservationKeepsUnreservedSlotsOpen(t *testing.T) {
	supervisor := newTestSupervisor(t)
	generation := routeStandardToHigh(t, supervisor)
	if _, err := supervisor.Reserve(ReserveRequest{
		Expected: generation, Channel: policy.Standard, Slots: 1, Reason: "one for standard",
	}); err != nil {
		t.Fatalf("reserve: %v", err)
	}
	if _, err := supervisor.ArmGate("g", 30000); err != nil {
		t.Fatal(err)
	}
	firstUrgent := mustSubmit(t, supervisor, "owner", gatedRequest(policy.Urgent, "u1", "g"))
	waitCondition(t, supervisor, func() bool {
		view, _ := supervisor.Status("", firstUrgent.ID)
		return view.Status == Running
	})
	secondUrgent := mustSubmit(t, supervisor, "owner", gatedRequest(policy.Urgent, "u2", "g"))
	standard := mustSubmit(t, supervisor, "owner", gatedRequest(policy.Standard, "s1", "g"))
	waitCondition(t, supervisor, func() bool {
		view, _ := supervisor.Status("", standard.ID)
		return view.Status == Running
	})
	blocked, _ := supervisor.Status("", secondUrgent.ID)
	if blocked.Status != Queued {
		t.Fatalf("second urgent job should wait for the reserved slot: %s", blocked.Status)
	}
	overview := supervisor.Overview()
	if overview.Running > overview.Workers || overview.Lanes[policy.High].Running > 2 {
		t.Fatalf("reservation exceeded capacity: %+v", overview.Lanes[policy.High])
	}
	if _, err := supervisor.ReleaseGate("g"); err != nil {
		t.Fatal(err)
	}
	waitCondition(t, supervisor, func() bool {
		view, _ := supervisor.Status("", secondUrgent.ID)
		return view.Status.Terminal()
	})
}

// Attempts already in flight settle on the lane where they started.
func TestInFlightAttemptStaysOnOriginalLane(t *testing.T) {
	supervisor := newTestSupervisor(t)
	if _, err := supervisor.ArmGate("g", 30000); err != nil {
		t.Fatal(err)
	}
	job := mustSubmit(t, supervisor, "owner", gatedRequest(policy.Standard, "s1", "g"))
	waitCondition(t, supervisor, func() bool {
		view, _ := supervisor.Status("", job.ID)
		return view.Status == Running
	})
	routeStandardToHigh(t, supervisor)
	view, _ := supervisor.Status("", job.ID)
	if view.Lane != policy.Regular || len(view.Attempts) != 1 || view.Attempts[0].Lane != policy.Regular {
		t.Fatalf("running attempt was remapped: lane=%s attempts=%+v", view.Lane, view.Attempts)
	}
	if _, err := supervisor.ReleaseGate("g"); err != nil {
		t.Fatal(err)
	}
	waitCondition(t, supervisor, func() bool {
		final, _ := supervisor.Status("", job.ID)
		return final.Status == Succeeded
	})
	final, _ := supervisor.Status("", job.ID)
	if final.Attempts[0].Lane != policy.Regular {
		t.Fatalf("attempt lane changed after settlement: %s", final.Attempts[0].Lane)
	}
}

// Generation fencing blocks delayed older adjustments from reclaiming slots
// that newer revisions already decided.
func TestReservationGenerationFencing(t *testing.T) {
	supervisor := newTestSupervisor(t)
	stale := supervisor.Policy().Generation
	current := routeStandardToHigh(t, supervisor)
	if current == stale {
		t.Fatal("expected a new policy generation")
	}
	if _, err := supervisor.Reserve(ReserveRequest{
		Expected: stale, Channel: policy.Standard, Slots: 1, Reason: "late request",
	}); ErrorKind(err) != "conflict" {
		t.Fatalf("stale reserve error kind = %q", ErrorKind(err))
	}
	held, err := supervisor.Reserve(ReserveRequest{
		Expected: current, Channel: policy.Standard, Slots: 1, Reason: "current request",
	})
	if err != nil {
		t.Fatalf("current reserve: %v", err)
	}
	if _, err := supervisor.WithdrawReservation(WithdrawReservationRequest{
		Expected: stale, ReservationID: held.ID, Reason: "late withdrawal",
	}); ErrorKind(err) != "conflict" {
		t.Fatalf("stale withdrawal error kind = %q", ErrorKind(err))
	}
	if page := supervisor.Reservations(); len(page.Reservations) != 1 {
		t.Fatalf("stale requests changed reservation state: %+v", page.Reservations)
	}
}

// Rollback emits a fresh revision and revokes reservations that no longer
// match routing; reservations matching the new routing survive.
func TestRollbackRevokesMismatchedReservations(t *testing.T) {
	supervisor := newTestSupervisor(t)
	generation := routeStandardToHigh(t, supervisor)
	held, err := supervisor.Reserve(ReserveRequest{
		Expected: generation, Channel: policy.Standard, Slots: 1, Reason: "before rollback",
	})
	if err != nil {
		t.Fatalf("reserve: %v", err)
	}
	restored, err := supervisor.Rollback(generation, 1, "undo route change")
	if err != nil {
		t.Fatalf("rollback: %v", err)
	}
	if restored.Revision.Generation <= generation {
		t.Fatalf("rollback did not emit a new revision: %d", restored.Revision.Generation)
	}
	if page := supervisor.Reservations(); len(page.Reservations) != 0 {
		t.Fatalf("mismatched reservation survived rollback: %+v", page.Reservations)
	}
	recreated, err := supervisor.Reserve(ReserveRequest{
		Expected: restored.Revision.Generation, Channel: policy.Standard, Slots: 1, Reason: "after rollback",
	})
	if err != nil {
		t.Fatalf("reserve after rollback: %v", err)
	}
	if recreated.Lane != policy.Regular {
		t.Fatalf("new reservation should follow restored route, got %s", recreated.Lane)
	}
	if held.ID == recreated.ID {
		t.Fatal("revoked reservation identity was reused")
	}
}

// Withdrawal takes effect immediately while jobs already launched through the
// reservation keep running to completion on their original lane.
func TestWithdrawFreesReservedSlotsOnline(t *testing.T) {
	supervisor := newTestSupervisor(t)
	generation := routeStandardToHigh(t, supervisor)
	held, err := supervisor.Reserve(ReserveRequest{
		Expected: generation, Channel: policy.Standard, Slots: 1, Reason: "one slot",
	})
	if err != nil {
		t.Fatalf("reserve: %v", err)
	}
	if _, err := supervisor.ArmGate("g", 30000); err != nil {
		t.Fatal(err)
	}
	running := mustSubmit(t, supervisor, "owner", gatedRequest(policy.Standard, "s1", "g"))
	waitCondition(t, supervisor, func() bool {
		view, _ := supervisor.Status("", running.ID)
		return view.Status == Running
	})
	if _, err := supervisor.WithdrawReservation(WithdrawReservationRequest{
		Expected: generation, ReservationID: held.ID, Reason: "operator withdraw",
	}); err != nil {
		t.Fatalf("withdraw: %v", err)
	}
	if page := supervisor.Reservations(); len(page.Reservations) != 0 {
		t.Fatalf("withdrawal did not remove reservation: %+v", page.Reservations)
	}
	launched, _ := supervisor.Status("", running.ID)
	if launched.Status != Running || launched.Lane != policy.High {
		t.Fatalf("reserved job was disturbed by withdrawal: %+v", launched)
	}
	other := mustSubmit(t, supervisor, "owner", gatedRequest(policy.Urgent, "u1", "g"))
	waitCondition(t, supervisor, func() bool {
		view, _ := supervisor.Status("", other.ID)
		return view.Status == Running
	})
	if _, err := supervisor.ReleaseGate("g"); err != nil {
		t.Fatal(err)
	}
	waitCondition(t, supervisor, func() bool {
		first, _ := supervisor.Status("", running.ID)
		second, _ := supervisor.Status("", other.ID)
		return first.Status == Succeeded && second.Status == Succeeded
	})
}

// A reservation whose slots are all handed out remains visible until the last
// occupying attempt physically completes, then settles on its own.
func TestConsumedReservationSettlesAtPhysicalCompletion(t *testing.T) {
	supervisor := newTestSupervisor(t)
	generation := routeStandardToHigh(t, supervisor)
	if _, err := supervisor.Reserve(ReserveRequest{
		Expected: generation, Channel: policy.Standard, Slots: 1, Reason: "single slot",
	}); err != nil {
		t.Fatalf("reserve: %v", err)
	}
	if _, err := supervisor.ArmGate("g", 30000); err != nil {
		t.Fatal(err)
	}
	job := mustSubmit(t, supervisor, "owner", gatedRequest(policy.Standard, "s1", "g"))
	waitCondition(t, supervisor, func() bool {
		view, _ := supervisor.Status("", job.ID)
		return view.Status == Running
	})
	page := supervisor.Reservations()
	if len(page.Reservations) != 1 || page.Reservations[0].Remaining != 0 ||
		page.Reservations[0].Held != 1 || page.Reservations[0].State != reservationConsumed {
		t.Fatalf("unexpected consumed reservation view: %+v", page.Reservations)
	}
	overview := supervisor.Overview()
	if overview.Lanes[policy.High].ReservedSlots != 0 || overview.Lanes[policy.High].ReservedHeld != 1 {
		t.Fatalf("held slot not reported: %+v", overview.Lanes[policy.High])
	}
	if _, err := supervisor.ReleaseGate("g"); err != nil {
		t.Fatal(err)
	}
	waitCondition(t, supervisor, func() bool { return len(supervisor.Reservations().Reservations) == 0 })
	overview = supervisor.Overview()
	if overview.Lanes[policy.High].ReservedHeld != 0 {
		t.Fatalf("held slot was not released: %+v", overview.Lanes[policy.High])
	}
	ledger, err := supervisor.Ledger(LedgerFilter{Channel: policy.Standard})
	if err != nil {
		t.Fatalf("ledger: %v", err)
	}
	for _, entry := range ledger.Entries {
		if entry.ReservationID != 0 {
			t.Fatalf("settled job still carries reservation id: %+v", entry)
		}
	}
}

// One channel cannot hold two overlapping reservations for the same lane, and
// an apply that reroutes the channel revokes the reservation automatically.
func TestDuplicateAndRerouteRevocation(t *testing.T) {
	supervisor := newTestSupervisor(t)
	generation := routeStandardToHigh(t, supervisor)
	request := ReserveRequest{Expected: generation, Channel: policy.Standard, Slots: 1, Reason: "first"}
	if _, err := supervisor.Reserve(request); err != nil {
		t.Fatalf("reserve: %v", err)
	}
	duplicate, err := supervisor.Reserve(request)
	if ErrorKind(err) != "conflict" {
		t.Fatalf("duplicate reservation kind = %q (reply %+v)", ErrorKind(err), duplicate)
	}
	next, err := supervisor.Apply(policy.Patch{
		Expected: generation, Reason: "send standard back to regular",
		Routes: map[policy.Channel]policy.Lane{policy.Standard: policy.Regular},
	})
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if page := supervisor.Reservations(); len(page.Reservations) != 0 {
		t.Fatalf("reroute did not revoke reservation: %+v", page.Reservations)
	}
	if _, err := supervisor.Reserve(ReserveRequest{
		Expected: next.Revision.Generation, Channel: policy.Standard, Slots: 1, Reason: "new lane",
	}); err != nil {
		t.Fatalf("reserve after reroute: %v", err)
	}
}

// A retry physically releases the first attempt's reserved slot before the
// second attempt waits/runs, so reservation accounting never goes negative.
func TestRetryReleasesReservedSlotAtPhysicalCompletion(t *testing.T) {
	supervisor := newTestSupervisor(t)
	generation := routeStandardToHigh(t, supervisor)
	if _, err := supervisor.Reserve(ReserveRequest{
		Expected: generation, Channel: policy.Standard, Slots: 1, Reason: "retry slot",
	}); err != nil {
		t.Fatalf("reserve: %v", err)
	}
	retryRequest := Request{
		Token: "retry-job", Channel: policy.Standard, DeadlineMS: 30000, Retry: true,
		Work: work.Spec{Operation: work.Wait, WorkMS: 5, FailFirst: true},
	}
	job := mustSubmit(t, supervisor, "owner", retryRequest)
	waitCondition(t, supervisor, func() bool {
		view, _ := supervisor.Status("", job.ID)
		return view.Status == Succeeded && len(view.Attempts) == 2
	})
	// The one-slot reservation must have settled without leaking held slots.
	waitCondition(t, supervisor, func() bool { return len(supervisor.Reservations().Reservations) == 0 })
	overview := supervisor.Overview()
	if overview.Lanes[policy.High].ReservedHeld != 0 || overview.Lanes[policy.High].ReservedSlots != 0 {
		t.Fatalf("reservation accounting leaked across retry: %+v", overview.Lanes[policy.High])
	}
}

// Canceling a job that holds a reserved slot releases the slot when its worker
// physically winds down, matching the normal slot-release contract.
func TestCancelReleasesHeldReservedSlot(t *testing.T) {
	supervisor := newTestSupervisor(t)
	generation := routeStandardToHigh(t, supervisor)
	if _, err := supervisor.Reserve(ReserveRequest{
		Expected: generation, Channel: policy.Standard, Slots: 1, Reason: "cancel slot",
	}); err != nil {
		t.Fatalf("reserve: %v", err)
	}
	if _, err := supervisor.ArmGate("g", 30000); err != nil {
		t.Fatal(err)
	}
	job := mustSubmit(t, supervisor, "owner", gatedRequest(policy.Standard, "s1", "g"))
	waitCondition(t, supervisor, func() bool {
		view, _ := supervisor.Status("", job.ID)
		return view.Status == Running
	})
	if _, accepted, err := supervisor.Cancel("owner", job.ID); err != nil || !accepted {
		t.Fatalf("cancel accepted=%v err=%v", accepted, err)
	}
	waitCondition(t, supervisor, func() bool {
		view, _ := supervisor.Status("", job.ID)
		return view.Status == Canceled
	})
	waitCondition(t, supervisor, func() bool { return len(supervisor.Reservations().Reservations) == 0 })
	if overview := supervisor.Overview(); overview.Lanes[policy.High].ReservedHeld != 0 {
		t.Fatalf("held reserved slot survived cancel: %+v", overview.Lanes[policy.High])
	}
}
