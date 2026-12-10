package dispatch

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"timerwicket/internal/observe"
	"timerwicket/internal/policy"
	"timerwicket/internal/timing"
	"timerwicket/internal/work"
)

func agentCheckSupervisor(t *testing.T, cfg policy.Config) *Supervisor {
	t.Helper()
	clock := timing.NewClock(8)
	s, err := New(clock, cfg, t.TempDir(), observe.NewRing(64))
	if err != nil {
		t.Fatalf("New supervisor: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func agentCheckPausedReviewConfig() policy.Config {
	cfg := policy.Default()
	cfg.Lanes[policy.Regular] = policy.LaneLimits{Workers: 2, Paused: true, QueueLimit: 128}
	cfg.Lanes[policy.High] = policy.LaneLimits{Workers: 2, Paused: true, QueueLimit: 128}
	return cfg
}

func agentCheckSubmit(t *testing.T, s *Supervisor, owner, token string, channel policy.Channel, deadlineMS int64, workMS int64) uint64 {
	t.Helper()
	view, _, err := s.Submit(owner, Request{
		Token: token, Channel: channel, DeadlineMS: deadlineMS,
		Work: work.Spec{Operation: work.Wait, WorkMS: workMS},
	})
	if err != nil {
		t.Fatalf("submit %s: %v", token, err)
	}
	return view.ID
}

// TestAgentLedgerSessionFreezesFirstPageAccount is the core requirement:
// pages continued after cancel / route change / new submissions read the exact
// account captured at first page, including remaining margin, attribution and
// blocking reason; a fresh view sees the latest state.
func TestAgentLedgerSessionFreezesFirstPageAccount(t *testing.T) {
	s := agentCheckSupervisor(t, agentCheckPausedReviewConfig())
	const owner = "reviewer"
	for i := 1; i <= 6; i++ {
		agentCheckSubmit(t, s, owner, strings.Repeat("j", i), policy.Standard, 60000, 1000)
	}

	first, err := s.Ledger(LedgerFilter{Limit: 2})
	if err != nil {
		t.Fatalf("first ledger page: %v", err)
	}
	if first.Session == nil || first.Session.ID == "" {
		t.Fatalf("first page missing session descriptor: %+v", first)
	}
	id := first.Session.ID
	if first.Selected != 6 || !first.More || len(first.Entries) != 2 {
		t.Fatalf("first page shape = selected %d more %v entries %d", first.Selected, first.More, len(first.Entries))
	}
	if first.PolicyGeneration != 1 || first.Reading.Tick <= 0 {
		t.Fatalf("first page reading/generation = %+v gen %d", first.Reading, first.PolicyGeneration)
	}
	if first.Next.Session != id || first.Next.Job != first.Entries[1].Cursor.Job {
		t.Fatalf("next cursor = %+v, last row = %+v", first.Next, first.Entries[1].Cursor)
	}
	for _, row := range first.Entries {
		if row.Owner != owner || row.State != Queued || row.Capacity != "paused" {
			t.Fatalf("first-row attribution/reason wrong: %+v", row)
		}
		if row.BookedLane != policy.Regular || row.PolicyRoute != policy.Regular {
			t.Fatalf("frozen routing attribution wrong: booked=%s route=%s", row.BookedLane, row.PolicyRoute)
		}
		if row.RemainingNS <= 0 {
			t.Fatalf("frozen remaining must be positive: %+v", row)
		}
	}

	// The complete account retained at opening time, in deadline order.
	stored := s.ledger.Get(id)
	if stored == nil || len(stored.Entries) != 6 {
		t.Fatalf("retained account missing: %+v", stored)
	}
	want := append([]LedgerEntry(nil), stored.Entries...)
	frozenReading := first.Reading

	// --- Mutations while the reviewer is between pages ---
	canceledID := want[0].Cursor.Job
	if _, accepted, err := s.Cancel(owner, canceledID); err != nil || !accepted {
		t.Fatalf("cancel %d: accepted=%v err=%v", canceledID, accepted, err)
	}
	if _, err := s.Apply(policy.Patch{
		Expected: 1, Reason: "agent review route change",
		Routes: map[policy.Channel]policy.Lane{policy.Standard: policy.High},
	}); err != nil {
		t.Fatalf("route apply: %v", err)
	}
	for i := 7; i <= 9; i++ {
		agentCheckSubmit(t, s, owner, strings.Repeat("n", i), policy.Standard, 60000, 1000)
	}

	// Continue the same viewing session through all pages (limit 2).
	var got []LedgerEntry
	page := first
	for {
		if page.Reading.Tick != frozenReading.Tick {
			t.Fatalf("page reading mutated: %d != frozen %d", page.Reading.Tick, frozenReading.Tick)
		}
		if page.PolicyGeneration != 1 {
			t.Fatalf("session page generation mutated to %d", page.PolicyGeneration)
		}
		got = append(got, page.Entries...)
		if !page.More {
			break
		}
		page, err = s.Ledger(LedgerFilter{Session: id, After: page.Next, Limit: 2})
		if err != nil {
			t.Fatalf("continue session %s: %v", id, err)
		}
	}
	if len(got) != len(want) {
		t.Fatalf("frozen account delivered %d rows, want %d", len(got), len(want))
	}
	seen := map[uint64]bool{}
	for i, row := range got {
		if seen[row.Cursor.Job] {
			t.Fatalf("duplicate job %d in session pages", row.Cursor.Job)
		}
		seen[row.Cursor.Job] = true
		// Page copies stamp the session id into the cursor; compare the
		// frozen account without that delivery-only mark.
		row.Cursor.Session = ""
		got[i] = row
		if !reflect.DeepEqual(got[i], want[i]) {
			t.Fatalf("row %d mutated between first page and continuation:\n got=%+v\nwant=%+v", i, got[i], want[i])
		}
	}

	// Re-reading page one of the same observation after mutations is byte-for
	// byte the original first page (including frozen remaining_ns).
	reread, err := s.Ledger(LedgerFilter{Session: id, Limit: 2})
	if err != nil {
		t.Fatalf("reread first page: %v", err)
	}
	if !reflect.DeepEqual(reread.Entries, first.Entries) {
		t.Fatalf("old first page mutated:\n got=%+v\nwant=%+v", reread.Entries, first.Entries)
	}

	// The frozen row of the canceled job still reports the opening state.
	canceledFrozen := want[0]
	if canceledFrozen.State != Queued || canceledFrozen.Capacity != "paused" {
		t.Fatalf("frozen canceled row changed: %+v", canceledFrozen)
	}

	// A brand-new view reflects the latest state: canceled job gone, three
	// new jobs present, route change visible.
	fresh, err := s.Ledger(LedgerFilter{Live: true, Limit: 128})
	if err != nil {
		t.Fatalf("fresh live ledger: %v", err)
	}
	if fresh.PolicyGeneration != 2 {
		t.Fatalf("fresh generation = %d, want 2", fresh.PolicyGeneration)
	}
	liveIDs := map[uint64]LedgerEntry{}
	for _, row := range fresh.Entries {
		liveIDs[row.Cursor.Job] = row
	}
	if _, ok := liveIDs[canceledID]; ok {
		t.Fatalf("canceled job %d still in fresh live ledger", canceledID)
	}
	for _, id := range []uint64{7, 8, 9} {
		if _, ok := liveIDs[id]; !ok {
			t.Fatalf("new job %d missing from fresh view", id)
		}
	}
	for _, row := range fresh.Entries {
		if row.Channel == policy.Standard {
			if row.BookedLane != policy.High || row.PolicyRoute != policy.High {
				t.Fatalf("live route not reflected: %+v", row)
			}
		}
	}

	// Continuation with different filters is explicitly rejected.
	if _, err := s.Ledger(LedgerFilter{Session: id, Channel: policy.Urgent, Limit: 2}); !agentCheckIsCode(err, CodeLedgerFilterMismatch) {
		t.Fatalf("channel mismatch error = %v", err)
	}
	if _, err := s.ResumeLedger(id, LedgerFilter{Lane: policy.Bulk, Limit: 2}); !agentCheckIsCode(err, CodeLedgerFilterMismatch) {
		t.Fatalf("lane mismatch error = %v", err)
	}
	if _, err := s.Ledger(LedgerFilter{Session: id, State: Running, Limit: 2}); !agentCheckIsCode(err, CodeLedgerFilterMismatch) {
		t.Fatalf("state mismatch error = %v", err)
	}
	// A cursor that is not a row of the observation is rejected.
	if _, err := s.ResumeLedger(id, LedgerFilter{After: LedgerCursor{Deadline: 1 << 60, Job: 424242}, Limit: 2}); !agentCheckIsCode(err, CodeLedgerCursorInvalid) {
		t.Fatalf("bogus cursor error = %v", err)
	}
	// Explicit release invalidates the observation.
	if ok, err := s.CloseLedger(id); err != nil || !ok {
		t.Fatalf("close = %v, %v", ok, err)
	}
	if _, err := s.Ledger(LedgerFilter{Session: id}); !agentCheckIsCode(err, CodeLedgerObservationExpired) {
		t.Fatalf("resume after close error = %v", err)
	}
	if ok, _ := s.CloseLedger(id); ok {
		t.Fatal("closing an already released view should report false")
	}

	// Scheduling still advances: unpause the high lane the batch was remapped
	// into and let one frozen-batch job run to completion.
	if _, err := s.Apply(policy.Patch{
		Expected: 2, Reason: "agent unpause high",
		Lanes: map[policy.Lane]policy.LaneLimits{
			policy.High: {Workers: 2, Paused: false, QueueLimit: 128},
		},
	}); err != nil {
		t.Fatalf("unpause: %v", err)
	}
	waitCtx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	final, err := s.Wait(waitCtx, owner, want[1].Cursor.Job)
	if err != nil {
		t.Fatalf("wait for remapped job: %v", err)
	}
	if final.Status != Succeeded {
		t.Fatalf("remapped job ended as %s reason=%s", final.Status, final.Reason)
	}
	// The retained account is still the opening account after execution.
	if got := s.ledger.Get(id); got != nil {
		t.Fatal("closed session should be gone from the store")
	}
}

func agentCheckIsCode(err error, code string) bool {
	var typed *Error
	if errors.As(err, &typed) {
		return typed.Kind == code
	}
	return false
}

// TestAgentLedgerRetentionBounded verifies finite retention with LRU eviction
// and TTL expiry, and that evicted observations are rejected explicitly.
func TestAgentLedgerRetentionBounded(t *testing.T) {
	cfg := policy.Default()
	s := agentCheckSupervisor(t, cfg)
	s.ledger = newLedgerStore(s.clock, 3, time.Minute)

	agentCheckSubmit(t, s, "ret", "a", policy.Standard, 5000, 5)
	agentCheckSubmit(t, s, "ret", "b", policy.Urgent, 5000, 5)

	ids := make([]string, 0, 5)
	for i := 0; i < 5; i++ {
		page, err := s.OpenLedger(LedgerFilter{Limit: 1})
		if err != nil {
			t.Fatalf("open %d: %v", i, err)
		}
		ids = append(ids, page.Session.ID)
	}
	if got := s.ledger.Len(); got != 3 {
		t.Fatalf("retained views = %d, want 3", got)
	}
	stats := s.LedgerRetention()
	if stats.MaxViews != 3 || stats.Views != 3 || stats.Entries == 0 {
		t.Fatalf("retention stats = %+v", stats)
	}
	// LRU evicted the two oldest.
	for _, old := range ids[:2] {
		if _, err := s.Ledger(LedgerFilter{Session: old}); !agentCheckIsCode(err, CodeLedgerObservationExpired) {
			t.Fatalf("old view %s resume err = %v", old, err)
		}
	}
	for _, keep := range ids[2:] {
		page, err := s.Ledger(LedgerFilter{Session: keep, Limit: 1})
		if err != nil {
			t.Fatalf("retained view %s should continue: %v", keep, err)
		}
		if page.Session == nil || page.Session.ID != keep {
			t.Fatalf("resume %s returned %+v", keep, page.Session)
		}
	}
	// Listing reports only retained observations.
	list := s.LedgerViews()
	if list.Retained != 3 || len(list.Views) != 3 {
		t.Fatalf("view list = %+v", list)
	}

	// TTL expiry is enforced on access and by explicit pruning.
	ttlStore := newLedgerStore(s.clock, 8, 40*time.Millisecond)
	expiring := ttlStore.Create(LedgerSelection{}, s.clock.Read(), 1, []LedgerEntry{{
		Cursor: LedgerCursor{Deadline: 1, Job: 1}, State: Queued, Capacity: "eligible",
	}})
	time.Sleep(70 * time.Millisecond)
	if ttlStore.Get(expiring.ID) != nil {
		t.Fatal("TTL-expired observation still returned")
	}

	pruneStore := newLedgerStore(s.clock, 8, 40*time.Millisecond)
	pruning := pruneStore.Create(LedgerSelection{}, s.clock.Read(), 1, nil)
	time.Sleep(70 * time.Millisecond)
	if removed := pruneStore.Prune(); removed != 1 {
		t.Fatalf("prune removed %d, want 1", removed)
	}
	if pruneStore.Get(pruning.ID) != nil {
		t.Fatal("pruned observation still returned")
	}
}

// TestAgentLedgerChurnKeepsSchedulerRunning proves retention bookkeeping and
// repeated session opens never stall dispatch.
func TestAgentLedgerChurnKeepsSchedulerRunning(t *testing.T) {
	s := agentCheckSupervisor(t, policy.Default())
	for i := 0; i < 48; i++ {
		if _, err := s.OpenLedger(LedgerFilter{Limit: 1}); err != nil {
			t.Fatalf("churn open %d: %v", i, err)
		}
	}
	if got := s.ledger.Len(); got > DefaultLedgerMaxViews {
		t.Fatalf("retention grew unbounded: %d", got)
	}
	id := agentCheckSubmit(t, s, "churn", "live-job", policy.Background, 5000, 20)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	final, err := s.Wait(ctx, "churn", id)
	if err != nil {
		t.Fatalf("scheduler did not complete job under retention churn: %v", err)
	}
	if final.Status != Succeeded {
		t.Fatalf("job status = %s", final.Status)
	}
}

// TestAgentLedgerLiveModeRemainsLive checks the escape hatch preserves the
// original drifting semantics and emits no session handle.
func TestAgentLedgerLiveModeRemainsLive(t *testing.T) {
	cfg := agentCheckPausedReviewConfig()
	s := agentCheckSupervisor(t, cfg)
	id := agentCheckSubmit(t, s, "live", "x", policy.Standard, 60000, 100)
	page, err := s.Ledger(LedgerFilter{Live: true, Limit: 10})
	if err != nil {
		t.Fatalf("live ledger: %v", err)
	}
	if page.Session != nil || page.SessionID != "" || page.Next.Session != "" {
		t.Fatalf("live page must not carry a session: %+v", page)
	}
	if page.Selected != 1 || len(page.Entries) != 1 || page.Entries[0].Cursor.Job != id {
		t.Fatalf("live page = %+v", page)
	}
}

// TestAgentLedgerFilterWireAliases checks the tolerant JSON contract used by
// review clients and verifiers.
func TestAgentLedgerFilterWireAliases(t *testing.T) {
	var f LedgerFilter
	raw := []byte(`{"session_id":"lv-9","channel":"urgent","after":{"job_id":7,"deadline_ns":123}}`)
	if err := json.Unmarshal(raw, &f); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if f.Session != "lv-9" || f.Channel != policy.Urgent {
		t.Fatalf("alias filter = %+v", f)
	}
	if f.After.Job != 7 || f.After.Deadline != 123 {
		t.Fatalf("alias cursor = %+v", f.After)
	}

	var f2 LedgerFilter
	raw2 := []byte(`{"snapshot":"lv-3","after":{"deadline_tick_ns":5,"job":2,"observation_id":"lv-3"}}`)
	if err := json.Unmarshal(raw2, &f2); err != nil {
		t.Fatalf("unmarshal2: %v", err)
	}
	if f2.Session != "lv-3" || f2.After.Session != "lv-3" {
		t.Fatalf("snapshot alias filter = %+v cursor=%+v", f2, f2.After)
	}

	out, err := json.Marshal(LedgerFilter{Session: "lv-1", Channel: policy.Standard})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(out), `"session":"lv-1"`) {
		t.Fatalf("canonical marshal missing session: %s", out)
	}
}

// TestAgentLedgerConcurrentSessionReads runs parallel readers of one frozen
// session while cancels, a route change, and other session opens happen.
// The race detector must stay clean and the frozen first page must never change.
func TestAgentLedgerConcurrentSessionReads(t *testing.T) {
	cfg := agentCheckPausedReviewConfig()
	s := agentCheckSupervisor(t, cfg)
	for i := 0; i < 12; i++ {
		agentCheckSubmit(t, s, "conc", strings.Repeat("c", i+1), policy.Standard, 60000, 100)
	}
	first, err := s.Ledger(LedgerFilter{Limit: 3})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	id := first.Session.ID
	wantFirst := append([]LedgerEntry(nil), first.Entries...)

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				page, err := s.Ledger(LedgerFilter{Session: id, Limit: 3})
				if err != nil {
					t.Errorf("concurrent session read: %v", err)
					return
				}
				if !reflect.DeepEqual(page.Entries, wantFirst) {
					t.Errorf("frozen first page changed under concurrent access")
					return
				}
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 12; i++ {
			select {
			case <-stop:
				return
			default:
			}
			if _, err := s.OpenLedger(LedgerFilter{Limit: 1}); err != nil {
				t.Errorf("churn open: %v", err)
				return
			}
			time.Sleep(2 * time.Millisecond)
		}
	}()
	for i := uint64(1); i <= 3; i++ {
		if _, _, err := s.Cancel("conc", i); err != nil {
			t.Errorf("cancel job %d: %v", i, err)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if _, err := s.Apply(policy.Patch{
		Expected: 1, Reason: "concurrency route change",
		Routes: map[policy.Channel]policy.Lane{policy.Standard: policy.High},
	}); err != nil {
		t.Errorf("route apply: %v", err)
	}
	time.Sleep(150 * time.Millisecond)
	close(stop)
	wg.Wait()

	list := s.LedgerViews()
	if list.Retained > DefaultLedgerMaxViews {
		t.Fatalf("retained views %d exceeds bound %d", list.Retained, DefaultLedgerMaxViews)
	}
}
