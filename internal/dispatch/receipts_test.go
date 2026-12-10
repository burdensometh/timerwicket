package dispatch

import (
	"path/filepath"
	"testing"
	"time"

	"timerwicket/internal/observe"
	"timerwicket/internal/policy"
	"timerwicket/internal/timing"
	"timerwicket/internal/work"
)

func receiptSupervisor(t *testing.T, config policy.Config) *Supervisor {
	t.Helper()
	dir := t.TempDir()
	clock := timing.NewClock(16)
	events := observe.NewRing(128)
	supervisor, err := New(clock, config, filepath.Join(dir, "work"), events)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = supervisor.Close() })
	return supervisor
}

func publishRequest(token string, receipt int64, body string) Request {
	return Request{
		Token: token, Channel: policy.Standard, DeadlineMS: 1000, ReceiptMS: receipt,
		Work: work.Spec{Operation: work.Publish, Input: body},
	}
}

func waitTerminal(t *testing.T, s *Supervisor, owner string, id uint64) View {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		view, err := s.Status(owner, id)
		if err != nil {
			t.Fatalf("status: %v", err)
		}
		if view.Status.Terminal() {
			return view
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("job %d never became terminal", id)
	return View{}
}

func TestReceiptSurvivesHistoryEvictionAndExpires(t *testing.T) {
	config := policy.Default()
	config.Admission.HistoryLimit = 2
	config.Admission.RetainMS = 30
	config.Admission.ReceiptLimit = 8
	s := receiptSupervisor(t, config)

	view, duplicate, err := s.Submit("owner-a", publishRequest("reserved", 400, "body"))
	if err != nil || duplicate {
		t.Fatalf("submit = %+v %v %v", view, duplicate, err)
	}
	final := waitTerminal(t, s, "owner-a", view.ID)
	if final.Status != Succeeded || final.ReceiptUntil <= final.FinishedAt {
		t.Fatalf("final = %+v", final)
	}

	for index := 0; index < 6; index++ {
		filler, _, err := s.Submit("owner-b", Request{
			Channel: policy.Standard, DeadlineMS: 100,
			Work: work.Spec{Operation: work.Wait},
		})
		if err != nil {
			t.Fatalf("filler submit: %v", err)
		}
		waitTerminal(t, s, "owner-b", filler.ID)
	}
	if _, err := s.Status("owner-a", view.ID); err != nil {
		t.Fatalf("reserved job was evicted by ordinary history: %v", err)
	}

	resend, duplicate, err := s.Submit("owner-a", publishRequest("reserved", 400, "body"))
	if err != nil || !duplicate || resend.ID != view.ID || resend.Status != Succeeded {
		t.Fatalf("resend = %+v %v %v", resend, duplicate, err)
	}
	if _, _, err := s.Submit("owner-a", publishRequest("reserved", 400, "different")); ErrorKind(err) != "conflict" {
		t.Fatalf("changed body error = %v", err)
	}
	if _, _, err := s.Submit("owner-b", Request{
		Token: "reserved", Channel: policy.Standard, DeadlineMS: 1000,
		Work: work.Spec{Operation: work.Publish, Input: "body"},
	}); err != nil {
		t.Fatalf("other owner token submission: %v", err)
	} else if _, err := s.Status("owner-b", view.ID); err == nil {
		t.Fatal("other owner could inspect the reservation")
	}

	time.Sleep(450 * time.Millisecond)
	if _, err := s.Status("owner-a", view.ID); err == nil {
		t.Fatal("reservation outlived its window")
	}
	if s.receipts != 0 {
		t.Fatalf("expired reservation still occupies quota: %d", s.receipts)
	}
}

func TestReceiptLimitRejectsBeforeAdmission(t *testing.T) {
	config := policy.Default()
	config.Admission.ReceiptLimit = 2
	config.Lanes[policy.Regular] = policy.LaneLimits{Workers: 2, QueueLimit: 128, Paused: true}
	s := receiptSupervisor(t, config)

	for index, token := range []string{"first", "second"} {
		view, _, err := s.Submit("owner", publishRequest(token, 1000, "body"))
		if err != nil {
			t.Fatalf("submit %d: %v", index, err)
		}
		if view.Status != Queued || view.Lane != policy.Regular {
			t.Fatalf("job %d = %+v", index, view)
		}
	}
	before := s.counters.Accepted
	if _, _, err := s.Submit("owner", publishRequest("third", 1000, "body")); ErrorKind(err) != "receipt_limit" {
		t.Fatalf("over-quota submit = %v", err)
	}
	if s.counters.Accepted != before || s.active != 2 {
		t.Fatalf("over-quota request was admitted: accepted=%d active=%d", s.counters.Accepted, s.active)
	}

	// A resend of a live reservation is still a duplicate even at quota.
	if _, duplicate, err := s.Submit("owner", publishRequest("first", 1000, "body")); err != nil || !duplicate {
		t.Fatalf("resend at quota = %v %v", duplicate, err)
	}
}

func TestReceiptCancelReleasesQuotaEarly(t *testing.T) {
	config := policy.Default()
	config.Admission.ReceiptLimit = 1
	config.Lanes[policy.Regular] = policy.LaneLimits{Workers: 2, QueueLimit: 128, Paused: true}
	s := receiptSupervisor(t, config)

	view, _, err := s.Submit("owner", publishRequest("one", 1000, "body"))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Submit("owner", publishRequest("two", 1000, "body")); ErrorKind(err) != "receipt_limit" {
		t.Fatalf("expected quota rejection, got %v", err)
	}
	if _, accepted, err := s.Cancel("owner", view.ID); err != nil || !accepted {
		t.Fatalf("cancel = %v %v", accepted, err)
	}
	if s.receipts != 0 {
		t.Fatalf("cancel did not release reservation: %d", s.receipts)
	}
	if _, _, err := s.Submit("owner", publishRequest("two", 1000, "body")); err != nil {
		t.Fatalf("reservation after release: %v", err)
	}
}

func TestReceiptRequiresTokenAndBoundedWindow(t *testing.T) {
	config := policy.Default()
	s := receiptSupervisor(t, config)
	for _, request := range []Request{
		{Channel: policy.Standard, DeadlineMS: 1000, ReceiptMS: 1000, Work: work.Spec{Operation: work.Publish, Input: "x"}},
		{Token: "x", Channel: policy.Standard, DeadlineMS: 1000, ReceiptMS: 1, Work: work.Spec{Operation: work.Publish, Input: "x"}},
		{Token: "x", Channel: policy.Standard, DeadlineMS: 1000, ReceiptMS: 9999999, Work: work.Spec{Operation: work.Publish, Input: "x"}},
	} {
		if _, _, err := s.Submit("owner", request); ErrorKind(err) != "invalid" {
			t.Fatalf("request %+v accepted: %v", request, err)
		}
	}
}

func TestReceiptLifecycleKeepsAdmissionAccountingBalanced(t *testing.T) {
	config := policy.Default()
	config.Admission.HistoryLimit = 1
	config.Admission.RetainMS = 20
	config.Admission.ReceiptLimit = 3
	s := receiptSupervisor(t, config)

	var ids []uint64
	for index, token := range []string{"a", "b", "c"} {
		view, _, err := s.Submit("owner", publishRequest(token, 120, "body"))
		if err != nil {
			t.Fatalf("submit %d: %v", index, err)
		}
		ids = append(ids, view.ID)
	}
	for _, id := range ids {
		waitTerminal(t, s, "owner", id)
	}
	if s.active != 0 || s.receipts != 3 {
		t.Fatalf("after terminal: active=%d receipts=%d", s.active, s.receipts)
	}
	time.Sleep(160 * time.Millisecond)
	if s.active != 0 || s.receipts != 0 {
		t.Fatalf("after expiry: active=%d receipts=%d", s.active, s.receipts)
	}
	if len(s.jobs) != 0 {
		t.Fatalf("expired receipts still retained: %d", len(s.jobs))
	}
	// The freed slots must permit fresh admissions.
	if _, _, err := s.Submit("owner", publishRequest("d", 120, "body")); err != nil {
		t.Fatalf("admission after release: %v", err)
	}
}
