package timing

import (
	"testing"
	"time"
)

func TestClockProjectionCannotMoveTicks(t *testing.T) {
	clock := NewClock(3)
	before := clock.Read()
	after, err := clock.SetOffset(-60000, "test adjustment")
	if err != nil {
		t.Fatal(err)
	}
	if after.Tick < before.Tick || after.Epoch != before.Epoch+1 || !after.Wall.Before(before.Wall) {
		t.Fatalf("inconsistent projection: before=%+v after=%+v", before, after)
	}
}

func TestAgendaKeepsOneTicketAndExpiresBeforeRetry(t *testing.T) {
	a := NewAgenda()
	expiry := Ticket{Job: 4, Kind: Deadline}
	retry := Ticket{Job: 4, Kind: Retry}
	a.Set(retry, 10)
	a.Set(expiry, 3)
	a.Set(expiry, 10)
	if _, ok := a.PopDue(9); ok {
		t.Fatal("taken before deadline")
	}
	first, ok := a.PopDue(10)
	if !ok || first.Ticket != expiry {
		t.Fatalf("first alarm %+v", first)
	}
	if !a.Remove(retry) || a.Remove(retry) {
		t.Fatal("retry ticket was not removed exactly once")
	}
	if _, ok := a.Next(); ok {
		t.Fatal("stale agenda entry")
	}
	if got := Tick(12).Remaining(12); got != 0*time.Second {
		t.Fatalf("remaining at deadline = %s", got)
	}
}
