package policy

import (
	"errors"
	"testing"

	"timerwicket/internal/timing"
)

func TestPolicyGenerationConflictAndRollback(t *testing.T) {
	book, err := NewBook(Default(), timing.Reading{}, 4)
	if err != nil {
		t.Fatal(err)
	}
	patch := Patch{Expected: 1, Reason: "promote background", Routes: map[Channel]Lane{Background: High}}
	changed, _, err := book.Apply(patch, timing.Reading{})
	if err != nil || changed.Generation != 2 || changed.Config.Routes[Background] != High {
		t.Fatalf("apply = %+v %v", changed, err)
	}
	if _, _, err := book.Apply(patch, timing.Reading{}); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale patch = %v", err)
	}
	restored, _, err := book.Rollback(2, 1, "undo", timing.Reading{})
	if err != nil || restored.Generation != 3 || restored.Config.Routes[Background] != Bulk {
		t.Fatalf("rollback = %+v %v", restored, err)
	}
}
