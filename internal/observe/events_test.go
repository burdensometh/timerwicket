package observe

import "testing"

func TestFilteredCursorPreservesGapsAndDoesNotConsumeExtraMatch(t *testing.T) {
	r := NewRing(4)
	for _, job := range []uint64{1, 2, 2, 3, 2, 2} {
		r.Append(Event{Job: job})
	}
	page, err := r.Read(Filter{After: 1, Job: 2, Limit: 1})
	if err != nil || !page.Lost || !page.More || page.Cursor != 4 ||
		len(page.Events) != 1 || page.Events[0].Seq != 3 {
		t.Fatalf("page = %+v, %v", page, err)
	}
	next, err := r.Read(Filter{After: page.Cursor, Job: 2, Limit: 2})
	if err != nil || next.Lost || next.More || len(next.Events) != 2 || next.Events[0].Seq != 5 {
		t.Fatalf("next = %+v, %v", next, err)
	}
}
