package timing

import (
	"container/heap"
	"time"
)

type TimerKind uint8

const (
	Deadline TimerKind = iota + 1
	Retry
	Forget
	TrialExpiry
)

type Ticket struct {
	Job  uint64
	Kind TimerKind
}

type Alarm struct {
	Ticket Ticket
	At     Tick
	order  uint64
	index  int
}

type alarms []*Alarm

func (a alarms) Len() int { return len(a) }

func (a alarms) Less(i, j int) bool {
	left, right := a[i], a[j]
	if left.At != right.At {
		return left.At < right.At
	}
	if left.Ticket.Kind != right.Ticket.Kind {
		return left.Ticket.Kind < right.Ticket.Kind
	}
	return left.order < right.order
}

func (a alarms) Swap(i, j int) {
	a[i], a[j] = a[j], a[i]
	a[i].index, a[j].index = i, j
}

func (a *alarms) Push(value any) {
	alarm := value.(*Alarm)
	alarm.index = len(*a)
	*a = append(*a, alarm)
}

func (a *alarms) Pop() any {
	list := *a
	last := len(list) - 1
	result := list[last]
	result.index = -1
	list[last] = nil
	*a = list[:last]
	return result
}

// Agenda has at most one live ticket for each job and event kind.
// The owner provides synchronization.
type Agenda struct {
	queue    alarms
	index    map[Ticket]*Alarm
	sequence uint64
}

func NewAgenda() *Agenda {
	return &Agenda{index: make(map[Ticket]*Alarm)}
}

func (a *Agenda) Set(ticket Ticket, at Tick) {
	if current := a.index[ticket]; current != nil {
		current.At = at
		heap.Fix(&a.queue, current.index)
		return
	}
	a.sequence++
	alarm := &Alarm{Ticket: ticket, At: at, order: a.sequence}
	heap.Push(&a.queue, alarm)
	a.index[ticket] = alarm
}

func (a *Agenda) Remove(ticket Ticket) bool {
	current := a.index[ticket]
	if current == nil {
		return false
	}
	heap.Remove(&a.queue, current.index)
	delete(a.index, ticket)
	return true
}

func (a *Agenda) PopDue(now Tick) (Alarm, bool) {
	if len(a.queue) == 0 || a.queue[0].At > now {
		return Alarm{}, false
	}
	alarm := heap.Pop(&a.queue).(*Alarm)
	delete(a.index, alarm.Ticket)
	return *alarm, true
}

func (a *Agenda) Next() (Tick, bool) {
	if len(a.queue) == 0 {
		return 0, false
	}
	return a.queue[0].At, true
}

func (a *Agenda) Counts() map[TimerKind]int {
	result := make(map[TimerKind]int)
	for ticket := range a.index {
		result[ticket.Kind]++
	}
	return result
}

// Wake owns a real timer for one event-loop reader.
type Wake struct {
	timer   *time.Timer
	channel <-chan time.Time
}

func (w *Wake) Arm(delay time.Duration, enabled bool) {
	if w.timer != nil {
		w.timer.Stop()
	}
	w.channel = nil
	if !enabled {
		return
	}
	if w.timer == nil {
		w.timer = time.NewTimer(delay)
	} else {
		w.timer.Reset(delay)
	}
	w.channel = w.timer.C
}

func (w *Wake) C() <-chan time.Time {
	return w.channel
}

func (w *Wake) Close() {
	w.Arm(0, false)
}
