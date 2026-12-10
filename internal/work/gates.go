package work

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"

	"timerwicket/internal/timing"
)

type GatePhase string

const (
	GateBeforeEffect GatePhase = "before_effect"
	GateBeforeResult GatePhase = "before_result"
)

type GateState string

const (
	GateHeld     GateState = "held"
	GateReleased GateState = "released"
	GateExpired  GateState = "expired"
)

const gateLimit = 64

type GateView struct {
	Name    string      `json:"name"`
	State   GateState   `json:"state"`
	Created timing.Tick `json:"created_tick_ns"`
	Until   timing.Tick `json:"until_tick_ns"`
	Changed timing.Tick `json:"changed_tick_ns"`
	Waiting int         `json:"waiting"`
	Arrived uint64      `json:"arrived"`
}

type gate struct {
	view GateView
	open chan struct{}
}

// GateRef pins a caller to the concrete gate instance it was handed. A name can
// be forgotten and armed again while an accepted request is still queued, so
// waiting by name alone could bind that request to a later generation. The ref
// keeps the original instance reachable and makes the request answer only to
// the gate that existed when it was admitted.
type GateRef struct {
	item *gate
}

// Valid reports whether the reference resolved to an existing gate at capture
// time.
func (r GateRef) Valid() bool { return r.item != nil }

type Gates struct {
	mu    sync.Mutex
	clock *timing.Clock
	items map[string]*gate
}

func NewGates(clock *timing.Clock) *Gates {
	return &Gates{clock: clock, items: make(map[string]*gate)}
}

func (g *Gates) Arm(name string, holdMillis int64) (GateView, error) {
	if !NameOK(name) || holdMillis < 20 || holdMillis > 30000 {
		return GateView{}, errors.New("gate requires a valid name and a hold of 20–30000 ms")
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	now := g.clock.Now()
	g.prune(now)
	if _, present := g.items[name]; present {
		return GateView{}, errors.New("gate name is already registered")
	}
	if len(g.items) >= gateLimit {
		return GateView{}, errors.New("work gate capacity reached")
	}
	item := &gate{
		view: GateView{
			Name: name, State: GateHeld, Created: now, Changed: now,
			Until: now.Add(time.Duration(holdMillis) * time.Millisecond),
		},
		open: make(chan struct{}),
	}
	g.items[name] = item
	return item.view, nil
}

// Resolve captures the gate instance currently registered under name. A
// request admits this reference so later forget/rearm cycles under the same
// name cannot change which gate governs it. An unknown name yields an invalid
// reference whose wait reports the same lookup error as a name-based wait.
func (g *Gates) Resolve(name string) GateRef {
	g.mu.Lock()
	defer g.mu.Unlock()
	item := g.items[name]
	if item == nil {
		return GateRef{}
	}
	g.expire(item, g.clock.Now())
	return GateRef{item: item}
}

func (g *Gates) Release(name string) (GateView, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	item := g.items[name]
	if item == nil {
		return GateView{}, errors.New("work gate is unknown")
	}
	now := g.clock.Now()
	g.expire(item, now)
	if item.view.State == GateHeld {
		item.view.State = GateReleased
		item.view.Changed = now
		close(item.open)
	}
	return item.view, nil
}

func (g *Gates) Forget(name string) (GateView, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	item := g.items[name]
	if item == nil {
		return GateView{}, errors.New("work gate is unknown")
	}
	g.expire(item, g.clock.Now())
	if item.view.State == GateHeld || item.view.Waiting != 0 {
		return GateView{}, errors.New("gate still holds or has active waiters")
	}
	delete(g.items, name)
	return item.view, nil
}

func (g *Gates) List() []GateView {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := g.clock.Now()
	g.prune(now)
	result := make([]GateView, 0, len(g.items))
	for _, item := range g.items {
		result = append(result, item.view)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Name < result[j].Name })
	return result
}

func (g *Gates) expire(item *gate, now timing.Tick) {
	if item.view.State == GateHeld && now >= item.view.Until {
		item.view.State = GateExpired
		item.view.Changed = now
		close(item.open)
	}
}

func (g *Gates) prune(now timing.Tick) {
	for name, item := range g.items {
		g.expire(item, now)
		if item.view.Waiting == 0 && item.view.State != GateHeld && item.view.Changed.Add(time.Minute) <= now {
			delete(g.items, name)
		}
	}
}

func (g *Gates) Wait(ctx context.Context, name string) error {
	ref := GateRef{}
	g.mu.Lock()
	item := g.items[name]
	if item != nil {
		g.expire(item, g.clock.Now())
		ref = GateRef{item: item}
	}
	g.mu.Unlock()
	return g.WaitRef(ctx, ref)
}

// WaitRef blocks on the pinned gate instance rather than re-resolving its
// name. Releasing the captured gate lets this caller through; expiring it
// without release removes the authorization even if a new gate now owns the
// name. The arrival and active-waiter counters stay with the captured
// instance, so forget/rearm cycles and unrelated gates are not disturbed.
func (g *Gates) WaitRef(ctx context.Context, ref GateRef) error {
	item := ref.item
	if item == nil {
		return errors.New("work gate is unknown")
	}
	g.mu.Lock()
	now := g.clock.Now()
	g.expire(item, now)
	item.view.Arrived++
	item.view.Waiting++
	delay := item.view.Until.Remaining(now)
	g.mu.Unlock()

	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	case <-item.open:
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	item.view.Waiting--
	g.expire(item, g.clock.Now())
	if err := ctx.Err(); err != nil {
		return err
	}
	if item.view.State != GateReleased {
		return errors.New("work gate hold elapsed")
	}
	return nil
}
