package timing

import (
	"errors"
	"math"
	"strings"
	"sync"
	"time"
)

// Tick is an elapsed nanosecond count relative to the service's process clock.
type Tick int64

const MaxOffset = 72 * time.Hour

func (t Tick) Add(d time.Duration) Tick {
	if d > 0 && int64(t) > math.MaxInt64-int64(d) {
		return Tick(math.MaxInt64)
	}
	if d < 0 && int64(t) < math.MinInt64-int64(d) {
		return Tick(math.MinInt64)
	}
	return t + Tick(d)
}

func (t Tick) Remaining(now Tick) time.Duration {
	if t <= now {
		return 0
	}
	return time.Duration(t - now)
}

type Reading struct {
	Tick         Tick      `json:"tick_ns"`
	Wall         time.Time `json:"wall"`
	Epoch        uint64    `json:"clock_epoch"`
	OffsetMillis int64     `json:"wall_offset_ms"`
}

type Epoch struct {
	Number       uint64    `json:"number"`
	Start        Tick      `json:"start_tick_ns"`
	Wall         time.Time `json:"wall_at_start"`
	OffsetMillis int64     `json:"wall_offset_ms"`
	Reason       string    `json:"reason"`
}

// Clock separates elapsed time from the deliberately adjustable display clock.
type Clock struct {
	origin       time.Time
	mu           sync.RWMutex
	current      Epoch
	history      []Epoch
	historyLimit int
}

func NewClock(history int) *Clock {
	origin := time.Now()
	first := Epoch{Number: 1, Wall: origin.UTC(), Reason: "startup"}
	return &Clock{
		origin:       origin,
		current:      first,
		history:      []Epoch{first},
		historyLimit: max(2, history),
	}
}

func (c *Clock) Now() Tick {
	return Tick(time.Since(c.origin))
}

func (c *Clock) Read() Reading {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.readLocked(c.Now())
}

func (c *Clock) readLocked(tick Tick) Reading {
	return Reading{
		Tick: tick,
		Wall: c.origin.Add(time.Duration(tick)).
			Add(time.Duration(c.current.OffsetMillis) * time.Millisecond).UTC(),
		Epoch:        c.current.Number,
		OffsetMillis: c.current.OffsetMillis,
	}
}

func CheckOffset(millis int64, reason string) error {
	if millis < -MaxOffset.Milliseconds() || millis > MaxOffset.Milliseconds() {
		return errors.New("wall offset is outside the supported range")
	}
	reason = strings.TrimSpace(reason)
	if len(reason) == 0 || len(reason) > 120 {
		return errors.New("wall change reason must have 1–120 bytes")
	}
	return nil
}

func (c *Clock) SetOffset(millis int64, reason string) (Reading, error) {
	if err := CheckOffset(millis, reason); err != nil {
		return Reading{}, err
	}
	reason = strings.TrimSpace(reason)
	c.mu.Lock()
	defer c.mu.Unlock()
	tick := c.Now()
	if millis == c.current.OffsetMillis {
		return c.readLocked(tick), nil
	}
	next := Epoch{
		Number:       c.current.Number + 1,
		Start:        tick,
		OffsetMillis: millis,
		Reason:       reason,
	}
	next.Wall = c.origin.Add(time.Duration(tick)).
		Add(time.Duration(millis) * time.Millisecond).UTC()
	c.current = next
	if len(c.history) == c.historyLimit {
		copy(c.history, c.history[1:])
		c.history = c.history[:len(c.history)-1]
	}
	c.history = append(c.history, next)
	return c.readLocked(tick), nil
}

func (c *Clock) Epochs(after uint64) ([]Epoch, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	result := make([]Epoch, 0, len(c.history))
	for _, epoch := range c.history {
		if epoch.Number > after {
			result = append(result, epoch)
		}
	}
	return result, after != 0 && after < c.history[0].Number-1
}
