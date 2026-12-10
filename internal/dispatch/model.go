package dispatch

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"time"

	"timerwicket/internal/policy"
	"timerwicket/internal/timing"
	"timerwicket/internal/work"
)

type Status string

const (
	Queued    Status = "queued"
	Running   Status = "running"
	Backoff   Status = "backoff"
	Succeeded Status = "succeeded"
	Failed    Status = "failed"
	Expired   Status = "expired"
	Canceled  Status = "canceled"
)

func (s Status) Terminal() bool {
	switch s {
	case Succeeded, Failed, Expired, Canceled:
		return true
	default:
		return false
	}
}

type Error struct {
	Kind    string
	Message string
}

func (e *Error) Error() string { return e.Message }

func problem(kind string, format string, args ...any) error {
	return &Error{Kind: kind, Message: fmt.Sprintf(format, args...)}
}

func ErrorKind(err error) string {
	var item *Error
	if errors.As(err, &item) {
		return item.Kind
	}
	if errors.Is(err, policy.ErrConflict) {
		return "conflict"
	}
	return "invalid"
}

type Request struct {
	Token      string         `json:"token,omitempty"`
	Channel    policy.Channel `json:"channel"`
	DeadlineMS int64          `json:"deadline_ms,omitempty"`
	Retry      bool           `json:"retry,omitempty"`
	Work       work.Spec      `json:"work"`
}

func ValidOwner(owner string) bool {
	if len(owner) < 1 || len(owner) > 64 {
		return false
	}
	for _, char := range owner {
		if (char >= 'a' && char <= 'z') || (char >= '0' && char <= '9') || char == '-' || char == '_' {
			continue
		}
		return false
	}
	return true
}

func (r Request) check() error {
	if !policy.IsChannel(r.Channel) {
		return problem("invalid", "unknown request channel %q", r.Channel)
	}
	if r.Token != "" && !ValidOwner(r.Token) {
		return problem("invalid", "invalid idempotency token")
	}
	return r.Work.Verify()
}

type Attempt struct {
	Number     uint32       `json:"number"`
	Lane       policy.Lane  `json:"lane"`
	Generation uint64       `json:"policy_generation"`
	Started    timing.Tick  `json:"start_tick_ns"`
	Released   timing.Tick  `json:"release_tick_ns,omitempty"`
	Withdrawn  bool         `json:"withdrawn,omitempty"`
	Effect     string       `json:"effect,omitempty"`
	EffectTick timing.Tick  `json:"effect_tick_ns,omitempty"`
	Result     *work.Result `json:"result,omitempty"`
}

type View struct {
	ID             uint64         `json:"id"`
	Token          string         `json:"token,omitempty"`
	Operation      work.Operation `json:"operation"`
	Channel        policy.Channel `json:"channel"`
	Lane           policy.Lane    `json:"lane"`
	Status         Status         `json:"status"`
	Acceptance     timing.Reading `json:"accepted"`
	Deadline       timing.Tick    `json:"deadline_tick_ns"`
	OriginalPolicy uint64         `json:"acceptance_generation"`
	RetryEnabled   bool           `json:"retry_enabled"`
	RetryAt        timing.Tick    `json:"retry_at_tick_ns,omitempty"`
	FinishedAt     timing.Tick    `json:"terminal_tick_ns,omitempty"`
	RetainUntil    timing.Tick    `json:"retain_until_tick_ns,omitempty"`
	Reason         string         `json:"reason,omitempty"`
	Attempts       []Attempt      `json:"attempts"`
}

type ownerToken struct {
	owner string
	token string
}

type job struct {
	owner      string
	request    Request
	view       View
	retry      policy.RetryLimits
	retention  time.Duration
	entry      *list.Element
	history    *list.Element
	queueOrder uint64
	queuedAt   timing.Tick
	wake       chan struct{}
	running    map[uint32]context.CancelFunc
}

func (j *job) snapshot() View {
	copyOf := j.view
	copyOf.Attempts = make([]Attempt, len(j.view.Attempts))
	for i, attempt := range j.view.Attempts {
		if attempt.Result != nil {
			result := *attempt.Result
			attempt.Result = &result
		}
		copyOf.Attempts[i] = attempt
	}
	return copyOf
}

// activeAttempt returns the newest attempt while its worker is still
// physically in flight. A job is Running exactly when this is non-nil.
func (j *job) activeAttempt() *Attempt {
	latest := j.latestAttempt()
	if latest == nil {
		return nil
	}
	if _, flying := j.running[latest.Number]; !flying {
		return nil
	}
	return latest
}

func (j *job) latestAttempt() *Attempt {
	if len(j.view.Attempts) == 0 {
		return nil
	}
	return &j.view.Attempts[len(j.view.Attempts)-1]
}

func (j *job) attemptByNumber(number uint32) *Attempt {
	for i := range j.view.Attempts {
		if j.view.Attempts[i].Number == number {
			return &j.view.Attempts[i]
		}
	}
	return nil
}

// cancelAttempt stops one in-flight worker. Its lane and worker slots stay
// booked in j.running until the worker physically reports completion.
func (j *job) cancelAttempt(number uint32) {
	if cancel, flying := j.running[number]; flying {
		cancel()
	}
}

func (j *job) cancelAll() {
	for _, cancel := range j.running {
		cancel()
	}
}

func (j *job) notify() {
	close(j.wake)
	j.wake = make(chan struct{})
}

type ListFilter struct {
	After   uint64         `json:"after,omitempty"`
	Status  Status         `json:"status,omitempty"`
	Channel policy.Channel `json:"channel,omitempty"`
	Limit   int            `json:"limit,omitempty"`
}

func (f ListFilter) validate() error {
	if f.Limit < 0 || f.Limit > 128 {
		return problem("invalid", "job list limit must be between 0 and 128")
	}
	switch f.Status {
	case "", Queued, Running, Backoff, Succeeded, Failed, Expired, Canceled:
	default:
		return problem("invalid", "unknown status")
	}
	if f.Channel != "" && !policy.IsChannel(f.Channel) {
		return problem("invalid", "unknown channel")
	}
	return nil
}

type JobPage struct {
	Jobs   []View `json:"jobs"`
	Cursor uint64 `json:"cursor"`
	More   bool   `json:"more"`
}

type LaneView struct {
	Queued       int         `json:"queued"`
	Running      int         `json:"running"`
	Paused       bool        `json:"paused"`
	Workers      int         `json:"workers"`
	QueueLimit   int         `json:"queue_limit"`
	OldestQueued timing.Tick `json:"oldest_queue_tick_ns,omitempty"`
}

type Counters struct {
	Accepted       uint64            `json:"accepted"`
	Duplicates     uint64            `json:"duplicates"`
	Rejected       uint64            `json:"rejected"`
	Launched       uint64            `json:"launched"`
	Released       uint64            `json:"released"`
	RetryScheduled uint64            `json:"retry_scheduled"`
	RetryStarted   uint64            `json:"retry_started"`
	Remapped       uint64            `json:"remapped"`
	Withdrawn      uint64            `json:"withdrawn_attempts"`
	Committed      uint64            `json:"committed_effects"`
	Terminal       map[Status]uint64 `json:"terminal"`
}

type Overview struct {
	Now            timing.Reading           `json:"now"`
	Generation     uint64                   `json:"generation"`
	Active         int                      `json:"active"`
	Running        int                      `json:"physical_running"`
	Backoff        int                      `json:"backoff"`
	Retained       int                      `json:"retained"`
	Workers        int                      `json:"workers"`
	Stopping       bool                     `json:"stopping"`
	Agenda         map[timing.TimerKind]int `json:"agenda"`
	Lanes          map[policy.Lane]LaneView `json:"lanes"`
	Counters       Counters                 `json:"counters"`
	EffectsWritten int                      `json:"effects_written"`
	TraceFailures  uint64                   `json:"trace_failures"`
}
