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
	// Effect identity is projected onto the view as soon as the commit decision
	// passes, so it is observable even while the worker is still winding down.
	Effect         string `json:"effect,omitempty"`
	EffectTick     timing.Tick `json:"effect_tick_ns,omitempty"`
	EffectSHA256   string `json:"effect_sha256,omitempty"`
	EffectBytes    int64  `json:"effect_bytes,omitempty"`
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
	cancel     context.CancelFunc
	// winding marks a job whose logical result is already terminal while its
	// physical worker is still unwinding. It keeps occupying its worker slot
	// until complete() observes the physical release, but the terminal view is
	// already observable through wait/status and the result is immutable.
	winding bool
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

func (j *job) activeAttempt() *Attempt {
	if j.cancel == nil || len(j.view.Attempts) == 0 {
		return nil
	}
	return &j.view.Attempts[len(j.view.Attempts)-1]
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
