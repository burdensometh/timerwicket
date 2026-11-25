package policy

import (
	"errors"
	"fmt"
	"strings"

	"timerwicket/internal/timing"
)

var ErrConflict = errors.New("policy generation does not match")

type Revision struct {
	Generation uint64         `json:"generation"`
	Changed    timing.Reading `json:"changed"`
	Reason     string         `json:"reason"`
	Config     Config         `json:"config"`
}

type Patch struct {
	Expected  uint64              `json:"expected_generation"`
	Reason    string              `json:"reason"`
	Workers   *int                `json:"workers,omitempty"`
	Lanes     map[Lane]LaneLimits `json:"lanes,omitempty"`
	Routes    map[Channel]Lane    `json:"routes,omitempty"`
	Retry     *RetryLimits        `json:"retry,omitempty"`
	Admission *Admission          `json:"admission,omitempty"`
	Order     []Lane              `json:"order,omitempty"`
}

type Book struct {
	current Revision
	history []Revision
	limit   int
}

func NewBook(config Config, at timing.Reading, limit int) (*Book, error) {
	if err := config.Validate(); err != nil {
		return nil, err
	}
	initial := Revision{Generation: 1, Changed: at, Reason: "startup", Config: config.Clone()}
	return &Book{current: initial, history: []Revision{initial}, limit: max(2, limit)}, nil
}

// Current is immutable to the caller holding the supervisor lock.
func (b *Book) Current() Revision {
	return b.current
}

func (b *Book) Preview(p Patch) (Config, []Change, error) {
	config := b.current.Config.Clone()
	if p.Expected != b.current.Generation {
		return Config{}, nil, fmt.Errorf("%w: current is %d", ErrConflict, b.current.Generation)
	}
	if !ValidReason(p.Reason) {
		return Config{}, nil, errors.New("policy reason must have 1–120 bytes")
	}
	if p.Workers != nil {
		config.Workers = *p.Workers
	}
	for lane, limits := range p.Lanes {
		config.Lanes[lane] = limits
	}
	for channel, lane := range p.Routes {
		config.Routes[channel] = lane
	}
	if p.Retry != nil {
		config.Retry = *p.Retry
	}
	if p.Admission != nil {
		config.Admission = *p.Admission
	}
	if p.Order != nil {
		config.Order = append([]Lane{}, p.Order...)
	}
	if err := config.Validate(); err != nil {
		return Config{}, nil, err
	}
	changes := Differences(b.current.Config, config)
	return config, changes, nil
}

func (b *Book) Apply(p Patch, at timing.Reading) (Revision, []Change, error) {
	config, changes, err := b.Preview(p)
	if err != nil {
		return Revision{}, nil, err
	}
	if len(changes) == 0 {
		return b.current, changes, nil
	}
	next := Revision{
		Generation: b.current.Generation + 1,
		Config:     config,
		Changed:    at,
		Reason:     strings.TrimSpace(p.Reason),
	}
	b.current = next
	if len(b.history) == b.limit {
		copy(b.history, b.history[1:])
		b.history = b.history[:b.limit-1]
	}
	b.history = append(b.history, next)
	return next, changes, nil
}

func (b *Book) After(generation uint64, maxResults int) ([]Revision, bool) {
	revisions := make([]Revision, 0, maxResults)
	for _, revision := range b.history {
		if revision.Generation > generation && len(revisions) < maxResults {
			revision.Config = revision.Config.Clone()
			revisions = append(revisions, revision)
		}
	}
	return revisions, generation != 0 && generation < b.history[0].Generation-1
}

func (b *Book) Rollback(expected, target uint64, reason string, at timing.Reading) (Revision, []Change, error) {
	for _, revision := range b.history {
		if revision.Generation != target {
			continue
		}
		config := revision.Config
		return b.Apply(Patch{
			Expected: expected, Reason: reason, Workers: &config.Workers,
			Lanes: config.Lanes, Routes: config.Routes, Retry: &config.Retry,
			Admission: &config.Admission, Order: config.Order,
		}, at)
	}
	return Revision{}, nil, errors.New("target revision is outside retained policy history")
}
