package policy

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
	"time"
)

type Lane string
type Channel string

const (
	Regular Lane = "regular"
	High    Lane = "high"
	Bulk    Lane = "bulk"

	Standard   Channel = "standard"
	Urgent     Channel = "urgent"
	Background Channel = "background"
)

func Lanes() []Lane { return []Lane{High, Regular, Bulk} }

func Channels() []Channel { return []Channel{Standard, Urgent, Background} }

func IsChannel(channel Channel) bool {
	switch channel {
	case Standard, Urgent, Background:
		return true
	default:
		return false
	}
}

type LaneLimits struct {
	Workers    int  `json:"workers"`
	Paused     bool `json:"paused"`
	QueueLimit int  `json:"queue_limit"`
}

type RetryLimits struct {
	Enabled      bool  `json:"enabled"`
	BackoffMS    int64 `json:"backoff_ms"`
	MinimumRunMS int64 `json:"minimum_run_ms"`
}

type Admission struct {
	DefaultTTLMS   int64 `json:"default_ttl_ms"`
	MinTTLMS       int64 `json:"min_ttl_ms"`
	MaxTTLMS       int64 `json:"max_ttl_ms"`
	ActiveLimit    int   `json:"active_limit"`
	HistoryLimit   int   `json:"history_limit"`
	RetainMS       int64 `json:"retain_ms"`
	ReceiptLimit   int   `json:"receipt_limit"`
	ActivePerOwner int   `json:"active_per_owner"`
}

// Receipt reservations are explicit client requests. Their lifetime is
// measured from the terminal result, so a long-running publish still keeps
// its reply available for the entire requested window.
const (
	MinReceiptMS int64 = 10
	MaxReceiptMS int64 = 3600000
)

type Config struct {
	Workers   int                 `json:"workers"`
	Lanes     map[Lane]LaneLimits `json:"lanes"`
	Routes    map[Channel]Lane    `json:"routes"`
	Retry     RetryLimits         `json:"retry"`
	Admission Admission           `json:"admission"`
	Order     []Lane              `json:"order"`
}

func Default() Config {
	return Config{
		Workers: 4,
		Lanes: map[Lane]LaneLimits{
			Regular: {Workers: 2, QueueLimit: 128},
			High:    {Workers: 2, QueueLimit: 128},
			Bulk:    {Workers: 1, QueueLimit: 128},
		},
		Routes: map[Channel]Lane{
			Standard:   Regular,
			Urgent:     High,
			Background: Bulk,
		},
		Retry: RetryLimits{Enabled: true, BackoffMS: 60, MinimumRunMS: 30},
		Admission: Admission{
			DefaultTTLMS: 2000, MinTTLMS: 15, MaxTTLMS: 60000,
			ActiveLimit: 256, HistoryLimit: 512, RetainMS: 60000,
			ReceiptLimit: 64, ActivePerOwner: 64,
		},
		Order: Lanes(),
	}
}

func (c Config) Clone() Config {
	clone := c
	clone.Lanes = make(map[Lane]LaneLimits, len(c.Lanes))
	for k, v := range c.Lanes {
		clone.Lanes[k] = v
	}
	clone.Routes = make(map[Channel]Lane, len(c.Routes))
	for k, v := range c.Routes {
		clone.Routes[k] = v
	}
	clone.Order = append([]Lane(nil), c.Order...)
	return clone
}

func (c Config) Validate() error {
	if c.Workers < 1 || c.Workers > 32 {
		return errors.New("total workers must be between 1 and 32")
	}
	if len(c.Lanes) != len(Lanes()) || len(c.Order) != len(Lanes()) {
		return errors.New("worker limits and launch order must cover all lanes")
	}
	visited := make(map[Lane]bool, len(c.Order))
	for _, lane := range c.Order {
		if visited[lane] {
			return fmt.Errorf("duplicate launch order lane %q", lane)
		}
		visited[lane] = true
	}
	for _, lane := range Lanes() {
		limits, found := c.Lanes[lane]
		if !found || !visited[lane] {
			return fmt.Errorf("missing lane %q", lane)
		}
		if limits.Workers < 1 || limits.Workers > 32 {
			return fmt.Errorf("lane %s workers must be between 1 and 32", lane)
		}
		if limits.QueueLimit < 1 || limits.QueueLimit > 8192 {
			return fmt.Errorf("lane %s queue_limit must be between 1 and 8192", lane)
		}
	}
	if len(c.Routes) != len(Channels()) {
		return errors.New("routes must cover all channels")
	}
	for _, channel := range Channels() {
		lane := c.Routes[channel]
		if _, found := c.Lanes[lane]; !found {
			return fmt.Errorf("route %s has an unknown destination lane", channel)
		}
	}
	if err := c.Retry.validate(); err != nil {
		return err
	}
	return c.Admission.validate()
}

func (limits RetryLimits) validate() error {
	if limits.BackoffMS < 1 || limits.BackoffMS > 15000 {
		return errors.New("retry backoff must be between 1 and 15000 ms")
	}
	if limits.MinimumRunMS < 1 || limits.MinimumRunMS > 15000 {
		return errors.New("retry minimum run budget must be between 1 and 15000 ms")
	}
	return nil
}

func (a Admission) validate() error {
	if a.MinTTLMS < 1 || a.MinTTLMS > a.DefaultTTLMS ||
		a.DefaultTTLMS > a.MaxTTLMS || a.MaxTTLMS > 600000 {
		return errors.New("TTL floor, default, and ceiling must be ordered within 1–600000 ms")
	}
	if a.ActiveLimit < 1 || a.ActiveLimit > 8192 ||
		a.ActivePerOwner < 1 || a.ActivePerOwner > a.ActiveLimit {
		return errors.New("active request limits are outside the supported bounds")
	}
	if a.HistoryLimit < 1 || a.HistoryLimit > 16384 {
		return errors.New("history_limit must be between 1 and 16384")
	}
	if a.RetainMS < 10 || a.RetainMS > 3600000 {
		return errors.New("retain_ms must be between 10 and 3600000")
	}
	if a.ReceiptLimit < 0 || a.ReceiptLimit > 16384 {
		return errors.New("receipt_limit must be between 0 and 16384")
	}
	return nil
}

// ReceiptLifetime checks a client-requested reservation window.
func ReceiptLifetime(ms int64) (time.Duration, error) {
	if ms < MinReceiptMS || ms > MaxReceiptMS {
		return 0, fmt.Errorf("receipt_ms must be between %d and %d", MinReceiptMS, MaxReceiptMS)
	}
	return time.Duration(ms) * time.Millisecond, nil
}

func (a Admission) Lifetime(requestMS int64) (time.Duration, error) {
	if requestMS == 0 {
		requestMS = a.DefaultTTLMS
	}
	if requestMS < a.MinTTLMS || requestMS > a.MaxTTLMS {
		return 0, fmt.Errorf("deadline must be between %d and %d ms", a.MinTTLMS, a.MaxTTLMS)
	}
	return time.Duration(requestMS) * time.Millisecond, nil
}

func (r RetryLimits) Backoff() time.Duration {
	return time.Duration(r.BackoffMS) * time.Millisecond
}

func (r RetryLimits) MinimumRun() time.Duration {
	return time.Duration(r.MinimumRunMS) * time.Millisecond
}

func Load(path string) (Config, error) {
	if path == "" {
		return Default(), nil
	}
	file, err := os.Open(path)
	if err != nil {
		return Config{}, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return Config{}, err
	}
	if !info.Mode().IsRegular() || info.Size() > 65536 {
		return Config{}, errors.New("policy file must be a regular file of at most 64 KiB")
	}
	decoder := json.NewDecoder(io.LimitReader(file, 65537))
	decoder.DisallowUnknownFields()
	var config Config
	if err := decoder.Decode(&config); err != nil {
		return Config{}, err
	}
	var extra json.RawMessage
	if err := decoder.Decode(&extra); err != io.EOF {
		return Config{}, errors.New("policy file must contain one object")
	}
	if err := config.Validate(); err != nil {
		return Config{}, err
	}
	return config, nil
}

type Change struct {
	Field  string `json:"field"`
	Before any    `json:"before"`
	After  any    `json:"after"`
}

func Differences(before, after Config) []Change {
	var changes []Change
	record := func(field string, left, right any) {
		leftJSON, _ := json.Marshal(left)
		rightJSON, _ := json.Marshal(right)
		if string(leftJSON) != string(rightJSON) {
			changes = append(changes, Change{Field: field, Before: left, After: right})
		}
	}
	record("workers", before.Workers, after.Workers)
	for _, lane := range Lanes() {
		record("lanes."+string(lane), before.Lanes[lane], after.Lanes[lane])
	}
	for _, channel := range Channels() {
		record("routes."+string(channel), before.Routes[channel], after.Routes[channel])
	}
	record("retry", before.Retry, after.Retry)
	record("admission", before.Admission, after.Admission)
	record("order", before.Order, after.Order)
	sort.Slice(changes, func(i, j int) bool { return changes[i].Field < changes[j].Field })
	return changes
}

func ValidReason(reason string) bool {
	return len(strings.TrimSpace(reason)) > 0 && len(reason) <= 120
}
