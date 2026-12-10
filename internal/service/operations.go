package service

import (
	"context"
	"errors"
	"os"
	"sort"
	"time"

	"timerwicket/internal/dispatch"
	"timerwicket/internal/observe"
	"timerwicket/internal/policy"
	"timerwicket/internal/timing"
)

type JobRequest struct {
	Job uint64 `json:"job"`
}

type WaitRequest struct {
	Job    uint64 `json:"job"`
	WaitMS int64  `json:"wait_ms,omitempty"`
}

type Submission struct {
	Job       dispatch.View `json:"job"`
	Duplicate bool          `json:"duplicate"`
}

type Cancellation struct {
	Job      dispatch.View `json:"job"`
	Accepted bool          `json:"accepted"`
}

type PageRequest struct {
	After uint64 `json:"after,omitempty"`
	Limit int    `json:"limit,omitempty"`
}

type Health struct {
	PID        int            `json:"pid"`
	Connection uint64         `json:"connection"`
	Role       Role           `json:"role"`
	Clock      timing.Reading `json:"clock"`
}

func (s *session) execute(request Request, owner string) (any, error) {
	switch request.Op {
	case "hello":
		return s.hello(request)
	case "ping":
		if err := request.Decode(&struct{}{}); err != nil {
			return nil, err
		}
		return Health{PID: os.Getpid(), Connection: s.id, Role: s.role, Clock: s.server.clock.Read()}, nil
	}
	if owner == "" {
		return nil, &Problem{Code: "hello_required", Message: "connection requires hello first"}
	}
	if s.role == Control {
		return s.executeControl(request)
	}
	return s.executeData(request, owner)
}

func (s *session) executeData(request Request, owner string) (any, error) {
	supervisor := s.server.supervisor
	switch request.Op {
	case "submit":
		var args dispatch.Request
		if err := request.Decode(&args); err != nil {
			return nil, err
		}
		job, duplicate, err := supervisor.Submit(owner, args)
		return Submission{Job: job, Duplicate: duplicate}, err
	case "status":
		var args JobRequest
		if err := request.Decode(&args); err != nil {
			return nil, err
		}
		return supervisor.Status(owner, args.Job)
	case "cancel":
		var args JobRequest
		if err := request.Decode(&args); err != nil {
			return nil, err
		}
		job, accepted, err := supervisor.Cancel(owner, args.Job)
		return Cancellation{Job: job, Accepted: accepted}, err
	case "wait":
		var args WaitRequest
		if err := request.Decode(&args); err != nil {
			return nil, err
		}
		interval, err := waitInterval(args.WaitMS)
		if err != nil {
			return nil, err
		}
		ctx, cancel := context.WithTimeout(s.ctx, interval)
		defer cancel()
		return supervisor.Wait(ctx, owner, args.Job)
	case "list":
		var args dispatch.ListFilter
		if err := request.Decode(&args); err != nil {
			return nil, err
		}
		return supervisor.List(owner, args)
	default:
		return nil, &Problem{Code: "unknown_op", Message: "operation is unavailable on data socket"}
	}
}

func waitInterval(millis int64) (time.Duration, error) {
	if millis < 0 || millis > 650000 {
		return 0, errors.New("wait_ms must be between 0 and 650000")
	}
	if millis == 0 {
		millis = 3000
	}
	return time.Duration(millis) * time.Millisecond, nil
}

func (s *session) executeControl(request Request) (any, error) {
	supervisor := s.server.supervisor
	switch request.Op {
	case "overview":
		if err := request.Decode(&struct{}{}); err != nil {
			return nil, err
		}
		return supervisor.Overview(), nil
	case "policy":
		if err := request.Decode(&struct{}{}); err != nil {
			return nil, err
		}
		return supervisor.Policy(), nil
	case "preview", "apply":
		var args policy.Patch
		if err := request.Decode(&args); err != nil {
			return nil, err
		}
		if request.Op == "preview" {
			return supervisor.Preview(args)
		}
		return supervisor.Apply(args)
	case "rollback":
		var args struct {
			Expected uint64 `json:"expected_generation"`
			Target   uint64 `json:"target_generation"`
			Reason   string `json:"reason"`
		}
		if err := request.Decode(&args); err != nil {
			return nil, err
		}
		return supervisor.Rollback(args.Expected, args.Target, args.Reason)
	case "policy_history":
		var args PageRequest
		if err := request.Decode(&args); err != nil {
			return nil, err
		}
		revisions, lost, err := supervisor.History(args.After, args.Limit)
		return struct {
			Revisions []policy.Revision `json:"revisions"`
			Lost      bool              `json:"lost"`
		}{revisions, lost}, err
	case "set_wall", "clock_history":
		return s.clockOperation(request)
	case "transition", "arm_gate", "release_gate", "forget_gate", "gates":
		return s.liveOperation(request)
	case "events", "watch_events":
		return s.eventOperation(request)
	case "sample", "samples", "compare_samples":
		return s.sampleOperation(request)
	case "latencies":
		if err := request.Decode(&struct{}{}); err != nil {
			return nil, err
		}
		return supervisor.Histograms(), nil
	case "connections":
		if err := request.Decode(&struct{}{}); err != nil {
			return nil, err
		}
		stats := s.server.socketStats()
		sort.Slice(stats.Connections, func(i, j int) bool {
			return stats.Connections[i].ID < stats.Connections[j].ID
		})
		return stats, nil
	case "jobs":
		var args dispatch.ListFilter
		if err := request.Decode(&args); err != nil {
			return nil, err
		}
		return supervisor.List("", args)
	case "deadline_ledger":
		var args dispatch.LedgerFilter
		if err := request.Decode(&args); err != nil {
			return nil, err
		}
		return supervisor.Ledger(args)
	case "ledger_open", "ledger_view", "ledger_snapshot":
		var args dispatch.LedgerFilter
		if err := request.Decode(&args); err != nil {
			return nil, err
		}
		return supervisor.OpenLedger(args)
	case "ledger_resume", "ledger_page":
		var args dispatch.LedgerFilter
		if err := request.Decode(&args); err != nil {
			return nil, err
		}
		return supervisor.Ledger(args)
	case "ledger_close", "ledger_release", "ledger_forget_view":
		var args dispatch.LedgerFilter
		if err := request.Decode(&args); err != nil {
			return nil, err
		}
		closed, err := supervisor.CloseLedger(args.Session)
		return struct {
			Closed  bool   `json:"closed"`
			Session string `json:"session"`
		}{Closed: closed, Session: args.Session}, err
	case "ledger_views", "ledger_sessions":
		if err := request.Decode(&struct{}{}); err != nil {
			return nil, err
		}
		return supervisor.LedgerViews(), nil
	case "inspect_job":
		var args JobRequest
		if err := request.Decode(&args); err != nil {
			return nil, err
		}
		return supervisor.Status("", args.Job)
	default:
		return nil, &Problem{Code: "unknown_op", Message: "operation is unavailable on control socket"}
	}
}

func (s *session) clockOperation(request Request) (any, error) {
	switch request.Op {
	case "set_wall":
		var args struct {
			OffsetMS int64  `json:"offset_ms"`
			Reason   string `json:"reason"`
		}
		if err := request.Decode(&args); err != nil {
			return nil, err
		}
		return s.server.supervisor.Wall(args.OffsetMS, args.Reason)
	default:
		var args struct {
			After uint64 `json:"after,omitempty"`
		}
		if err := request.Decode(&args); err != nil {
			return nil, err
		}
		epochs, lost := s.server.clock.Epochs(args.After)
		return struct {
			Epochs []timing.Epoch `json:"epochs"`
			Lost   bool           `json:"lost"`
		}{epochs, lost}, nil
	}
}

func (s *session) eventOperation(request Request) (any, error) {
	if request.Op == "events" {
		var filter observe.Filter
		if err := request.Decode(&filter); err != nil {
			return nil, err
		}
		return s.server.events.Read(filter)
	}
	var args struct {
		observe.Filter
		WaitMS int64 `json:"wait_ms,omitempty"`
	}
	if err := request.Decode(&args); err != nil {
		return nil, err
	}
	interval, err := waitInterval(args.WaitMS)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(s.ctx, interval)
	defer cancel()
	page, err := s.server.events.Wait(ctx, args.Filter)
	if errors.Is(err, context.DeadlineExceeded) {
		return page, nil
	}
	return page, err
}

func (s *session) sampleOperation(request Request) (any, error) {
	switch request.Op {
	case "sample":
		if err := request.Decode(&struct{}{}); err != nil {
			return nil, err
		}
		return s.server.sampler.Take(), nil
	case "samples":
		var args PageRequest
		if err := request.Decode(&args); err != nil {
			return nil, err
		}
		return s.server.sampler.Read(args.After, args.Limit)
	default:
		var args struct {
			From uint64 `json:"from"`
			To   uint64 `json:"to"`
		}
		if err := request.Decode(&args); err != nil {
			return nil, err
		}
		return s.server.sampler.Compare(args.From, args.To)
	}
}
