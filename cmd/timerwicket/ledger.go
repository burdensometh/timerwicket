package main

import (
	"context"
	"errors"
	"io"
	"time"

	"timerwicket/internal/dispatch"
	"timerwicket/internal/policy"
	"timerwicket/internal/service"
)

type ledgerOptions struct {
	socket   string
	owner    string
	within   int64
	channel  string
	lane     string
	state    string
	budget   int
	interval time.Duration
	live     bool
}

type ledgerReport struct {
	Identity         service.Hello               `json:"identity"`
	Session          *dispatch.LedgerSessionInfo `json:"session,omitempty"`
	Stable           bool                        `json:"stable"`
	Pages            []dispatch.LedgerPage       `json:"pages"`
	Entries          int                         `json:"entries"`
	More             bool                        `json:"more"`
	ChangingRevision bool                        `json:"changing_revision"`
	Summary          ledgerSummary               `json:"summary"`
}

func deadlineLedger(ctx context.Context, args []string, out, errs io.Writer) error {
	set := flags("ledger", errs)
	opts := ledgerOptions{}
	set.StringVar(&opts.socket, "socket", "", "control Unix socket")
	set.StringVar(&opts.owner, "owner", "ledger", "observer identity")
	set.Int64Var(&opts.within, "within-ms", 0, "deadline horizon in milliseconds")
	set.StringVar(&opts.channel, "channel", "", "restrict to a request channel")
	set.StringVar(&opts.lane, "lane", "", "restrict to a booked lane")
	set.StringVar(&opts.state, "state", "", "restrict to queued, running, or backoff")
	set.IntVar(&opts.budget, "limit", 256, "maximum number of jobs")
	set.DurationVar(&opts.interval, "timeout", 3*time.Second, "collection timeout")
	set.BoolVar(&opts.live, "live", false, "use the legacy live cursor instead of a frozen review session")
	if err := parseFlags(set, args); err != nil {
		return err
	}
	if opts.budget < 1 || opts.budget > 8192 || opts.interval < time.Millisecond || opts.interval > time.Minute {
		return errors.New("ledger output budget and timeout are out of range")
	}
	limited, cancel := context.WithTimeout(ctx, opts.interval)
	defer cancel()
	conn, hello, err := openClient(limited, opts.socket, opts.owner)
	if err != nil {
		return err
	}
	defer conn.Close()
	if hello.Role != service.Control {
		return errors.New("ledger requires the control socket")
	}
	result := ledgerReport{Identity: hello, Pages: make([]dispatch.LedgerPage, 0, 2)}
	filter := dispatch.LedgerFilter{
		Lane: policy.Lane(opts.lane), Channel: policy.Channel(opts.channel),
		State: dispatch.Status(opts.state), WithinMS: opts.within, Live: opts.live,
	}
	var sessionID string
	for result.Entries < opts.budget {
		filter.Limit = min(64, opts.budget-result.Entries)
		var page dispatch.LedgerPage
		if err := conn.Call(limited, "deadline_ledger", filter, &page); err != nil {
			return err
		}
		if sessionID == "" {
			switch {
			case page.Session != nil:
				sessionID = page.Session.ID
			case page.SessionID != "":
				sessionID = page.SessionID
			case page.Next.Session != "":
				sessionID = page.Next.Session
			}
			result.Session = page.Session
			result.Stable = sessionID != ""
		}
		if len(result.Pages) > 0 {
			result.ChangingRevision = result.ChangingRevision ||
				result.Pages[0].PolicyGeneration != page.PolicyGeneration
		}
		result.Pages = append(result.Pages, page)
		result.Entries += len(page.Entries)
		result.More = page.More
		if !page.More {
			break
		}
		if page.Next == filter.After {
			return errors.New("ledger cursor failed to advance")
		}
		filter.After = page.Next
		// Keep the observation handle explicit on every continuation.
		if sessionID != "" {
			filter.Session = sessionID
		}
	}
	if sessionID != "" {
		// Release the finite server-side retention promptly; failure is
		// irrelevant because the TTL/LRU bound reclaims the view anyway.
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		_ = conn.Call(closeCtx, "ledger_close", dispatch.LedgerFilter{Session: sessionID}, &struct{}{})
		closeCancel()
	}
	result.Summary = summarizeLedger(result.Pages)
	return printJSON(out, result)
}
