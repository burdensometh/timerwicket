package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"timerwicket/internal/dispatch"
	"timerwicket/internal/observe"
	"timerwicket/internal/service"
	"timerwicket/internal/timing"
)

type captureOptions struct {
	socket    string
	owner     string
	duration  time.Duration
	job       uint64
	maxEvents int
	interval  time.Duration
}

type captureWindow struct {
	Begin          service.Hello         `json:"begin"`
	End            service.Health        `json:"end"`
	Before         dispatch.Overview     `json:"before"`
	After          dispatch.Overview     `json:"after"`
	BeginSample    observe.Sample        `json:"begin_sample"`
	EndSample      observe.Sample        `json:"end_sample"`
	Difference     *observe.ProcessDelta `json:"process_delta,omitempty"`
	DeltaError     string                `json:"process_delta_error,omitempty"`
	Events         []observe.Event       `json:"events"`
	FirstCursor    uint64                `json:"start_cursor"`
	LastCursor     uint64                `json:"end_cursor"`
	Lost           bool                  `json:"lost"`
	Truncated      bool                  `json:"truncated"`
	LocalElapsedNS int64                 `json:"local_elapsed_ns"`
	Jobs           []jobWindow           `json:"jobs"`
}

type jobWindow struct {
	ID               uint64        `json:"id"`
	Accepted         timing.Tick   `json:"accepted_ns,omitempty"`
	Deadline         timing.Tick   `json:"deadline_ns,omitempty"`
	Terminal         string        `json:"terminal,omitempty"`
	TerminalObserved timing.Tick   `json:"terminal_observed_ns,omitempty"`
	WorkStarts       []timing.Tick `json:"work_starts_ns,omitempty"`
	Effects          []timing.Tick `json:"effects_observed_ns,omitempty"`
	Releases         []timing.Tick `json:"releases_observed_ns,omitempty"`
	Remaps           int           `json:"remaps"`
	Retries          int           `json:"retries_scheduled"`
}

func capture(ctx context.Context, args []string, out, errs io.Writer) error {
	set := flags("capture", errs)
	opts := captureOptions{}
	set.StringVar(&opts.socket, "socket", "", "control Unix socket")
	set.StringVar(&opts.owner, "owner", "capture", "observer identity")
	set.DurationVar(&opts.duration, "duration", 2*time.Second, "window duration")
	set.Uint64Var(&opts.job, "job", 0, "include only events for this job when set")
	set.IntVar(&opts.maxEvents, "max-events", 1024, "capture event budget")
	set.DurationVar(&opts.interval, "interval", 150*time.Millisecond, "maximum gap between event polls")
	if err := parseFlags(set, args); err != nil {
		return err
	}
	if opts.duration < 50*time.Millisecond || opts.duration > time.Minute ||
		opts.interval < 20*time.Millisecond || opts.interval > time.Second ||
		opts.maxEvents < 1 || opts.maxEvents > 16384 {
		return errors.New("capture timing or event budget is out of range")
	}
	limited, cancel := context.WithTimeout(ctx, opts.duration+4*time.Second)
	defer cancel()
	conn, hello, err := openClient(limited, opts.socket, opts.owner)
	if err != nil {
		return err
	}
	defer conn.Close()
	if hello.Role != service.Control {
		return errors.New("capture requires the control socket")
	}
	window := captureWindow{Begin: hello}
	err = collectWindow(limited, conn, opts, &window)
	if err != nil {
		return err
	}
	return printJSON(out, window)
}

func collectWindow(ctx context.Context, conn *service.Client, opts captureOptions, result *captureWindow) error {
	if err := conn.Call(ctx, "overview", nil, &result.Before); err != nil {
		return err
	}
	if err := conn.Call(ctx, "sample", nil, &result.BeginSample); err != nil {
		return err
	}
	var first observe.Page
	if err := conn.Call(ctx, "events", observe.Filter{Limit: 1}, &first); err != nil {
		return err
	}
	result.FirstCursor = first.Latest
	result.LastCursor = first.Latest
	result.Events = make([]observe.Event, 0, min(opts.maxEvents, 128))
	start := time.Now()
	end := start.Add(opts.duration)
	for time.Now().Before(end) {
		left := time.Until(end)
		wait := min(opts.interval, left)
		if err := collectPage(ctx, conn, opts, wait, result); err != nil {
			return err
		}
		if result.Truncated {
			timer := time.NewTimer(time.Until(end))
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
			break
		}
	}
	result.LocalElapsedNS = time.Since(start).Nanoseconds()
	if err := conn.Call(ctx, "overview", nil, &result.After); err != nil {
		return err
	}
	if err := conn.Call(ctx, "sample", nil, &result.EndSample); err != nil {
		return err
	}
	if err := conn.Call(ctx, "ping", nil, &result.End); err != nil {
		return err
	}
	if result.End.PID != result.Begin.PID || result.End.Connection != result.Begin.Connection {
		return errors.New("capture connection did not remain on the original process")
	}
	args := map[string]uint64{"from": result.BeginSample.Sequence, "to": result.EndSample.Sequence}
	var delta observe.ProcessDelta
	if err := conn.Call(ctx, "compare_samples", args, &delta); err != nil {
		result.DeltaError = err.Error()
	} else {
		result.Difference = &delta
	}
	result.Jobs = rollup(result.Events)
	return nil
}

type eventWatch struct {
	observe.Filter
	WaitMS int64 `json:"wait_ms"`
}

func collectPage(ctx context.Context, conn *service.Client, opts captureOptions, wait time.Duration, result *captureWindow) error {
	limit := min(128, opts.maxEvents-len(result.Events))
	if limit == 0 {
		result.Truncated = true
		return nil
	}
	var page observe.Page
	args := eventWatch{
		Filter: observe.Filter{After: result.LastCursor, Job: opts.job, Limit: limit},
		WaitMS: max(1, wait.Milliseconds()),
	}
	if err := conn.Call(ctx, "watch_events", args, &page); err != nil {
		return err
	}
	for _, event := range page.Events {
		if event.Seq <= result.LastCursor {
			return errors.New("event cursor did not advance")
		}
		result.Events = append(result.Events, event)
		result.LastCursor = event.Seq
	}
	result.LastCursor = max(result.LastCursor, page.Cursor)
	result.Lost = result.Lost || page.Lost
	result.Truncated = page.More && len(result.Events) == opts.maxEvents
	return nil
}

func rollup(events []observe.Event) []jobWindow {
	indexes := make(map[uint64]int)
	result := make([]jobWindow, 0)
	for _, item := range events {
		if item.Job == 0 {
			continue
		}
		index, ok := indexes[item.Job]
		if !ok {
			index = len(result)
			indexes[item.Job] = index
			result = append(result, jobWindow{ID: item.Job})
		}
		job := &result[index]
		if item.Deadline != 0 {
			job.Deadline = item.Deadline
		}
		switch item.Type {
		case "accepted":
			job.Accepted = item.Time.Tick
		case "terminal":
			job.Terminal = item.Detail
			job.TerminalObserved = item.Time.Tick
		case "work_started":
			job.WorkStarts = append(job.WorkStarts, item.Time.Tick)
		case "work_effect":
			job.Effects = append(job.Effects, item.Time.Tick)
		case "released":
			job.Releases = append(job.Releases, item.Time.Tick)
		case "remapped":
			job.Remaps++
		case "retry_scheduled":
			job.Retries++
		}
	}
	return result
}

func readLimitedFile(path string, limit int64) (*os.File, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	stat, err := file.Stat()
	if err != nil {
		file.Close()
		return nil, err
	}
	if !stat.Mode().IsRegular() || stat.Size() > limit {
		file.Close()
		return nil, fmt.Errorf("invalid or oversized input file %s", path)
	}
	return file, nil
}
