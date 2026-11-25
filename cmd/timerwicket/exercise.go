package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"sync"
	"time"

	"timerwicket/internal/dispatch"
	"timerwicket/internal/policy"
	"timerwicket/internal/service"
	"timerwicket/internal/work"
)

type exerciseSettings struct {
	socket     string
	owner      string
	clients    int
	jobs       int
	window     int
	workMS     int64
	deadlineMS int64
	mode       string
	timeout    time.Duration
}

func (e exerciseSettings) validate() error {
	if !dispatch.ValidOwner(e.owner) || len(e.owner) > 40 {
		return errors.New("exercise owner prefix must be a valid client identity of at most 40 bytes")
	}
	if e.clients < 1 || e.clients > 32 || e.jobs < 1 || e.jobs > 10000 ||
		e.window < 1 || e.window > 8 || e.clients*e.jobs > 20000 {
		return errors.New("exercise workload exceeds client, job, or window limits")
	}
	if e.workMS < 0 || e.workMS > 10000 || e.deadlineMS < 1 || e.deadlineMS > 600000 {
		return errors.New("exercise durations are out of range")
	}
	if e.timeout < time.Second || e.timeout > 10*time.Minute {
		return errors.New("exercise timeout must be between 1 second and 10 minutes")
	}
	switch e.mode {
	case "mixed", "digest", "wait", "publish":
		return nil
	default:
		return errors.New("unknown exercise operation mode")
	}
}

type measurement struct {
	job       uint64
	status    dispatch.Status
	errorCode string
	duration  time.Duration
	attempts  int
}

type exerciseClient struct {
	identity service.Hello
	results  []measurement
	fault    error
}

type exerciseSummary struct {
	PID         int                     `json:"pid"`
	Connections []uint64                `json:"connections"`
	Submitted   int                     `json:"submitted"`
	Attempted   int                     `json:"attempted"`
	Attempts    int                     `json:"worker_attempts_seen"`
	Status      map[dispatch.Status]int `json:"status"`
	Errors      map[string]int          `json:"errors"`
	MedianNS    int64                   `json:"median_ns"`
	P95NS       int64                   `json:"p95_ns"`
	MaxNS       int64                   `json:"max_ns"`
	ElapsedNS   int64                   `json:"elapsed_ns"`
}

func exercise(ctx context.Context, args []string, out, errs io.Writer) error {
	set := flags("exercise", errs)
	opts := exerciseSettings{}
	set.StringVar(&opts.socket, "socket", "", "data Unix socket")
	set.StringVar(&opts.owner, "owner", "load", "client identity prefix")
	set.IntVar(&opts.clients, "clients", 2, "persistent independent connections")
	set.IntVar(&opts.jobs, "jobs", 20, "jobs per connection")
	set.IntVar(&opts.window, "window", 2, "outstanding jobs per connection")
	set.Int64Var(&opts.workMS, "work-ms", 10, "base work duration in milliseconds")
	set.Int64Var(&opts.deadlineMS, "deadline", 1000, "job budget in milliseconds")
	set.StringVar(&opts.mode, "mode", "mixed", "mixed, digest, wait, or publish")
	set.DurationVar(&opts.timeout, "timeout", 30*time.Second, "load execution limit")
	if err := parseFlags(set, args); err != nil {
		return err
	}
	if err := opts.validate(); err != nil {
		return err
	}
	limited, cancel := context.WithTimeout(ctx, opts.timeout)
	defer cancel()
	results := make(chan exerciseClient, opts.clients)
	start := time.Now()
	group := fmt.Sprintf("%d-%x", os.Getpid(), start.UnixNano())
	for client := range opts.clients {
		go func() {
			results <- runExerciseClient(limited, opts, client, group)
		}()
	}
	summary := exerciseSummary{
		Connections: make([]uint64, 0, opts.clients),
		Status:      make(map[dispatch.Status]int), Errors: make(map[string]int),
	}
	var observed []time.Duration
	var faults []error
	for range opts.clients {
		client := <-results
		if client.fault != nil {
			faults = append(faults, client.fault)
		}
		if client.identity.Connection != 0 {
			if summary.PID != 0 && summary.PID != client.identity.PID {
				faults = append(faults, errors.New("load connections reached different service processes"))
			}
			summary.PID = client.identity.PID
			summary.Connections = append(summary.Connections, client.identity.Connection)
		}
		for _, result := range client.results {
			summary.Attempted++
			if result.job != 0 {
				summary.Submitted++
			}
			if result.errorCode != "" {
				summary.Errors[result.errorCode]++
				continue
			}
			summary.Status[result.status]++
			summary.Attempts += result.attempts
			observed = append(observed, result.duration)
		}
	}
	summary.ElapsedNS = time.Since(start).Nanoseconds()
	sort.Slice(summary.Connections, func(i, j int) bool { return summary.Connections[i] < summary.Connections[j] })
	if len(observed) != 0 {
		sort.Slice(observed, func(i, j int) bool { return observed[i] < observed[j] })
		summary.MedianNS = observed[(len(observed)-1)/2].Nanoseconds()
		summary.P95NS = observed[(len(observed)*95+99)/100-1].Nanoseconds()
		summary.MaxNS = observed[len(observed)-1].Nanoseconds()
	}
	if err := printJSON(out, summary); err != nil {
		return err
	}
	return errors.Join(errors.Join(faults...), limited.Err())
}

func runExerciseClient(ctx context.Context, opts exerciseSettings, client int, group string) exerciseClient {
	owner := fmt.Sprintf("%s-%d", opts.owner, client+1)
	conn, hello, err := openClient(ctx, opts.socket, owner)
	if err != nil {
		return exerciseClient{fault: fmt.Errorf("%s: %w", owner, err)}
	}
	defer conn.Close()
	if hello.Role != service.Data {
		return exerciseClient{fault: errors.New("exercise requires the data socket")}
	}
	result := exerciseClient{identity: hello, results: make([]measurement, opts.jobs)}
	var workers sync.WaitGroup
	for slot := range min(opts.window, opts.jobs) {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for i := slot; i < opts.jobs; i += opts.window {
				if ctx.Err() != nil {
					return
				}
				request := loadRequest(opts, client, i, group)
				result.results[i] = runLoadRequest(ctx, conn, request)
			}
		}()
	}
	workers.Wait()
	complete := result.results[:0]
	for _, sample := range result.results {
		if sample.job != 0 || sample.errorCode != "" {
			complete = append(complete, sample)
		}
	}
	result.results = complete
	return result
}

func loadRequest(opts exerciseSettings, client, seq int, group string) dispatch.Request {
	channel := policy.Channels()[(seq+client)%len(policy.Channels())]
	spec := work.Spec{WorkMS: opts.workMS, Operation: work.Operation(opts.mode)}
	if opts.mode == "mixed" {
		switch seq % 4 {
		case 0:
			spec.Operation = work.Publish
		case 1:
			spec.Operation = work.Digest
		default:
			spec.Operation = work.Wait
		}
	}
	switch spec.Operation {
	case work.Publish, work.Digest:
		spec.Input = fmt.Sprintf("synthetic %s %d/%d", group, client, seq)
	}
	if spec.Operation == work.Digest {
		spec.Iterations = 4096
	}
	return dispatch.Request{
		Token:   fmt.Sprintf("%s-%d-%d", group, client, seq),
		Channel: channel, DeadlineMS: opts.deadlineMS, Work: spec,
	}
}

func runLoadRequest(ctx context.Context, conn *service.Client, request dispatch.Request) measurement {
	started := time.Now()
	var submit service.Submission
	if err := conn.Call(ctx, "submit", request, &submit); err != nil {
		return measurement{errorCode: loadErrorCode(err)}
	}
	args := service.WaitRequest{Job: submit.Job.ID, WaitMS: request.DeadlineMS + 1000}
	var final dispatch.View
	if err := conn.Call(ctx, "wait", args, &final); err != nil {
		return measurement{job: submit.Job.ID, errorCode: loadErrorCode(err)}
	}
	return measurement{
		job: final.ID, status: final.Status, duration: time.Since(started), attempts: len(final.Attempts),
	}
}

func loadErrorCode(err error) string {
	var failure *service.Problem
	if errors.As(err, &failure) {
		return failure.Code
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "client_deadline"
	}
	if errors.Is(err, context.Canceled) {
		return "client_canceled"
	}
	return "connection_error"
}
