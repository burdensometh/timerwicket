package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"time"

	"timerwicket/internal/dispatch"
	"timerwicket/internal/policy"
	"timerwicket/internal/service"
)

type trialOptions struct {
	socket     string
	owner      string
	action     string
	trial      uint64
	reason     string
	durationMS int64
	patchJSON  string
	limit      int
	timeout    time.Duration
}

func trialCommand(ctx context.Context, args []string, out, errs io.Writer) error {
	set := flags("trial", errs)
	opts := trialOptions{}
	set.StringVar(&opts.socket, "socket", "", "control Unix socket")
	set.StringVar(&opts.owner, "owner", "operator", "client identity")
	set.StringVar(&opts.action, "action", "list", "start, stop, confirm, inspect, or list")
	set.Uint64Var(&opts.trial, "trial-id", 0, "trial id for stop, confirm, or inspect")
	set.StringVar(&opts.reason, "reason", "", "operator reason")
	set.Int64Var(&opts.durationMS, "duration-ms", 0, "monotonic trial duration in milliseconds")
	set.StringVar(&opts.patchJSON, "json", "{}", "policy patch object for start, or @path")
	set.IntVar(&opts.limit, "limit", 16, "maximum trials returned by list")
	set.DurationVar(&opts.timeout, "timeout", 5*time.Second, "whole command timeout")
	if err := parseFlags(set, args); err != nil {
		return err
	}
	if opts.timeout <= 0 || opts.timeout > 12*time.Minute {
		return errors.New("timeout must be positive and at most 12 minutes")
	}
	limited, cancel := context.WithTimeout(ctx, opts.timeout)
	defer cancel()
	conn, hello, err := openClient(limited, opts.socket, opts.owner)
	if err != nil {
		return err
	}
	defer conn.Close()
	if hello.Role != service.Control {
		return errors.New("trial requires the control socket")
	}

	switch opts.action {
	case "start":
		return startTrialCall(limited, conn, opts, out)
	case "stop":
		return trialLifecycleCall(limited, conn, "stop_trial", opts, out)
	case "confirm":
		return trialLifecycleCall(limited, conn, "confirm_trial", opts, out)
	case "inspect":
		if opts.trial == 0 {
			return errors.New("inspect requires -trial-id")
		}
		var view dispatch.TrialView
		if err := conn.Call(limited, "inspect_trial", map[string]uint64{"trial": opts.trial}, &view); err != nil {
			return err
		}
		return printJSON(out, view)
	case "list":
		var views []dispatch.TrialView
		if err := conn.Call(limited, "trials", dispatch.TrialFilter{Limit: opts.limit}, &views); err != nil {
			return err
		}
		return printJSON(out, views)
	default:
		return errors.New("unknown trial action; use start, stop, confirm, inspect, or list")
	}
}

func startTrialCall(ctx context.Context, conn *service.Client, opts trialOptions, out io.Writer) error {
	if opts.durationMS < 1 {
		return errors.New("start requires a positive -duration-ms")
	}
	raw, err := loadArguments(opts.patchJSON)
	if err != nil {
		return err
	}
	var patch policy.Patch
	if err := json.Unmarshal(raw, &patch); err != nil {
		return err
	}
	if opts.reason != "" {
		patch.Reason = opts.reason
	}
	request := dispatch.TrialRequest{Patch: patch, DurationMS: opts.durationMS}
	var result dispatch.TrialResult
	if err := conn.Call(ctx, "start_trial", request, &result); err != nil {
		return err
	}
	return printJSON(out, result)
}

func trialLifecycleCall(ctx context.Context, conn *service.Client, op string, opts trialOptions, out io.Writer) error {
	if opts.trial == 0 {
		return errors.New(op + " requires -trial-id")
	}
	args := map[string]any{"trial": opts.trial}
	if opts.reason != "" {
		args["reason"] = opts.reason
	}
	var result dispatch.TrialResult
	if err := conn.Call(ctx, op, args, &result); err != nil {
		return err
	}
	return printJSON(out, result)
}
