package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"timerwicket/internal/dispatch"
	"timerwicket/internal/policy"
	"timerwicket/internal/service"
	"timerwicket/internal/work"
)

func openClient(ctx context.Context, path, owner string) (*service.Client, service.Hello, error) {
	if path == "" {
		return nil, service.Hello{}, errors.New("socket path is required")
	}
	conn, err := service.Dial(ctx, path)
	if err != nil {
		return nil, service.Hello{}, err
	}
	hello, err := conn.Hello(ctx, owner)
	if err != nil {
		conn.Close()
		return nil, service.Hello{}, err
	}
	return conn, hello, nil
}

func call(ctx context.Context, args []string, out, errs io.Writer) error {
	set := flags("call", errs)
	socket := set.String("socket", "", "service Unix socket")
	owner := set.String("owner", "operator", "client identity")
	op := set.String("op", "ping", "operation name")
	arguments := set.String("json", "{}", "JSON argument object, or @path")
	interval := set.Duration("timeout", 5*time.Second, "whole call timeout")
	if err := parseFlags(set, args); err != nil {
		return err
	}
	if *interval <= 0 || *interval > 12*time.Minute {
		return errors.New("timeout must be positive and at most 12 minutes")
	}
	raw, err := loadArguments(*arguments)
	if err != nil {
		return err
	}
	limited, cancel := context.WithTimeout(ctx, *interval)
	defer cancel()
	conn, _, err := openClient(limited, *socket, *owner)
	if err != nil {
		return err
	}
	defer conn.Close()
	var reply json.RawMessage
	if err := conn.Call(limited, *op, raw, &reply); err != nil {
		return err
	}
	return printJSON(out, reply)
}

func loadArguments(arg string) (json.RawMessage, error) {
	if strings.HasPrefix(arg, "@") {
		file, err := os.Open(strings.TrimPrefix(arg, "@"))
		if err != nil {
			return nil, err
		}
		defer file.Close()
		data, err := io.ReadAll(io.LimitReader(file, service.MaxRequestBytes+1))
		if err != nil {
			return nil, err
		}
		arg = string(data)
	}
	if len(arg) > service.MaxRequestBytes {
		return nil, errors.New("JSON arguments exceed request limit")
	}
	trimmed := strings.TrimSpace(arg)
	if !json.Valid([]byte(trimmed)) || !strings.HasPrefix(trimmed, "{") {
		return nil, errors.New("arguments must be one JSON object")
	}
	return json.RawMessage(trimmed), nil
}

func runJob(ctx context.Context, args []string, out, errs io.Writer) error {
	set := flags("run", errs)
	socket := set.String("socket", "", "data Unix socket")
	owner := set.String("owner", "client", "client identity")
	channel := set.String("channel", string(policy.Standard), "standard, urgent, or background")
	deadline := set.Int64("deadline", 0, "deadline budget in milliseconds")
	token := set.String("token", "", "optional idempotency token")
	receipt := set.Int64("receipt-ms", 0, "reserve the terminal reply for this many ms (requires -token)")
	retry := set.Bool("retry", false, "permit one retry")
	operation := set.String("operation", string(work.Wait), "wait, digest, check_file, or publish")
	duration := set.Int64("work-ms", 0, "work delay in milliseconds")
	iterations := set.Int("iterations", 0, "digest iteration count")
	input := set.String("input", "", "operation input")
	failFirst := set.Bool("fail-first", false, "simulate a first-attempt temporary failure")
	interval := set.Duration("timeout", 5*time.Second, "end-to-end client timeout")
	if err := parseFlags(set, args); err != nil {
		return err
	}
	if *interval < time.Millisecond || *interval > 650*time.Second {
		return errors.New("client timeout is out of range")
	}
	request := dispatch.Request{
		Token: *token, Channel: policy.Channel(*channel), DeadlineMS: *deadline,
		Retry: *retry, ReceiptMS: *receipt,
		Work: work.Spec{
			Operation: work.Operation(*operation), WorkMS: *duration,
			Iterations: *iterations, Input: *input, FailFirst: *failFirst,
		},
	}
	if err := request.Work.Verify(); err != nil {
		return err
	}
	limited, cancel := context.WithTimeout(ctx, *interval)
	defer cancel()
	conn, hello, err := openClient(limited, *socket, *owner)
	if err != nil {
		return err
	}
	defer conn.Close()
	if hello.Role != service.Data {
		return errors.New("run requires the data socket")
	}
	var submit service.Submission
	if err := conn.Call(limited, "submit", request, &submit); err != nil {
		return err
	}
	var final dispatch.View
	if err := conn.Call(limited, "wait", service.WaitRequest{Job: submit.Job.ID, WaitMS: interval.Milliseconds()}, &final); err != nil {
		return fmt.Errorf("wait for job %d: %w", submit.Job.ID, err)
	}
	result := struct {
		PID        int                `json:"pid"`
		Connection uint64             `json:"connection"`
		Submit     service.Submission `json:"submit"`
		Final      dispatch.View      `json:"final"`
	}{hello.PID, hello.Connection, submit, final}
	if err := printJSON(out, result); err != nil {
		return err
	}
	if final.Status != dispatch.Succeeded {
		return fmt.Errorf("job %d ended as %s", final.ID, final.Status)
	}
	return nil
}
