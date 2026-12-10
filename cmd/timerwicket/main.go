package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"timerwicket/internal/policy"
	"timerwicket/internal/service"
)

const usage = `timerwicket <command> [options]

  serve           start data and control Unix sockets
  call            issue a single JSONL operation
  run             submit and wait for a job on one connection
  exercise        run a mixed synthetic workload on persistent connections
  capture         collect a live observation window
  ledger          inspect active request deadlines
  trial           start, confirm, stop, or inspect timed policy trials
  trace           inspect the physical worker journal of an existing run
  defaults        print a complete default policy file
`

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := execute(ctx, os.Args[1:], os.Stdout, os.Stderr); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func execute(ctx context.Context, args []string, out, errs io.Writer) error {
	if len(args) == 0 {
		fmt.Fprint(errs, usage)
		return errors.New("a command is required")
	}
	switch args[0] {
	case "help", "-h", "--help":
		_, err := fmt.Fprint(out, usage)
		return err
	case "serve":
		return serve(ctx, args[1:], out, errs)
	case "call":
		return call(ctx, args[1:], out, errs)
	case "run":
		return runJob(ctx, args[1:], out, errs)
	case "exercise":
		return exercise(ctx, args[1:], out, errs)
	case "capture":
		return capture(ctx, args[1:], out, errs)
	case "ledger":
		return deadlineLedger(ctx, args[1:], out, errs)
	case "trial":
		return trialCommand(ctx, args[1:], out, errs)
	case "trace":
		return trace(args[1:], out, errs)
	case "defaults":
		if len(args) > 1 {
			return errors.New("defaults accepts no arguments")
		}
		return printJSON(out, policy.Default())
	default:
		return fmt.Errorf("unknown command %q", args[0])
	}
}

func flags(name string, errs io.Writer) *flag.FlagSet {
	set := flag.NewFlagSet(name, flag.ContinueOnError)
	set.SetOutput(errs)
	return set
}

func parseFlags(set *flag.FlagSet, args []string) error {
	if err := set.Parse(args); err != nil {
		return err
	}
	if set.NArg() != 0 {
		return fmt.Errorf("unexpected argument %q", set.Arg(0))
	}
	return nil
}

func printJSON(out io.Writer, value any) error {
	encoder := json.NewEncoder(out)
	encoder.SetIndent("", "  ")
	return encoder.Encode(value)
}

func serve(ctx context.Context, args []string, out, errs io.Writer) error {
	set := flags("serve", errs)
	data := set.String("socket", "", "data Unix socket")
	control := set.String("control", "", "control Unix socket")
	dir := set.String("workdir", "", "run directory containing inputs and effects")
	configFile := set.String("policy", "", "complete initial JSON policy")
	period := set.Duration("sample-period", 200*time.Millisecond, "interval between process samples")
	capacity := set.Int("events", 2048, "number of retained application events")
	if err := parseFlags(set, args); err != nil {
		return err
	}
	config, err := policy.Load(*configFile)
	if err != nil {
		return fmt.Errorf("load policy: %w", err)
	}
	instance, err := service.Start(ctx, service.Settings{
		Socket: *data, ControlSocket: *control, Workdir: *dir,
		Config: config, SamplePeriod: *period, EventCapacity: *capacity,
	})
	if err != nil {
		return err
	}
	ready := struct {
		PID     int    `json:"pid"`
		Socket  string `json:"socket"`
		Control string `json:"control"`
		Workdir string `json:"workdir"`
	}{os.Getpid(), *data, *control, *dir}
	if err := json.NewEncoder(out).Encode(ready); err != nil {
		return errors.Join(err, instance.Close())
	}
	<-instance.Done()
	return instance.Close()
}
