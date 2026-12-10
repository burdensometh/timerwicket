package work

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"time"

	"timerwicket/internal/timing"
)

type Identity struct {
	Job        uint64 `json:"job"`
	Attempt    uint32 `json:"attempt"`
	Channel    string `json:"channel"`
	Lane       string `json:"lane"`
	Generation uint64 `json:"generation"`
}

type Phase string

const (
	Started  Phase = "started"
	Prepared Phase = "prepared"
	Effect   Phase = "effect"
	Finished Phase = "finished"
)

type Trace struct {
	Identity
	Phase      Phase          `json:"phase"`
	Moment     timing.Reading `json:"moment"`
	Code       Code           `json:"code,omitempty"`
	Bytes      int64          `json:"bytes,omitempty"`
	EffectName string         `json:"effect_name,omitempty"`
}

type Code string

const (
	Done         Code = "done"
	Temporary    Code = "temporary"
	InvalidInput Code = "invalid_input"
	Interrupted  Code = "interrupted"
	IOError      Code = "io_error"
)

type Result struct {
	Code       Code        `json:"code"`
	Tick       timing.Tick `json:"finish_tick_ns"`
	SHA256     string      `json:"sha256,omitempty"`
	Bytes      int64       `json:"bytes,omitempty"`
	EffectName string      `json:"effect_name,omitempty"`
	Detail     string      `json:"detail,omitempty"`
}

var ErrPermit = errors.New("work no longer holds a commit permit")

// GateSet carries the gate instances captured when the owning request was
// admitted. Only the phase the spec selects is populated, but both point at
// the gate generation the request is bound to; later arms of the same name
// create distinct instances that cannot release this work.
type GateSet struct {
	Effect GateRef
	Result GateRef
}

// Permit serializes the visible effect and result commitment with the job's
// terminal decision. Making or syncing the staged file happens before it.
type Permit func(Identity, string, func() error) error

type Executor struct {
	clock   *timing.Clock
	files   *Files
	journal *TraceJournal
	gates   *Gates
	sink    func(Trace)
}

func NewExecutor(clock *timing.Clock, root string, sink func(Trace)) (*Executor, error) {
	files, err := OpenFiles(root)
	if err != nil {
		return nil, err
	}
	journal, err := OpenTraceJournal(files.Root())
	if err != nil {
		files.Close()
		return nil, err
	}
	return &Executor{clock: clock, files: files, journal: journal, gates: NewGates(clock), sink: sink}, nil
}

func (e *Executor) Close() error {
	return errors.Join(e.journal.Close(), e.files.Close())
}

func (e *Executor) Faults() uint64 {
	return e.journal.Failures()
}

func (e *Executor) Gates() *Gates { return e.gates }

func (e *Executor) mark(identity Identity, phase Phase, result Result) {
	item := Trace{
		Identity: identity, Phase: phase, Moment: e.clock.Read(),
		Code: result.Code, Bytes: result.Bytes, EffectName: result.EffectName,
	}
	e.journal.Record(item)
	if e.sink != nil {
		e.sink(item)
	}
}

func (e *Executor) Run(ctx context.Context, identity Identity, spec Spec, gates GateSet, permit Permit) (result Result) {
	e.mark(identity, Started, Result{})
	defer func() {
		if spec.GatePhase == GateBeforeResult {
			if err := e.gates.WaitRef(ctx, gates.Result); err != nil && result.EffectName == "" {
				result = fromError(err)
			}
		}
		result.Tick = e.clock.Now()
		e.mark(identity, Finished, result)
	}()
	if err := sleep(ctx, time.Duration(spec.WorkMS)*time.Millisecond); err != nil {
		return fromError(err)
	}
	if spec.FailFirst && identity.Attempt == 1 {
		return Result{Code: Temporary, Detail: "operation requested a first-attempt failure"}
	}
	switch spec.Operation {
	case Wait:
		return Result{Code: Done}
	case Digest:
		return digest(ctx, spec)
	case CheckFile:
		return e.checkFile(ctx, spec.Input)
	case Publish:
		return e.publish(ctx, identity, spec, gates, permit)
	default:
		return Result{Code: InvalidInput, Detail: "unknown operation"}
	}
}

func sleep(ctx context.Context, wait time.Duration) error {
	if wait == 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return ctx.Err()
	}
}

func digest(ctx context.Context, spec Spec) Result {
	value := sha256.Sum256([]byte(spec.Input))
	for round := 1; round < spec.Iterations; round++ {
		if round%64 == 0 {
			if err := ctx.Err(); err != nil {
				return fromError(err)
			}
		}
		value = sha256.Sum256(value[:])
	}
	return Result{Code: Done, SHA256: hex.EncodeToString(value[:]), Bytes: int64(len(spec.Input))}
}

func (e *Executor) checkFile(ctx context.Context, name string) Result {
	file, err := e.files.OpenInput(name)
	if err != nil {
		return Result{Code: InvalidInput, Detail: err.Error()}
	}
	defer file.Close()
	hash := sha256.New()
	buffer := make([]byte, 16*1024)
	var received int64
	for {
		if err := ctx.Err(); err != nil {
			return fromError(err)
		}
		n, readErr := file.Read(buffer)
		received += int64(n)
		if received > MaxFileBytes {
			return Result{Code: InvalidInput, Detail: "input exceeded byte limit"}
		}
		_, _ = hash.Write(buffer[:n])
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return fromError(readErr)
		}
	}
	return Result{Code: Done, SHA256: hex.EncodeToString(hash.Sum(nil)), Bytes: received}
}

func (e *Executor) publish(ctx context.Context, identity Identity, spec Spec, gates GateSet, permit Permit) Result {
	payload := spec.Input
	staged, err := e.files.Stage(identity, []byte(payload))
	if err != nil {
		return fromError(err)
	}
	defer staged.Discard()
	e.mark(identity, Prepared, Result{Bytes: int64(len(payload))})
	if spec.GatePhase == GateBeforeEffect {
		if err := e.gates.WaitRef(ctx, gates.Effect); err != nil {
			return fromError(err)
		}
	}
	if err := ctx.Err(); err != nil {
		return fromError(err)
	}
	name := filepath.Base(staged.final)
	if err := permit(identity, name, staged.Publish); err != nil {
		return fromError(err)
	}
	hash := sha256.Sum256([]byte(payload))
	result := Result{
		Code: Done, Bytes: int64(len(payload)),
		SHA256: hex.EncodeToString(hash[:]), EffectName: name,
	}
	e.mark(identity, Effect, result)
	return result
}

func fromError(err error) Result {
	switch {
	case errors.Is(err, ErrPermit), errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return Result{Code: Interrupted, Detail: err.Error()}
	default:
		return Result{Code: IOError, Detail: fmt.Sprintf("work failed: %v", err)}
	}
}
