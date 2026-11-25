package work

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

type Operation string

const (
	Wait      Operation = "wait"
	Digest    Operation = "digest"
	CheckFile Operation = "check_file"
	Publish   Operation = "publish"
)

const (
	MaxDelay      = 30 * time.Second
	MaxFileBytes  = 256 * 1024
	MaxIterations = 50000
	MaxTextBytes  = 4096
)

type Spec struct {
	Operation  Operation `json:"operation"`
	WorkMS     int64     `json:"work_ms,omitempty"`
	Iterations int       `json:"iterations,omitempty"`
	Input      string    `json:"input,omitempty"`
	FailFirst  bool      `json:"fail_first,omitempty"`
	Gate       string    `json:"gate,omitempty"`
	GatePhase  GatePhase `json:"gate_phase,omitempty"`
}

func (s Spec) Verify() error {
	if s.WorkMS < 0 || s.WorkMS > MaxDelay.Milliseconds() {
		return errors.New("work_ms is outside the accepted range")
	}
	if len(s.Input) > MaxTextBytes {
		return errors.New("work input is too large")
	}
	if s.Gate == "" && s.GatePhase != "" || s.Gate != "" && !NameOK(s.Gate) {
		return errors.New("gate phase requires a valid gate name")
	}
	if s.Gate != "" {
		if s.GatePhase != GateBeforeResult && s.GatePhase != GateBeforeEffect {
			return errors.New("an operation gate needs a supported phase")
		}
		if s.GatePhase == GateBeforeEffect && s.Operation != Publish {
			return errors.New("only publish can wait before an effect")
		}
	}
	switch s.Operation {
	case Wait:
		if s.Iterations != 0 || s.Input != "" {
			return errors.New("wait accepts a duration only")
		}
	case Digest:
		if s.Iterations < 1 || s.Iterations > MaxIterations {
			return fmt.Errorf("digest iterations must be between 1 and %d", MaxIterations)
		}
	case CheckFile:
		if !NameOK(s.Input) || s.Iterations != 0 {
			return errors.New("check_file expects a single named input")
		}
	case Publish:
		if s.Iterations != 0 {
			return errors.New("publish does not accept iterations")
		}
	default:
		return errors.New("unknown operation")
	}
	return nil
}

func NameOK(name string) bool {
	if len(name) < 1 || len(name) > 80 || strings.HasPrefix(name, ".") {
		return false
	}
	for _, ch := range name {
		if (ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'z') || ch == '-' || ch == '.' || ch == '_' {
			continue
		}
		return false
	}
	return true
}
