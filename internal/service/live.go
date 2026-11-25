package service

import "timerwicket/internal/dispatch"

func (s *session) liveOperation(request Request) (any, error) {
	supervisor := s.server.supervisor
	switch request.Op {
	case "transition":
		var args dispatch.Transition
		if err := request.Decode(&args); err != nil {
			return nil, err
		}
		return supervisor.Transition(args)
	case "arm_gate":
		var args struct {
			Name   string `json:"name"`
			HoldMS int64  `json:"hold_ms"`
		}
		if err := request.Decode(&args); err != nil {
			return nil, err
		}
		return supervisor.ArmGate(args.Name, args.HoldMS)
	case "release_gate", "forget_gate":
		var args struct {
			Name string `json:"name"`
		}
		if err := request.Decode(&args); err != nil {
			return nil, err
		}
		if request.Op == "release_gate" {
			return supervisor.ReleaseGate(args.Name)
		}
		return supervisor.ForgetGate(args.Name)
	default:
		if err := request.Decode(&struct{}{}); err != nil {
			return nil, err
		}
		return supervisor.GateViews(), nil
	}
}
