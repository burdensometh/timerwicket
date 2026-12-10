package service

import "timerwicket/internal/dispatch"

// trialOperation handles the control-socket trial lifecycle operations.
func (s *session) trialOperation(request Request) (any, error) {
	supervisor := s.server.supervisor
	switch request.Op {
	case "start_trial":
		var args dispatch.TrialRequest
		if err := request.Decode(&args); err != nil {
			return nil, err
		}
		return supervisor.StartTrial(args)
	case "stop_trial":
		var args struct {
			Trial  uint64 `json:"trial"`
			Reason string `json:"reason,omitempty"`
		}
		if err := request.Decode(&args); err != nil {
			return nil, err
		}
		return supervisor.StopTrial(args.Trial, args.Reason)
	case "confirm_trial":
		var args struct {
			Trial  uint64 `json:"trial"`
			Reason string `json:"reason,omitempty"`
		}
		if err := request.Decode(&args); err != nil {
			return nil, err
		}
		return supervisor.ConfirmTrial(args.Trial, args.Reason)
	case "inspect_trial":
		var args struct {
			Trial uint64 `json:"trial"`
		}
		if err := request.Decode(&args); err != nil {
			return nil, err
		}
		return supervisor.InspectTrial(args.Trial)
	case "trials":
		var args dispatch.TrialFilter
		if err := request.Decode(&args); err != nil {
			return nil, err
		}
		return supervisor.Trials(args)
	default:
		return nil, &Problem{Code: "unknown_op", Message: "operation is unavailable on control socket"}
	}
}
