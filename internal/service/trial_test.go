package service

import (
	"context"
	"testing"
	"time"

	"timerwicket/internal/dispatch"
	"timerwicket/internal/policy"
	"timerwicket/internal/work"
)

func dialPair(t *testing.T, dataPath, controlPath string) (*Client, *Client) {
	t.Helper()
	ctx := context.Background()
	data, err := Dial(ctx, dataPath)
	if err != nil {
		t.Fatalf("dial data: %v", err)
	}
	if _, err := data.Hello(ctx, "trial-data"); err != nil {
		t.Fatalf("data hello: %v", err)
	}
	control, err := Dial(ctx, controlPath)
	if err != nil {
		t.Fatalf("dial control: %v", err)
	}
	if _, err := control.Hello(ctx, "trial-operator"); err != nil {
		t.Fatalf("control hello: %v", err)
	}
	t.Cleanup(func() {
		_ = data.Close()
		_ = control.Close()
	})
	return data, control
}

func startTestServer(t *testing.T) *Server {
	t.Helper()
	server, err := Start(context.Background(), Settings{
		Socket:        t.TempDir() + "/data.sock",
		ControlSocket: t.TempDir() + "/control.sock",
		Workdir:       t.TempDir(),
		Config:        policy.Default(),
		SamplePeriod:  100 * time.Millisecond,
		EventCapacity: 256,
	})
	if err != nil {
		t.Fatalf("start server: %v", err)
	}
	t.Cleanup(func() { _ = server.Close() })
	return server
}

func TestTrialOverSocketKeepsConnectionAndInFlightWork(t *testing.T) {
	server := startTestServer(t)
	data, control := dialPair(t, server.data.Addr().String(), server.control.Addr().String())
	ctx := context.Background()

	// A long job starts before the trial and must survive both the trial
	// application and its automatic reversion.
	var submission Submission
	if err := data.Call(ctx, "submit", dispatch.Request{
		Token: "in-flight", Channel: policy.Standard, DeadlineMS: 8000,
		Work: work.Spec{Operation: work.Wait, WorkMS: 400},
	}, &submission); err != nil {
		t.Fatalf("submit: %v", err)
	}
	var policyReply policy.Revision
	if err := control.Call(ctx, "policy", struct{}{}, &policyReply); err != nil {
		t.Fatal(err)
	}

	var started dispatch.TrialResult
	if err := control.Call(ctx, "start_trial", dispatch.TrialRequest{
		Patch: policy.Patch{
			Expected: policyReply.Generation, Reason: "socket trial",
			Routes: map[policy.Channel]policy.Lane{policy.Background: policy.High},
		},
		DurationMS: 60,
	}, &started); err != nil {
		t.Fatalf("start_trial: %v", err)
	}
	if started.Trial.Status != dispatch.TrialActive {
		t.Fatalf("trial status = %s", started.Trial.Status)
	}

	// The original data connection remains usable throughout the trial.
	var ping Health
	if err := data.Call(ctx, "ping", struct{}{}, &ping); err != nil {
		t.Fatalf("connection did not survive trial start: %v", err)
	}

	// Wait for automatic expiry through the public protocol.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		var view dispatch.TrialView
		if err := control.Call(ctx, "inspect_trial", map[string]uint64{"trial": started.Trial.ID}, &view); err != nil {
			t.Fatalf("inspect_trial: %v", err)
		}
		if view.Status == dispatch.TrialExpired {
			break
		}
		time.Sleep(5 * time.Millisecond)
		if time.Now().After(deadline) {
			t.Fatal("trial never expired over the socket")
		}
	}

	var final dispatch.View
	if err := data.Call(ctx, "wait", WaitRequest{Job: submission.Job.ID, WaitMS: 5000}, &final); err != nil {
		t.Fatalf("wait in-flight job: %v", err)
	}
	if final.Status != dispatch.Succeeded {
		t.Fatalf("in-flight job ended as %s; trial activity must not interrupt work", final.Status)
	}

	// The route returned to its baseline after the fenced expiry.
	var restored policy.Revision
	if err := control.Call(ctx, "policy", struct{}{}, &restored); err != nil {
		t.Fatal(err)
	}
	if restored.Config.Routes[policy.Background] != policy.Bulk {
		t.Fatalf("route after expiry = %s", restored.Config.Routes[policy.Background])
	}

	var page []dispatch.TrialView
	if err := control.Call(ctx, "trials", dispatch.TrialFilter{Limit: 8}, &page); err != nil {
		t.Fatalf("trials: %v", err)
	}
	if len(page) != 1 || page[0].Status != dispatch.TrialExpired {
		t.Fatalf("trial page = %+v", page)
	}
}

func TestConfirmAndStopOverSocket(t *testing.T) {
	server := startTestServer(t)
	_, control := dialPair(t, server.data.Addr().String(), server.control.Addr().String())
	ctx := context.Background()

	var current policy.Revision
	if err := control.Call(ctx, "policy", struct{}{}, &current); err != nil {
		t.Fatal(err)
	}
	var confirmed dispatch.TrialResult
	if err := control.Call(ctx, "start_trial", dispatch.TrialRequest{
		Patch: policy.Patch{
			Expected: current.Generation, Reason: "kept",
			Routes: map[policy.Channel]policy.Lane{policy.Urgent: policy.Regular},
		},
		DurationMS: 3000,
	}, &confirmed); err != nil {
		t.Fatal(err)
	}
	var confirmReply dispatch.TrialResult
	if err := control.Call(ctx, "confirm_trial",
		map[string]any{"trial": confirmed.Trial.ID, "reason": "keep"}, &confirmReply); err != nil {
		t.Fatalf("confirm_trial: %v", err)
	}
	if confirmReply.Trial.Status != dispatch.TrialConfirmed {
		t.Fatalf("status = %s", confirmReply.Trial.Status)
	}

	var latest policy.Revision
	if err := control.Call(ctx, "policy", struct{}{}, &latest); err != nil {
		t.Fatal(err)
	}
	var stopped dispatch.TrialResult
	if err := control.Call(ctx, "start_trial", dispatch.TrialRequest{
		Patch: policy.Patch{
			Expected: latest.Generation, Reason: "short one",
			Routes: map[policy.Channel]policy.Lane{policy.Standard: policy.Bulk},
		},
		DurationMS: 3000,
	}, &stopped); err != nil {
		t.Fatal(err)
	}
	var stopReply dispatch.TrialResult
	if err := control.Call(ctx, "stop_trial",
		map[string]any{"trial": stopped.Trial.ID}, &stopReply); err != nil {
		t.Fatalf("stop_trial: %v", err)
	}
	if stopReply.Trial.Status != dispatch.TrialStopped || !stopReply.Trial.Reversions[0].Reverted {
		t.Fatalf("stop reply = %+v", stopReply)
	}
}
