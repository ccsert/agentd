package transport_test

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/transport"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
)

type slowWorkspace struct {
	calls   atomic.Int32
	started chan struct{}
	stopped chan struct{}
}

func (*slowWorkspace) Name() string           { return "slow-workspace" }
func (*slowWorkspace) Mode() pb.WorkspaceMode { return pb.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR }
func (p *slowWorkspace) Prepare(ctx context.Context, _ string, _ *pb.WorkspaceSpec) (spi.PreparedWorkspace, error) {
	if p.calls.Add(1) == 1 {
		close(p.started)
		defer close(p.stopped)
	}
	<-ctx.Done()
	return spi.PreparedWorkspace{}, ctx.Err()
}

func slowWorkspaceClaim(id string) *pb.ClaimedRun {
	claim := claimedRun(id)
	claim.Spec.Workspace = &pb.WorkspaceSpec{Mode: pb.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR, LocalPath: "fixture"}
	return claim
}

func TestAttachCancelsPreparingClaim(t *testing.T) {
	workspace := &slowWorkspace{started: make(chan struct{}), stopped: make(chan struct{})}
	reports := make(chan *pb.CompleteRunRequest, 4)
	results := make(chan *pb.CommandResult, 1)
	hb := make(chan *pb.HeartbeatRequest, 1)
	var receiptAttempts atomic.Int32
	plane := &testPlane{
		complete: func(req *pb.CompleteRunRequest) (*pb.CompleteRunResponse, error) {
			reports <- req
			if receiptAttempts.Add(1) == 1 {
				return nil, connect.NewError(connect.CodeUnavailable, errors.New("try again"))
			}
			return &pb.CompleteRunResponse{Fenced: true}, nil
		},
		attach: func(ctx context.Context, stream *connect.BidiStream[pb.AttachRequest, pb.AttachResponse]) error {
			if _, err := stream.Receive(); err != nil {
				return err
			}
			assign := &pb.AttachResponse{Message: &pb.AttachResponse_AssignRun{AssignRun: slowWorkspaceClaim("opening")}}
			if err := stream.Send(assign); err != nil {
				return err
			}
			select {
			case <-workspace.started:
			case <-ctx.Done():
				return ctx.Err()
			}
			if err := stream.Send(assign); err != nil {
				return err
			}
			for {
				frame, err := stream.Receive()
				if err != nil {
					return err
				}
				if leases := frame.GetHeartbeat(); slices.Contains(leases.GetHeldRunIds(), "opening") {
					hb <- leases
					break
				}
			}
			cancel := &pb.CommandEnvelope{RunId: "opening", CommandId: "cancel-opening",
				Command: &pb.CommandEnvelope_CancelRun{CancelRun: &pb.CancelRunCommand{}}}
			if err := stream.Send(&pb.AttachResponse{Message: &pb.AttachResponse_Command{Command: cancel}}); err != nil {
				return err
			}
			for {
				frame, err := stream.Receive()
				if err != nil {
					return err
				}
				if result := frame.GetCommandResult(); result != nil {
					results <- result
				}
				if err := stream.Send(&pb.AttachResponse{Message: &pb.AttachResponse_Heartbeat{Heartbeat: &pb.HeartbeatResponse{}}}); err != nil {
					return err
				}
			}
		},
	}
	server := servePlane(t, plane, true, nil)
	tunnel, _, _, _ := tunnelFixture(t, server.URL, workspace)
	runTunnel(t, tunnel)
	if got := receive(t, hb); got.GetActiveRunCount() != 1 || !slices.Equal(got.GetHeldRunIds(), []string{"opening"}) {
		t.Fatalf("unexpected preparing heartbeat: %v", got)
	}
	if got := receive(t, results); !got.GetAccepted() || got.GetCommandId() != "cancel-opening" {
		t.Fatalf("unexpected cancellation receipt: %v", got)
	}
	receive(t, workspace.stopped)
	for range 2 {
		assertClaimFailure(t, receive(t, reports), "opening", pb.FailureCode_FAILURE_CODE_CANCELLED)
	}
	if got := workspace.calls.Load(); got != 1 {
		t.Fatalf("prepared %d times for the same lease", got)
	}
}

func TestPollingReleasesPreparingClaim(t *testing.T) {
	workspace := &slowWorkspace{started: make(chan struct{}), stopped: make(chan struct{})}
	reports := make(chan *pb.CompleteRunRequest, 1)
	var claims atomic.Int32
	plane := &testPlane{
		claim: func(req *pb.ClaimRunsRequest) (*pb.ClaimRunsResponse, error) {
			if claims.Add(1) == 1 {
				return &pb.ClaimRunsResponse{Runs: []*pb.ClaimedRun{slowWorkspaceClaim("released")}}, nil
			}
			select {
			case <-workspace.started:
				if slices.Contains(req.GetHeldRunIds(), "released") {
					if req.GetMaxClaims() != 1 {
						t.Errorf("preparing run is missing from admission count: %v", req)
					}
					return &pb.ClaimRunsResponse{ReleaseRunIds: []string{"released"}}, nil
				}
			default:
			}
			return &pb.ClaimRunsResponse{}, nil
		},
		complete: func(req *pb.CompleteRunRequest) (*pb.CompleteRunResponse, error) {
			select {
			case reports <- req:
			default:
			}
			return &pb.CompleteRunResponse{Accepted: true}, nil
		},
	}
	server := servePlane(t, plane, false, nil)
	tunnel, _, _, _ := tunnelFixture(t, server.URL, workspace)
	runTunnel(t, tunnel)
	receive(t, workspace.stopped)
	assertClaimFailure(t, receive(t, reports), "released", pb.FailureCode_FAILURE_CODE_CANCELLED)
}

func TestPollingReportsRunStartupFailure(t *testing.T) {
	reports := make(chan *pb.CompleteRunRequest, 1)
	var claims atomic.Int32
	plane := &testPlane{
		claim: func(*pb.ClaimRunsRequest) (*pb.ClaimRunsResponse, error) {
			if claims.Add(1) != 1 {
				return &pb.ClaimRunsResponse{}, nil
			}
			claim := claimedRun("missing-runtime")
			claim.Spec.RuntimeId = "unregistered-with-private-details"
			return &pb.ClaimRunsResponse{Runs: []*pb.ClaimedRun{claim}}, nil
		},
		complete: func(req *pb.CompleteRunRequest) (*pb.CompleteRunResponse, error) {
			reports <- req
			return &pb.CompleteRunResponse{Accepted: true}, nil
		},
	}
	server := servePlane(t, plane, false, nil)
	tunnel, _, _, _ := tunnelFixture(t, server.URL)
	runTunnel(t, tunnel)
	report := receive(t, reports)
	assertClaimFailure(t, report, "missing-runtime", pb.FailureCode_FAILURE_CODE_RUNTIME_NOT_INSTALLED)
	if report.GetFailure().GetMessage() != "runtime is not registered" {
		t.Fatalf("expected scrubbed runtime failure: %v", report)
	}
}

func assertClaimFailure(t *testing.T, report *pb.CompleteRunRequest, id string, code pb.FailureCode) {
	t.Helper()
	if report.GetMachineId() != "assigned-machine" || report.GetRunId() != id ||
		report.GetLeaseEpoch() != claimedRun(id).GetLease().GetLeaseEpoch() ||
		report.GetTerminalState() != pb.RunState_RUN_STATE_FAILED ||
		report.GetCleanupState() != pb.CleanupState_CLEANUP_STATE_CONFIRMED ||
		report.GetCompletedAt() == nil || report.GetFailure().GetCode() != code {
		t.Fatalf("unexpected startup completion: %v", report)
	}
}

func TestDaemonStartMapsWorkspaceBusy(t *testing.T) {
	workspace := &busyWorkspace{}
	_, kernel, _, _ := tunnelFixture(t, "", workspace)
	server := transport.NewDaemonServer(config.Config{}, "machine", kernel)
	_, err := server.StartRun(t.Context(), connect.NewRequest(&pb.StartRunRequest{Spec: slowWorkspaceClaim("busy").GetSpec()}))
	if got := connect.CodeOf(err); got != connect.CodeResourceExhausted {
		t.Fatalf("expected ResourceExhausted, got %v", err)
	}
}

type busyWorkspace struct{ slowWorkspace }

func (*busyWorkspace) Prepare(context.Context, string, *pb.WorkspaceSpec) (spi.PreparedWorkspace, error) {
	return spi.PreparedWorkspace{}, spi.ErrWorkspaceBusy
}

func TestPollingReportsAndLogsDriverStartupFailure(t *testing.T) {
	reports := make(chan *pb.CompleteRunRequest, 1)
	var claims atomic.Int32
	const secret = "fixture-secret-from-runtime"
	plane := &testPlane{
		claim: func(*pb.ClaimRunsRequest) (*pb.ClaimRunsResponse, error) {
			if claims.Add(1) != 1 {
				return &pb.ClaimRunsResponse{}, nil
			}
			claim := claimedRun("driver-rejection")
			claim.Spec.RunCredentials = map[string]string{"API_TOKEN": secret}
			return &pb.ClaimRunsResponse{Runs: []*pb.ClaimedRun{claim}}, nil
		},
		complete: func(req *pb.CompleteRunRequest) (*pb.CompleteRunResponse, error) {
			reports <- req
			return &pb.CompleteRunResponse{Accepted: true}, nil
		},
	}
	server := servePlane(t, plane, false, nil)
	_, kernel, store, driver := tunnelFixture(t, server.URL)
	const code = pb.FailureCode_FAILURE_CODE_RESUME_REJECTED
	driver.openErr = &spi.StartupError{Code: code, Message: "runtime rejected credential " + secret}
	logs := make(captureClaimLogs, 16)
	cfg := config.Config{ControlPlaneEndpoint: server.URL, Profile: "test", MaxConcurrentRuns: 2}
	tunnel := transport.NewTunnelClient(cfg, "configured-machine", "test-token", kernel, store,
		slog.New(slog.NewJSONHandler(logs, nil)))
	runTunnel(t, tunnel)
	report := receive(t, reports)
	assertClaimFailure(t, report, "driver-rejection", code)
	failure := report.GetFailure()
	if failure.GetRetryable() || strings.Contains(failure.GetMessage(), secret) || !strings.Contains(failure.GetMessage(), "native session") {
		t.Fatalf("unexpected failure detail: %v", failure)
	}

	for {
		line := receive(t, logs)
		if !strings.Contains(line, "assigned run could not start") {
			continue
		}
		for _, want := range []string{`"level":"WARN"`, `"run_id":"driver-rejection"`,
			`"runtime_id":"test-runtime"`, `"epoch":`, `"code":"` + code.String() + `"`,
			`"reason":"` + failure.GetMessage() + `"`} {
			if !strings.Contains(line, want) {
				t.Fatalf("missing %s in startup diagnostic: %s", want, line)
			}
		}
		if strings.Contains(line, secret) || strings.Contains(line, "rejected credential") {
			t.Fatalf("startup diagnostic contains raw runtime output: %s", line)
		}
		return
	}
}

type captureClaimLogs chan string

func (c captureClaimLogs) Write(p []byte) (int, error) {
	select {
	case c <- string(p):
	default:
	}
	return len(p), nil
}
