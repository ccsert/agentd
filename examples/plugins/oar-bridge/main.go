// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"sync"
	"time"

	"agentd.dev/agentd/examples/plugins/internal/driverkit"
	"agentd.dev/agentd/internal/procgroup"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const runtimeID = "oar"

type bridge struct {
	agentdv1.UnimplementedDriverPluginServiceServer
	executable string
	args       []string
	sessions   sync.Map // plugin session ID -> *runner
}

type runner struct {
	log    *driverkit.Records
	runID  string
	cmd    *exec.Cmd
	stdout *os.File
	exited chan struct{}
	wg     sync.WaitGroup

	terminateOnce sync.Once
	cleanup       agentdv1.CleanupState
	waitErr       error

	mu         sync.Mutex
	stopping   bool
	finished   bool
	stopReason string
}

func main() {
	executable := os.Getenv("AGENTD_OAR_COMMAND")
	var args []string
	if raw := os.Getenv("AGENTD_OAR_ARGS"); raw != "" {
		if err := json.Unmarshal([]byte(raw), &args); err != nil {
			_, _ = io.WriteString(os.Stderr, "AGENTD_OAR_ARGS must be a JSON array of strings\n")
			os.Exit(2)
		}
	}
	driverkit.Serve(&bridge{executable: executable, args: args})
}

func capabilities() *agentdv1.RuntimeCapabilities {
	return &agentdv1.RuntimeCapabilities{AttributionTier: agentdv1.AttributionTier_ATTRIBUTION_TIER_OPAQUE}
}

func (*bridge) GetPluginManifest(context.Context, *agentdv1.GetPluginManifestRequest) (*agentdv1.GetPluginManifestResponse, error) {
	return driverkit.Manifest(runtimeID), nil
}

func (b *bridge) ProbePluginRuntime(_ context.Context, req *agentdv1.ProbePluginRuntimeRequest) (*agentdv1.ProbePluginRuntimeResponse, error) {
	if req.GetRuntimeId() != runtimeID {
		return nil, status.Error(codes.NotFound, "unknown OAR runtime")
	}
	path, err := exec.LookPath(b.executable)
	return &agentdv1.ProbePluginRuntimeResponse{Runtime: &agentdv1.RuntimeDescriptor{
		RuntimeId: runtimeID, DisplayName: "OAR NDJSON Bridge", Source: "plugin", Version: driverkit.Version,
		ProtocolFamily: agentdv1.ProtocolFamily_PROTOCOL_FAMILY_PLUGIN, Installed: err == nil,
		ExecutablePath: path, Capabilities: capabilities(),
	}}, nil
}

func (b *bridge) OpenPluginSession(ctx context.Context, req *agentdv1.OpenPluginSessionRequest) (*agentdv1.OpenPluginSessionResponse, error) {
	spec := req.GetSpec()
	if spec.GetRuntimeId() != runtimeID || spec.GetPrompt() == "" {
		return nil, status.Error(codes.InvalidArgument, "an OAR run spec with a prompt is required")
	}
	if spec.GetNativeSessionHandle() != "" || len(spec.GetMcpServers()) > 0 || spec.GetUserQuestionsMode() == "host" {
		return nil, status.Error(codes.FailedPrecondition, "resume, MCP, and host questions are unsupported")
	}
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	executable, err := exec.LookPath(b.executable)
	if err != nil {
		return nil, status.Error(codes.FailedPrecondition, "configure an executable AGENTD_OAR_COMMAND")
	}

	// The adapter reads this one request from stdin and writes OAR raw records.
	var input bytes.Buffer
	if err := json.NewEncoder(&input).Encode(struct {
		Type    string `json:"type"`
		InputID string `json:"inputId,omitempty"`
		Prompt  string `json:"prompt"`
	}{Type: "prompt", InputID: spec.GetInputId(), Prompt: spec.GetPrompt()}); err != nil {
		return nil, status.Error(codes.Internal, "could not encode runner prompt")
	}
	read, write, err := os.Pipe()
	if err != nil {
		return nil, status.Error(codes.Internal, "could not create runner stdout pipe")
	}
	defer func() { _ = write.Close() }()

	cmd := exec.Command(executable, b.args...)
	cmd.Dir = req.GetResolvedWorkdir()
	cmd.WaitDelay = time.Second
	cmd.Stdin, cmd.Stdout, cmd.Stderr = &input, write, os.Stderr
	procgroup.Configure(cmd)
	if err := cmd.Start(); err != nil {
		_ = read.Close()
		return nil, status.Error(codes.FailedPrecondition, "could not start the configured OAR runner")
	}
	if err := procgroup.Assign(cmd); err != nil {
		_ = procgroup.Terminate(cmd, 0)
		_ = cmd.Wait()
		_ = read.Close()
		return nil, status.Error(codes.Internal, "could not track the OAR runner process group")
	}

	r := &runner{
		log: driverkit.NewRecords(spec), runID: spec.GetRunId(), stdout: read, cmd: cmd, exited: make(chan struct{}),
	}
	r.log.Control("", &agentdv1.ControlEvent{Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_SESSION_OPENED})
	r.wg.Go(func() {
		r.waitErr = cmd.Wait()
		close(r.exited)
		r.terminate(0)
	})
	r.wg.Go(r.read)
	if err := ctx.Err(); err != nil {
		r.stop("opening the runner was cancelled", true)
		r.wg.Wait()
		return nil, status.FromContextError(err).Err()
	}
	b.sessions.Store(r.log.ID, r)
	return r.log.OpenResponse(capabilities()), nil
}

func (b *bridge) session(id string) (*runner, error) {
	value, ok := b.sessions.Load(id)
	if !ok {
		return nil, status.Error(codes.NotFound, "unknown OAR session")
	}
	return value.(*runner), nil
}

func (b *bridge) DeliverPluginInput(_ context.Context, req *agentdv1.DeliverPluginInputRequest) (*agentdv1.DeliverPluginInputResponse, error) {
	r, err := b.session(req.GetPluginSessionId())
	if err != nil {
		return nil, err
	}
	return &agentdv1.DeliverPluginInputResponse{Result: &agentdv1.CommandResult{
		CommandId: req.GetCommandId(), RunId: r.runID, ProcessedAt: timestamppb.Now(),
		DeliveryStatus: agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED,
		Failure:        unsupported("the one-shot runner takes its prompt at session open"),
	}}, nil
}

func (b *bridge) AbortPluginSession(_ context.Context, req *agentdv1.AbortPluginSessionRequest) (*agentdv1.AbortPluginSessionResponse, error) {
	r, err := b.session(req.GetPluginSessionId())
	if err != nil {
		return nil, err
	}
	if !r.stop(req.GetReason(), false) {
		return &agentdv1.AbortPluginSessionResponse{Failure: unsupported("runner already finished")}, nil
	}
	return &agentdv1.AbortPluginSessionResponse{Accepted: true}, nil
}

func (b *bridge) WithdrawPluginInput(_ context.Context, req *agentdv1.WithdrawPluginInputRequest) (*agentdv1.WithdrawPluginInputResponse, error) {
	if _, err := b.session(req.GetPluginSessionId()); err != nil {
		return nil, err
	}
	return &agentdv1.WithdrawPluginInputResponse{Failure: unsupported("the bridge has no input queue")}, nil
}

func (b *bridge) AnswerPluginInteraction(_ context.Context, req *agentdv1.AnswerPluginInteractionRequest) (*agentdv1.AnswerPluginInteractionResponse, error) {
	if _, err := b.session(req.GetPluginSessionId()); err != nil {
		return nil, err
	}
	return &agentdv1.AnswerPluginInteractionResponse{Failure: unsupported("interactive requests are unsupported")}, nil
}

func (b *bridge) StreamPluginRecords(req *agentdv1.StreamPluginRecordsRequest, stream agentdv1.DriverPluginService_StreamPluginRecordsServer) error {
	r, err := b.session(req.GetPluginSessionId())
	if err != nil {
		return err
	}
	return r.log.Stream(req.GetAfterSeq(), stream)
}

func (b *bridge) ClosePluginSession(_ context.Context, req *agentdv1.ClosePluginSessionRequest) (*agentdv1.ClosePluginSessionResponse, error) {
	r, err := b.session(req.GetPluginSessionId())
	if err != nil {
		return nil, err
	}
	r.stop("runner session closed", req.GetForce())
	r.wg.Wait()
	b.sessions.Delete(req.GetPluginSessionId())
	return &agentdv1.ClosePluginSessionResponse{CleanupState: r.cleanup}, nil
}

func (r *runner) terminate(grace time.Duration) {
	r.terminateOnce.Do(func() {
		r.cleanup = procgroup.Terminate(r.cmd, grace)
		if r.cleanup != agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED {
			_ = r.stdout.Close()
		}
	})
}

func (r *runner) stop(reason string, force bool) bool {
	r.mu.Lock()
	if r.finished {
		r.mu.Unlock()
		return false
	}
	if !r.stopping {
		r.stopping, r.stopReason = true, reason
	}
	r.mu.Unlock()
	grace := 300 * time.Millisecond
	if force {
		grace = 0
	}
	r.terminate(grace)
	return true
}

func (r *runner) read() {
	var rootState agentdv1.RunState
	var turn string
	err := scanRecords(bufio.NewScanner(r.stdout), func(rec *agentdv1.RecordEnvelope) {
		if rec.AgentPath != nil && len(rec.AgentPath) == 0 && rec.GetControlEvent().GetKind() == agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED {
			rootState, turn = rec.GetControlEvent().GetRunState(), rec.GetTurnId()
		}
		r.log.Append(rec)
	})
	_ = r.stdout.Close()
	if err != nil {
		r.terminate(0)
	}
	<-r.exited
	r.terminate(0)

	r.mu.Lock()
	defer r.mu.Unlock()
	r.finished = true
	terminal := &agentdv1.ControlEvent{
		Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL, RunState: rootState, CleanupState: r.cleanup,
	}
	switch {
	case r.stopping:
		terminal.RunState = agentdv1.RunState_RUN_STATE_CANCELLED
		terminal.Failure = &agentdv1.FailureDetail{Code: agentdv1.FailureCode_FAILURE_CODE_CANCELLED, Message: r.stopReason}
	case err != nil:
		terminal.RunState = agentdv1.RunState_RUN_STATE_FAILED
		terminal.Failure = &agentdv1.FailureDetail{Code: agentdv1.FailureCode_FAILURE_CODE_INTERNAL, Message: "OAR runner output failed or exceeded the NDJSON line limit"}
	case r.waitErr != nil || rootState == agentdv1.RunState_RUN_STATE_UNSPECIFIED:
		terminal.RunState = agentdv1.RunState_RUN_STATE_FAILED
		terminal.Failure = &agentdv1.FailureDetail{Code: agentdv1.FailureCode_FAILURE_CODE_PROCESS_CRASHED, Message: "OAR runner failed or exited without a root turn outcome"}
	case rootState == agentdv1.RunState_RUN_STATE_FAILED:
		terminal.Failure = &agentdv1.FailureDetail{Code: agentdv1.FailureCode_FAILURE_CODE_INTERNAL, Message: "OAR runner reported a failed root turn"}
	case rootState == agentdv1.RunState_RUN_STATE_CANCELLED:
		terminal.Failure = &agentdv1.FailureDetail{Code: agentdv1.FailureCode_FAILURE_CODE_CANCELLED, Message: "OAR runner reported an aborted root turn"}
	}
	r.log.Control(turn, terminal)
}

func unsupported(message string) *agentdv1.FailureDetail {
	return &agentdv1.FailureDetail{Code: agentdv1.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: message}
}
