package hooks

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"os/exec"
	"slices"
	"strings"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/procgroup"
	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

const maxHookOutput = 1 << 20

type stdioHook struct {
	hookInfo
	executable string
	args       []string
	sha256     string
}

func FromManifest(m config.HookManifest) (spi.LifecycleHook, error) {
	spec := m.Spec
	if strings.TrimSpace(m.Metadata.ID) == "" || strings.TrimSpace(spec.Executable) == "" || len(spec.HookPoints) == 0 {
		return nil, errors.New("hook id, executable and hook points are required")
	}
	if spec.TimeoutMs < 0 || int64(spec.TimeoutMs) > math.MaxInt64/int64(time.Millisecond) {
		return nil, fmt.Errorf("invalid hook timeout %d ms", spec.TimeoutMs)
	}
	h := &stdioHook{
		hookInfo: hookInfo{
			name: m.Metadata.ID, priority: spec.Priority,
			timeout: time.Duration(spec.TimeoutMs) * time.Millisecond,
		},
		executable: spec.Executable, args: slices.Clone(spec.Args), sha256: spec.SHA256,
	}
	for _, point := range spec.HookPoints {
		key := "HOOK_POINT_" + strings.TrimPrefix(strings.ToUpper(point), "HOOK_POINT_")
		value := agentdv1.HookPoint_value[key]
		if value == 0 {
			return nil, fmt.Errorf("invalid hook point %q", point)
		}
		h.points = append(h.points, agentdv1.HookPoint(value))
	}
	if spec.FailurePolicy != "" {
		key := "HOOK_FAILURE_POLICY_" + strings.TrimPrefix(strings.ToUpper(spec.FailurePolicy), "HOOK_FAILURE_POLICY_")
		value := agentdv1.HookFailurePolicy_value[key]
		if value == 0 {
			return nil, fmt.Errorf("invalid hook failure policy %q", spec.FailurePolicy)
		}
		h.policy = agentdv1.HookFailurePolicy(value)
	}
	return h, nil
}

func LoadFromManifests(manifests []config.HookManifest) ([]spi.LifecycleHook, error) {
	hooks := make([]spi.LifecycleHook, 0, len(manifests))
	for _, manifest := range manifests {
		hook, err := FromManifest(manifest)
		if err != nil {
			return nil, fmt.Errorf("hook %q: %w", manifest.Metadata.ID, err)
		}
		hooks = append(hooks, hook)
	}
	return hooks, nil
}

type hookOutput struct {
	buffer bytes.Buffer
	cancel context.CancelFunc
}

func (out *hookOutput) Write(data []byte) (int, error) {
	count := len(data)
	_, _ = out.buffer.Write(data[:min(count, maxHookOutput+1-out.buffer.Len())])
	if out.buffer.Len() > maxHookOutput {
		out.cancel()
	}
	return count, nil
}

func (h *stdioHook) invoke(ctx context.Context, point agentdv1.HookPoint, req, resp proto.Message) error {
	if h.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, h.timeout)
		defer cancel()
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	payload, err := protojson.Marshal(req)
	if err != nil {
		return fmt.Errorf("encode hook request: %w", err)
	}
	cmd := exec.Command(h.executable, h.args...)
	if cmd.Err != nil {
		return cmd.Err
	}
	// Command resolves the executable with LookPath. Hash that exact path.
	if h.sha256 != "" {
		if err := verifySHA256(cmd.Path, h.sha256); err != nil {
			return err
		}
	}
	output := &hookOutput{cancel: cancel}
	cmd.Env = append(cmd.Environ(), "AGENTD_HOOK_POINT="+point.String())
	cmd.Stdin = bytes.NewReader(payload)
	cmd.Stdout = output
	cmd.WaitDelay = time.Second
	procgroup.Configure(cmd)

	if err := runCtx.Err(); err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return err
	}
	assignErr := procgroup.Assign(cmd)
	terminated := make(chan struct{})
	stop := context.AfterFunc(runCtx, func() {
		procgroup.Terminate(cmd, 0)
		close(terminated)
	})
	var observeErr error
	if assignErr == nil {
		observeErr = procgroup.ObserveExit(cmd)
	}
	if stop() {
		procgroup.Terminate(cmd, 0)
	} else {
		<-terminated
	}
	err = cmd.Wait()

	switch {
	case ctx.Err() != nil:
		return ctx.Err()
	case assignErr != nil:
		return fmt.Errorf("assign hook process group: %w", assignErr)
	case output.buffer.Len() > maxHookOutput:
		return fmt.Errorf("hook stdout exceeds %d bytes", maxHookOutput)
	case observeErr != nil:
		return fmt.Errorf("observe hook exit: %w", observeErr)
	case err != nil:
		return fmt.Errorf("run hook executable: %w", err)
	case output.buffer.Len() == 0 && point == agentdv1.HookPoint_HOOK_POINT_AFTER_RUN_COMPLETED:
		return nil
	}
	if err := (protojson.UnmarshalOptions{DiscardUnknown: false}).Unmarshal(output.buffer.Bytes(), resp); err != nil {
		// Decoder diagnostics can include values written by the hook.
		return errors.New("invalid ProtoJSON hook response")
	}
	return nil
}

func invokeHook[R proto.Message](ctx context.Context, h *stdioHook, point agentdv1.HookPoint, req proto.Message, resp R) (R, error) {
	if err := h.invoke(ctx, point, req, resp); err != nil {
		var zero R
		return zero, fmt.Errorf("hook %q at %s: %w", h.Name(), point, err)
	}
	return resp, nil
}

func (h *stdioHook) BeforeStartRun(ctx context.Context, req *agentdv1.BeforeStartRunRequest) (*agentdv1.BeforeStartRunResponse, error) {
	return invokeHook(ctx, h, agentdv1.HookPoint_HOOK_POINT_BEFORE_START_RUN, req, &agentdv1.BeforeStartRunResponse{})
}

func (h *stdioHook) AfterWorkspacePrepare(ctx context.Context, req *agentdv1.AfterWorkspacePrepareRequest) (*agentdv1.AfterWorkspacePrepareResponse, error) {
	return invokeHook(ctx, h, agentdv1.HookPoint_HOOK_POINT_AFTER_WORKSPACE_PREPARE, req, &agentdv1.AfterWorkspacePrepareResponse{})
}

func (h *stdioHook) BeforeDeliverInput(ctx context.Context, req *agentdv1.BeforeDeliverInputRequest) (*agentdv1.BeforeDeliverInputResponse, error) {
	return invokeHook(ctx, h, agentdv1.HookPoint_HOOK_POINT_BEFORE_DELIVER_INPUT, req, &agentdv1.BeforeDeliverInputResponse{})
}

func (h *stdioHook) EvaluateInteraction(ctx context.Context, req *agentdv1.EvaluateInteractionRequest) (*agentdv1.EvaluateInteractionResponse, error) {
	return invokeHook(ctx, h, agentdv1.HookPoint_HOOK_POINT_EVALUATE_INTERACTION, req, &agentdv1.EvaluateInteractionResponse{})
}

func (h *stdioHook) AfterRunCompleted(ctx context.Context, req *agentdv1.AfterRunCompletedRequest) (*agentdv1.AfterRunCompletedResponse, error) {
	return invokeHook(ctx, h, agentdv1.HookPoint_HOOK_POINT_AFTER_RUN_COMPLETED, req, &agentdv1.AfterRunCompletedResponse{})
}
