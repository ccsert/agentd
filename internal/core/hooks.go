package core

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

func (k *Kernel) WithLifecycleHooks(hooks ...spi.LifecycleHook) *Kernel {
	k.mu.Lock()
	defer k.mu.Unlock()
	for _, h := range hooks {
		if h != nil {
			k.lifecycleHooks = append(k.lifecycleHooks, h)
		}
	}
	k.lifecycleHooks = spi.SortLifecycleHooks(k.lifecycleHooks)
	return k
}

func (k *Kernel) ReplaceLifecycleHooks(hooks []spi.LifecycleHook) {
	k.mu.Lock()
	defer k.mu.Unlock()
	next := slices.DeleteFunc(slices.Clone(hooks), func(h spi.LifecycleHook) bool { return h == nil })
	k.lifecycleHooks = spi.SortLifecycleHooks(next)
}

func (k *Kernel) LifecycleHooks() []spi.LifecycleHook {
	k.mu.RLock()
	defer k.mu.RUnlock()
	return slices.Clone(k.lifecycleHooks)
}

func (k *Kernel) hooksAt(point pb.HookPoint) []spi.LifecycleHook {
	hooks := k.LifecycleHooks()
	return slices.DeleteFunc(hooks, func(h spi.LifecycleHook) bool { return !spi.HookSupportsPoint(h, point) })
}

func callHook[Request, Response any](k *Kernel, ctx context.Context, h spi.LifecycleHook, call func(context.Context, *Request) (*Response, error), req *Request) (*Response, error) {
	timeout := h.Timeout()
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, min(timeout, 30*time.Second))
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	type outcome struct {
		response *Response
		err      error
	}
	result := make(chan outcome, 1)
	k.wg.Go(func() {
		response, err := call(ctx, req)
		result <- outcome{response, err}
	})
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case got := <-result:
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if got.response == nil && got.err == nil {
			got.err = errors.New("empty hook response")
		}
		return got.response, got.err
	}
}

func hookFailure(r *Redactor, h spi.LifecycleHook, reason string) *PolicyError {
	return &PolicyError{Code: pb.FailureCode_FAILURE_CODE_HOOK_REJECTED, Message: scrub(r, fmt.Sprintf("hook %q rejected request: %s", h.Name(), reason))}
}

func gateHook(r *Redactor, h spi.LifecycleHook, allow bool, reason string, err error) error {
	if err != nil {
		if h.FailurePolicy() == pb.HookFailurePolicy_HOOK_FAILURE_POLICY_FAIL_OPEN {
			return nil
		}
		// Hook errors can embed arbitrary subprocess output and response data.
		reason = "execution failed"
		if errors.Is(err, context.DeadlineExceeded) {
			reason = "deadline exceeded"
		}
	} else if allow {
		return nil
	}
	return hookFailure(r, h, reason)
}

func runHookContext(spec *pb.RunSpec, origin pb.RunOrigin) *pb.HookRunContext {
	return &pb.HookRunContext{RunId: spec.GetRunId(), SessionId: spec.GetSessionId(), RuntimeId: spec.GetRuntimeId(),
		Origin: origin, CollaborationMode: spec.GetCollaborationMode(), LocalSyncMode: spec.GetLocalSyncMode(),
		CorrelationRef: maps.Clone(spec.GetCorrelationRef()), Metadata: maps.Clone(spec.GetMetadata())}
}

func (k *Kernel) beforeStartRun(ctx context.Context, spec *pb.RunSpec, origin pb.RunOrigin, policy HybridPolicy, bundle *pb.CapabilityBundle, r *Redactor, modelFromProvider bool) error {
	for _, h := range k.hooksAt(pb.HookPoint_HOOK_POINT_BEFORE_START_RUN) {
		clean := proto.CloneOf(spec)
		if clean.Workspace != nil {
			clean.Workspace.RestoreTransfer = nil
		}
		clean.RunCredentials = nil
		stripSkillTransfers(clean.GetSkills())
		maskWorkspace(r, clean.GetWorkspace())
		for _, server := range clean.GetMcpServers() {
			if server != nil {
				server.BearerToken = ""
				server.Env = maskedEnv(r, server.Env)
			}
		}
		req := &pb.BeforeStartRunRequest{Context: runHookContext(spec, origin), Spec: clean}
		scrubHookMessage(r, req.ProtoReflect())
		restoreProviderPlaceholderRefs(clean.GetModelProvider(), spec.GetModelProvider())
		res, err := callHook(k, ctx, h, h.BeforeStartRun, req)
		if err == nil && !res.GetAllow() {
			registerNamedRedactions(r, res.GetPatch().GetNamedRedactions())
		}
		if rejection := gateHook(r, h, res.GetAllow(), res.GetDenyReason(), err); rejection != nil {
			return rejection
		}
		if err == nil && res.GetPatch() != nil {
			registerSkillTransferSecrets(r, res.GetPatch().GetExtraSkills())
			if err := applyHookPatch(spec, bundle, res.GetPatch(), r); err != nil {
				return hookFailure(r, h, err.Error())
			}
			patch := res.GetPatch()
			modelFromProvider = modelFromProvider && patch.GetModelOverride() == ""
			if modelFromProvider && patch.GetModelProviderOverride() != nil {
				spec.Model = spec.GetModelProvider().GetDefaultModel()
			}
			if err := applyRunPolicy(spec, origin, policy, bundle.GetPolicy()); err != nil {
				return err
			}
			if spec.GetForkSession() {
				if err := k.checkForkCapability(ctx, spec); err != nil {
					return err
				}
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return validateProviderCredentials(spec.GetModelProvider(), platformModelProvider(bundle, spec.GetRuntimeId()))
}

func (k *Kernel) afterWorkspacePrepare(ctx context.Context, spec *pb.RunSpec, p spi.PreparedWorkspace, origin pb.RunOrigin, r *Redactor) error {
	for _, h := range k.hooksAt(pb.HookPoint_HOOK_POINT_AFTER_WORKSPACE_PREPARE) {
		ws := proto.CloneOf(spec.GetWorkspace())
		maskWorkspace(r, ws)
		req := &pb.AfterWorkspacePrepareRequest{Context: runHookContext(spec, origin), Spec: ws, Prepared: preparedInfo(p)}
		scrubHookMessage(r, req.ProtoReflect())
		res, err := callHook(k, ctx, h, h.AfterWorkspacePrepare, req)
		if err == nil {
			registerNamedRedactions(r, res.GetNamedRedactions())
		}
		if rejection := gateHook(r, h, res.GetAllow(), res.GetDenyReason(), err); rejection != nil {
			return rejection
		}
		if err == nil {
			applyHookExtras(spec, res.GetExtraEnv(), res.GetExtraMetadata(), res.GetExtraRunCredentials(), r)
		}
	}
	return ctx.Err()
}

func (k *Kernel) beforeDeliverInput(ctx context.Context, ar *activeRun, commandID string, sender *pb.ActorRef, input *pb.DeliverInputCommand) (*pb.DeliverInputCommand, *pb.FailureDetail) {
	for _, h := range k.hooksAt(pb.HookPoint_HOOK_POINT_BEFORE_DELIVER_INPUT) {
		req := &pb.BeforeDeliverInputRequest{Context: proto.CloneOf(ar.hookContext), CommandId: commandID, Sender: proto.CloneOf(sender), Input: proto.CloneOf(input)}
		scrubHookMessage(ar.redactor, req.ProtoReflect())
		res, err := callHook(k, ctx, h, h.BeforeDeliverInput, req)
		if err == nil {
			registerNamedRedactions(ar.redactor, res.GetNamedRedactions())
		}
		if rejection := gateHook(ar.redactor, h, res.GetAllow(), res.GetDenyReason(), err); rejection != nil {
			return nil, &pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_HOOK_REJECTED, Message: rejection.Error()}
		}
		if err == nil && res.GetMutatedInput() != nil {
			mutated := proto.CloneOf(res.GetMutatedInput())
			if mutated.GetInputId() == "" {
				mutated.InputId = input.GetInputId()
			}
			if mutated.GetMode() == pb.DeliveryMode_DELIVERY_MODE_UNSPECIFIED {
				mutated.Mode = input.GetMode()
			}
			input = mutated
		}
	}
	return input, nil
}

func (k *Kernel) evaluateInteraction(ctx context.Context, ar *activeRun, rec *pb.ControlEvent, requestID string) {
	if rec.GetKind() != pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED || rec.GetInteraction() == nil || ctx.Err() != nil {
		return
	}
	if rec.GetInteraction().GetKind() == spi.InteractionKindSecret {
		return
	}
	hooks := k.hooksAt(pb.HookPoint_HOOK_POINT_EVALUATE_INTERACTION)
	if len(hooks) == 0 {
		return
	}
	if requestID == "" || ar.interactionSlots.Load() >= 4 || len(ar.interactions) >= 4096 || ar.interactions[requestID] {
		return
	}
	pending := ar.watchdog.pendingInteraction(requestID)
	if pending == nil {
		return
	}
	if ar.interactions == nil {
		ar.interactions = make(map[string]bool)
	}
	ar.interactions[requestID] = true
	ar.interactionSlots.Add(1)
	k.wg.Go(func() {
		defer ar.interactionSlots.Add(-1)
		for _, h := range hooks {
			req := &pb.EvaluateInteractionRequest{Context: proto.CloneOf(ar.hookContext), Request: proto.CloneOf(rec.GetInteraction())}
			scrubHookMessage(ar.redactor, req.ProtoReflect())
			res, err := callHook(k, ctx, h, func(ctx context.Context, req *pb.EvaluateInteractionRequest) (*pb.EvaluateInteractionResponse, error) {
				if ar.interactionCalls.Add(1) > 4 {
					ar.interactionCalls.Add(-1)
					return nil, errors.New("interaction hook capacity reached")
				}
				defer ar.interactionCalls.Add(-1)
				return h.EvaluateInteraction(ctx, req)
			}, req)
			if ctx.Err() != nil {
				return
			}
			var answer *pb.AnswerInteractionCommand
			switch {
			case err != nil && h.FailurePolicy() == pb.HookFailurePolicy_HOOK_FAILURE_POLICY_FAIL_CLOSED:
				answer = &pb.AnswerInteractionCommand{AnswerText: hookFailure(ar.redactor, h, "interaction evaluation failed").Message}
			case err == nil && res.GetAction() == pb.InteractionHookAction_INTERACTION_HOOK_ACTION_AUTO_ANSWER && res.GetAnswer() != nil:
				answer = proto.CloneOf(res.GetAnswer())
			default:
				continue
			}
			answer.RequestId = requestID
			responder := &pb.ActorRef{ActorId: "hook:" + h.Name(), Kind: "hook"}
			if _, err := k.answerInteraction(ctx, ar.runID, mustUUIDv7(), responder, answer, interactionGuard{request: pending}); err != nil && ctx.Err() == nil {
				slog.Warn("deliver hook interaction answer", "run_id", ar.runID)
			}
			return
		}
	})
}

func (k *Kernel) afterRunCompleted(ctx context.Context, ar *activeRun) {
	hooks := k.hooksAt(pb.HookPoint_HOOK_POINT_AFTER_RUN_COMPLETED)
	if len(hooks) == 0 {
		return
	}
	summary, err := k.GetRunSummary(ctx, ar.runID)
	if err != nil {
		slog.Warn("read summary for completion hooks", "run_id", ar.runID)
		return
	}
	var extra map[string]string
	for _, h := range hooks {
		req := &pb.AfterRunCompletedRequest{Context: proto.CloneOf(ar.hookContext), Summary: proto.CloneOf(summary), PreparedWorkspace: preparedInfo(ar.prepared)}
		scrubHookMessage(ar.redactor, req.ProtoReflect())
		res, err := callHook(k, ctx, h, h.AfterRunCompleted, req)
		if err != nil {
			continue
		}
		extra = mergeHookLabels(extra, scrubLabels(ar.redactor, res.GetExtraMetadata(), true))
	}
	if len(extra) == 0 {
		return
	}
	meta, found, err := k.store.GetRunHybridMeta(ctx, ar.runID)
	if err == nil && found {
		meta.Metadata = mergeHookLabels(meta.Metadata, extra)
		err = k.store.UpsertRunHybridMeta(ctx, meta)
	}
	if err != nil {
		slog.Warn("persist completion hook metadata", "run_id", ar.runID)
	}
}
