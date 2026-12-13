package core

import (
	"context"
	"log/slog"
	"slices"
	"sync"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

const (
	evaluationWorkers = 4
	evaluationBacklog = 64
)

type interactionEvaluation struct {
	id      string
	request *pb.InteractionRequest
	pending *interactionDeadline
}

// The event pump must never wait for a hook. Slots are per run and only
// workers with outstanding work stay alive. Slow calls that ignore their
// context keep their call slot until they actually exit.
type interactionEvaluations struct {
	mu      sync.Mutex
	active  int
	waiting []interactionEvaluation
	calls   chan struct{}
}

func (k *Kernel) queueInteraction(ctx context.Context, ar *activeRun, request *pb.InteractionRequest, id string, pending *interactionDeadline) {
	if request == nil || pending.secret || request.GetKind() == spi.InteractionKindSecret || ctx.Err() != nil ||
		len(k.hooksAt(pb.HookPoint_HOOK_POINT_EVALUATE_INTERACTION)) == 0 {
		return
	}
	q := &ar.evaluations
	job := interactionEvaluation{id: id, request: proto.CloneOf(request), pending: pending}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.active == evaluationWorkers {
		if len(q.waiting) == evaluationBacklog {
			q.waiting = slices.DeleteFunc(q.waiting, func(j interactionEvaluation) bool {
				return ar.watchdog.pendingInteraction(j.id) != j.pending || j.pending.expired()
			})
		}
		if len(q.waiting) == evaluationBacklog {
			slog.Warn("interaction evaluation queue full; leaving request with host", "run_id", ar.runID)
			return
		}
		q.waiting = append(q.waiting, job)
		return
	}
	if q.calls == nil {
		q.calls = make(chan struct{}, evaluationWorkers)
	}
	q.active++
	k.wg.Go(func() {
		for {
			k.evaluateInteraction(ctx, ar, job)
			q.mu.Lock()
			if ctx.Err() != nil {
				q.waiting = nil
			}
			if len(q.waiting) == 0 {
				q.active--
				q.mu.Unlock()
				return
			}
			job = q.waiting[0]
			q.waiting[0] = interactionEvaluation{}
			q.waiting = q.waiting[1:]
			q.mu.Unlock()
		}
	})
}

func (p *interactionDeadline) expired() bool {
	return !p.at.IsZero() && !time.Now().Before(p.at)
}

func (w *runWatchdog) beginEvaluation(parent context.Context, job interactionEvaluation) (context.Context, context.CancelFunc) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.pending[job.id] != job.pending || job.pending.expired() || parent.Err() != nil {
		return nil, nil
	}
	var ctx context.Context
	if job.pending.at.IsZero() {
		ctx, job.pending.stopEvaluation = context.WithCancel(parent)
	} else {
		ctx, job.pending.stopEvaluation = context.WithDeadline(parent, job.pending.at)
	}
	return ctx, job.pending.stopEvaluation
}

func (k *Kernel) evaluateInteraction(ctx context.Context, ar *activeRun, job interactionEvaluation) {
	evaluation, stop := ar.watchdog.beginEvaluation(ctx, job)
	if stop == nil {
		return
	}
	defer stop()
	for _, h := range k.hooksAt(pb.HookPoint_HOOK_POINT_EVALUATE_INTERACTION) {
		if evaluation.Err() != nil {
			return
		}
		req := &pb.EvaluateInteractionRequest{Context: proto.CloneOf(ar.hookContext), Request: proto.CloneOf(job.request)}
		scrubHookMessage(ar.redactor, req.ProtoReflect())
		res, err := callHook(k, evaluation, h, func(call context.Context, r *pb.EvaluateInteractionRequest) (*pb.EvaluateInteractionResponse, error) {
			select {
			case ar.evaluations.calls <- struct{}{}:
				defer func() { <-ar.evaluations.calls }()
			case <-call.Done():
				return nil, call.Err()
			}
			if err := call.Err(); err != nil {
				return nil, err
			}
			return h.EvaluateInteraction(call, r)
		}, req)
		if evaluation.Err() != nil {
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
		answer.RequestId = job.id
		actor := &pb.ActorRef{ActorId: "hook:" + h.Name(), Kind: "hook"}
		// Settling the request cancels evaluation. Persist its command receipt
		// under the parent context, guarded by the original pending instance.
		result, err := k.answerInteraction(ctx, ar.runID, mustUUIDv7(), actor, answer, interactionGuard{request: job.pending})
		if (err != nil || !result.GetAccepted()) && evaluation.Err() == nil {
			slog.Warn("interaction decision was not delivered", "run_id", ar.runID, "code", result.GetFailure().GetCode())
		}
		return
	}
}
