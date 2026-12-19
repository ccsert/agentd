package core

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type openToolCalls struct {
	ids       map[string]struct{}
	anonymous int
}

func (t *openToolCalls) observe(kind pb.SemanticEventKind, id string) {
	switch kind {
	case pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_STARTED:
		if id == "" {
			t.anonymous++
		} else {
			if t.ids == nil {
				t.ids = make(map[string]struct{})
			}
			t.ids[id] = struct{}{}
		}
	case pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_COMPLETED:
		if id == "" {
			t.anonymous = max(0, t.anonymous-1)
		} else {
			delete(t.ids, id)
		}
	}
}

func (t *openToolCalls) count() int { return len(t.ids) + t.anonymous }

type runWatchdog struct {
	idle, toolIdle, interactionTTL time.Duration
	changed, resolved              chan struct{}
	workers                        sync.WaitGroup

	mu         sync.Mutex
	lastRecord time.Time
	tools      openToolCalls
	pending    map[string]*interactionDeadline
}

type interactionDeadline struct {
	kind           string
	at             time.Time
	abortRun       bool
	secret         bool
	cancel         context.CancelFunc
	stopEvaluation context.CancelFunc
}

func notifyWatchdog(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func (w *runWatchdog) recordPersisted(kind pb.SemanticEventKind, toolCallID string) {
	w.mu.Lock()
	w.lastRecord = time.Now()
	w.tools.observe(kind, toolCallID)
	w.mu.Unlock()
	notifyWatchdog(w.changed)
}

func (w *runWatchdog) idleWindow() (string, time.Duration) {
	if len(w.pending) > 0 {
		return "", 0
	}
	if w.tools.count() > 0 {
		return "tool", w.toolIdle
	}
	return "active", w.idle
}

func (w *runWatchdog) nextIdleDeadline() time.Time {
	w.mu.Lock()
	defer w.mu.Unlock()
	_, duration := w.idleWindow()
	if duration <= 0 {
		return time.Time{}
	}
	return w.lastRecord.Add(duration)
}

func (ar *activeRun) expireIdle() {
	w := &ar.watchdog
	w.mu.Lock()
	defer w.mu.Unlock()
	phase, duration := w.idleWindow()
	if duration == 0 || time.Since(w.lastRecord) < duration {
		return
	}
	message := "active stream produced no records before the idle timeout"
	if phase == "tool" {
		message = "tool execution produced no records before the tool idle timeout"
	}
	ar.requestStop(runStop{abort: true, reason: message, failure: &pb.FailureDetail{
		Code: pb.FailureCode_FAILURE_CODE_IDLE_TIMEOUT, Message: message, Retryable: true,
		Details: map[string]string{
			"watchdog_phase": phase, "timeout_seconds": strconv.FormatInt(int64(duration/time.Second), 10),
			"open_tool_calls": strconv.Itoa(w.tools.count()),
		},
	}})
}

func timerUntil(deadline time.Time) (*time.Timer, <-chan time.Time) {
	if deadline.IsZero() {
		return nil, nil
	}
	timer := time.NewTimer(time.Until(deadline))
	return timer, timer.C
}

func (ar *activeRun) waitForStop() {
	maxTimer, maxDeadline := timerUntil(ar.deadline)
	if maxTimer != nil {
		defer maxTimer.Stop()
	}
	for {
		idleTimer, idleDeadline := timerUntil(ar.watchdog.nextIdleDeadline())
		select {
		case <-ar.stop:
		case <-maxDeadline:
			ar.requestStop(runStop{timedOut: true, abort: true, reason: "maximum run duration exceeded"})
		case <-idleDeadline:
			select {
			case <-ar.stop:
			default:
				ar.expireIdle()
			}
		case <-ar.watchdog.changed:
		}
		if idleTimer != nil {
			idleTimer.Stop()
		}
		select {
		case <-ar.stop:
			return
		default:
		}
	}
}

// prepareInteraction sets the deadline before WAL append. Duplicate requests
// keep their original deadline and only start a single expiry worker.
func (w *runWatchdog) prepareInteraction(req *pb.InteractionRequest, now time.Time) (*interactionDeadline, bool) {
	id := req.GetRequestId()
	if id == "" {
		return nil, false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	pending := w.pending[id]
	fresh := pending == nil
	if fresh {
		pending = &interactionDeadline{
			kind:     req.GetKind(),
			abortRun: strings.EqualFold(req.GetTimeoutAction(), "abort_run"),
			secret:   req.GetKind() == spi.InteractionKindSecret,
		}
		switch {
		case req.GetTimeoutSeconds() > 0:
			pending.at = now.Add(time.Duration(req.GetTimeoutSeconds()) * time.Second)
		case req.GetExpiresAt().IsValid():
			pending.at = req.GetExpiresAt().AsTime()
		case w.interactionTTL > 0:
			pending.at = now.Add(w.interactionTTL)
		}
		if w.pending == nil {
			w.pending = make(map[string]*interactionDeadline)
		}
		w.pending[id] = pending
	}
	req.ExpiresAt, req.TimeoutSeconds = nil, 0
	if !pending.at.IsZero() {
		req.ExpiresAt = timestamppb.New(pending.at)
		remaining := max(0, pending.at.Sub(now))
		seconds := remaining / time.Second
		if remaining%time.Second != 0 {
			seconds++
		}
		req.TimeoutSeconds = int32(min(seconds, 1<<31-1))
	}
	return pending, fresh
}

func (w *runWatchdog) resolveInteraction(id string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if pending := w.pending[id]; pending != nil {
		delete(w.pending, id)
		w.lastRecord = time.Now()
		if pending.stopEvaluation != nil {
			pending.stopEvaluation()
		}
		if pending.cancel != nil {
			pending.cancel()
		}
	}
}

func (w *runWatchdog) pendingInteraction(id string) *interactionDeadline {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.pending[id]
}

func (w *runWatchdog) hasActiveWork() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.pending) > 0 || w.tools.count() > 0
}

func (k *Kernel) watchInteraction(ctx context.Context, ar *activeRun, id string, pending *interactionDeadline) {
	if pending.at.IsZero() || ctx.Err() != nil {
		return
	}
	w := &ar.watchdog
	w.mu.Lock()
	if w.pending[id] != pending {
		w.mu.Unlock()
		return
	}
	lifetime, cancel := context.WithCancel(ctx)
	pending.cancel = cancel
	w.mu.Unlock()
	w.workers.Go(func() {
		defer cancel()
		timer := time.NewTimer(time.Until(pending.at))
		defer timer.Stop()
		select {
		case <-lifetime.Done():
			return
		case <-timer.C:
		}
		if pending.abortRun {
			ar.expireInteraction(lifetime, id, pending)
			return
		}
		// Successful delivery cancels lifetime. Keep the command receipt
		// independent from that cancellation, while still honoring run close.
		answerCtx, stopAnswer := context.WithTimeout(ctx, 5*time.Second)
		defer stopAnswer()
		fallbackDone := make(chan struct{})
		stopFallback := context.AfterFunc(answerCtx, func() {
			defer close(fallbackDone)
			ar.expireInteraction(lifetime, id, pending)
		})
		defer func() {
			if !stopFallback() {
				<-fallbackDone
			}
		}()
		res, err := k.answerInteraction(answerCtx, ar.runID, mustUUIDv7(),
			&pb.ActorRef{ActorId: "system:interaction-timeout", Kind: "system"},
			&pb.AnswerInteractionCommand{RequestId: id}, interactionGuard{request: pending, timeout: true})
		if err != nil || !res.GetAccepted() {
			ar.expireInteraction(lifetime, id, pending)
		}
	})
}

func (ar *activeRun) expireInteraction(ctx context.Context, id string, pending *interactionDeadline) {
	w := &ar.watchdog
	w.mu.Lock()
	defer w.mu.Unlock()
	select {
	case <-ar.stop:
		return
	default:
	}
	if ctx.Err() != nil || w.pending[id] != pending {
		return
	}
	message := fmt.Sprintf("interaction request %q timed out without a response", id)
	ar.requestStop(runStop{abort: true, reason: message, failure: &pb.FailureDetail{
		Code: pb.FailureCode_FAILURE_CODE_INTERACTION_TIMEOUT, Message: message,
		Details: map[string]string{"request_id": id},
	}})
}
