package core

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

var errQueueChanged = errors.New("input queue changed")

// A read is optional: an absent snapshot must never authorize a mutation.
func (k *Kernel) AttachInputQueue(ctx context.Context, run *pb.GetRunResponse) {
	if run.GetOrigin() != originLocal || run.GetCollaborationMode() != localOnly || run.GetState() != pb.RunState_RUN_STATE_RUNNING {
		return
	}
	ar := k.activeRun(run.RunId)
	if ar == nil || ar.streamID != run.StreamId || ar.redactor == nil || ar.origin != originLocal {
		return
	}
	session, ok := ar.session.(spi.InputQueueSession)
	if !ok {
		return
	}
	var queue *pb.InputQueueSnapshot
	err := session.WithInputQueue(ctx, func(items []spi.QueuedInput) (spi.QueueChange, error) {
		queue = snapshotQueue(ar, items)
		return spi.QueueChange{}, nil
	})
	if err == nil {
		run.InputQueue = queue
	}
}

func snapshotQueue(ar *activeRun, items []spi.QueuedInput) *pb.InputQueueSnapshot {
	if len(items) > 256 {
		return nil
	}
	out := &pb.InputQueueSnapshot{}
	seen := make(map[string]bool, len(items))
	total := 0
	for _, item := range items {
		id := item.InputID
		total += len(item.Text) + len(id)
		if total > 1024*1024 || id == "" || strings.TrimSpace(id) != id || seen[id] {
			return nil
		}
		if _, masked := ar.redactor.Scrub(id); masked {
			return nil
		}
		seen[id] = true
		text, masked := ar.redactor.Scrub(item.Text)
		out.Items = append(out.Items, &pb.QueuedInput{InputId: id, Text: text, Editable: item.Editable && !masked})
	}
	// Bind the operator's view to this exact ordered set, including editability.
	out.Revision = ar.streamID
	out.Revision = queueDigest(out)
	return out
}

func queueDigest(m proto.Message) string {
	b, err := (proto.MarshalOptions{Deterministic: true}).Marshal(m)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// UpdateQueuedInput shares the command gate and durable receipt table with DeliverInput.
func (k *Kernel) UpdateQueuedInput(ctx context.Context, r *pb.UpdateQueuedInputRequest) (*pb.CommandResult, error) {
	kind := map[pb.InputQueueAction]string{
		pb.InputQueueAction_INPUT_QUEUE_ACTION_EDIT:     "edit",
		pb.InputQueueAction_INPUT_QUEUE_ACTION_WITHDRAW: "withdraw",
		pb.InputQueueAction_INPUT_QUEUE_ACTION_UP:       "up",
		pb.InputQueueAction_INPUT_QUEUE_ACTION_DOWN:     "down",
	}[r.GetAction()]
	if kind == "" || len(r.GetRevision()) != 64 || len(r.GetText()) > 1024*1024 ||
		(kind == "edit" && strings.TrimSpace(r.Text) == "") || (kind != "edit" && r.Text != "") {
		return nil, ErrInvalidSessionRequest
	}
	for _, id := range []string{r.RunId, r.CommandId, r.InputId} {
		if strings.TrimSpace(id) != id || id == "" || len(id) > 512 {
			return nil, ErrInvalidSessionRequest
		}
	}
	digest := queueDigest(r)
	if digest == "" {
		return nil, ErrInvalidSessionRequest
	}
	action := &commandAction{queueDigest: digest}
	action.invoke = func(ctx context.Context, ar *activeRun) (*pb.CommandResult, error) {
		session, ok := ar.session.(spi.InputQueueSession)
		if !ok || ar.origin != originLocal || ar.redactor == nil {
			return queueFailure(pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, "input queue management unavailable"), nil
		}
		meta, _, err := k.runHybridMeta(ctx, ar.record)
		if err != nil {
			return nil, err
		}
		if meta.CollaborationMode != localOnly {
			return queueFailure(pb.FailureCode_FAILURE_CODE_POLICY_REJECTED, "private local session required"), nil
		}

		text := r.Text
		if kind == "edit" {
			// Fetch the sender under the dequeue lock, then run hooks outside it.
			var sender *pb.ActorRef
			err := session.WithInputQueue(ctx, func(items []spi.QueuedInput) (spi.QueueChange, error) {
				idx, e := queueTarget(ar, items, r, kind)
				if e == nil {
					sender = proto.CloneOf(items[idx].Sender)
				}
				return spi.QueueChange{}, e
			})
			if err != nil {
				return queueStale(), nil
			}
			cmd, fail := k.beforeDeliverInput(ctx, ar, r.CommandId, sender, &pb.DeliverInputCommand{
				InputId: r.InputId, Content: text, Mode: pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN,
			})
			if fail != nil {
				return &pb.CommandResult{Failure: fail, DeliveryStatus: pb.DeliveryStatus_DELIVERY_STATUS_FAILED}, nil
			}
			if cmd.GetInputId() != r.InputId || cmd.GetMode() != pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN ||
				len(cmd.GetParts()) != 0 || strings.TrimSpace(cmd.GetContent()) == "" || len(cmd.GetContent()) > 1024*1024 {
				return queueFailure(pb.FailureCode_FAILURE_CODE_POLICY_REJECTED, "incompatible queue edit"), nil
			}
			text = cmd.Content
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := ar.changeQueue(ctx, session, r, kind, text); err != nil {
			return queueStale(), nil
		}
		if kind == "withdraw" {
			ar.retireQueuedTurns(1)
		}
		return &pb.CommandResult{Accepted: true}, nil
	}
	return k.executeTracked(ctx, r.RunId, r.CommandId, false, nil, action)
}

func queueTarget(ar *activeRun, items []spi.QueuedInput, r *pb.UpdateQueuedInputRequest, kind string) (int, error) {
	queue := snapshotQueue(ar, items)
	if queue == nil || queue.Revision != r.Revision {
		return 0, errQueueChanged
	}
	for i, item := range queue.Items {
		if item.InputId != r.InputId {
			continue
		}
		if (kind == "up" && i == 0) || (kind == "down" && i == len(items)-1) || (kind == "edit" && !item.Editable) {
			break
		}
		return i, nil
	}
	return 0, errQueueChanged
}

func queueStale() *pb.CommandResult {
	return queueFailure(pb.FailureCode_FAILURE_CODE_POLICY_REJECTED, "queue changed or input is no longer editable")
}

func queueFailure(code pb.FailureCode, message string) *pb.CommandResult {
	return &pb.CommandResult{DeliveryStatus: pb.DeliveryStatus_DELIVERY_STATUS_FAILED,
		Failure: &pb.FailureDetail{Code: code, Message: message}}
}

// Serialize a correction against the pump before the driver releases its
// dequeue lock. The pump remains the only writer of ordered WAL records.
func (ar *activeRun) changeQueue(ctx context.Context, session spi.InputQueueSession, r *pb.UpdateQueuedInputRequest, kind, text string) error {
	locked := false
	defer func() {
		if locked {
			ar.inputs.mu.Unlock()
		}
	}()
	err := session.WithInputQueue(ctx, func(items []spi.QueuedInput) (spi.QueueChange, error) {
		idx, e := queueTarget(ar, items, r, kind)
		if e != nil {
			return spi.QueueChange{}, e
		}
		// An accepted edit must not make the queue too large to inspect.
		if kind == "edit" {
			total := len(text) - len(items[idx].Text)
			for _, item := range items {
				total += len(item.InputID) + len(item.Text)
			}
			if total > 1024*1024 {
				return spi.QueueChange{}, errQueueChanged
			}
		}
		if kind == "edit" || kind == "withdraw" {
			ar.inputs.mu.Lock()
			locked = true
		}
		return spi.QueueChange{Index: idx, Kind: kind, Text: text}, nil
	})
	if err == nil && locked {
		ar.inputs.appendQueueChangeLocked(r.InputId, kind, text)
		notifyWatchdog(ar.watchdog.resolved)
	}
	return err
}

func (q *inputQueue) recordQueueChange(id, kind, text string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.appendQueueChangeLocked(id, kind, text)
}

func (q *inputQueue) appendQueueChangeLocked(id, kind, text string) {
	rec := userInputRecord(id, nil, text)
	ev := rec.GetSemanticEvent()
	ev.Kind = pb.SemanticEventKind_SEMANTIC_EVENT_KIND_QUEUED_INPUT_EDITED
	if kind == "withdraw" {
		ev.Kind = pb.SemanticEventKind_SEMANTIC_EVENT_KIND_QUEUED_INPUT_WITHDRAWN
	}
	q.changes = append(q.changes, rec)
}
