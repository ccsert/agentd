package core_test

import (
	"context"
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

type operatorQueueSession struct {
	*fakeSession
	mu      sync.Mutex
	queue   []spi.QueuedInput
	changes int
}

func (s *operatorQueueSession) Deliver(_ context.Context, _ string, actor *pb.ActorRef, in *pb.DeliverInputCommand) (*pb.CommandResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.queue = append(s.queue, spi.QueuedInput{InputID: in.InputId, Text: in.Content, Editable: len(in.Parts) == 0, Sender: actor})
	return &pb.CommandResult{Accepted: true, DeliveryStatus: pb.DeliveryStatus_DELIVERY_STATUS_QUEUED_LOCAL_WAL}, nil
}
func (s *operatorQueueSession) WithInputQueue(ctx context.Context, fn func([]spi.QueuedInput) (spi.QueueChange, error)) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	ch, err := fn(s.queue)
	if err != nil {
		return err
	}
	i := ch.Index
	switch ch.Kind {
	case "":
		return nil
	case "edit":
		s.queue[i].Text = ch.Text
	case "withdraw":
		s.queue = slices.Delete(s.queue, i, i+1)
	case "up":
		s.queue[i], s.queue[i-1] = s.queue[i-1], s.queue[i]
	case "down":
		s.queue[i], s.queue[i+1] = s.queue[i+1], s.queue[i]
	default:
		return errors.New("unexpected change")
	}
	s.changes++
	return nil
}

func TestOperatorQueue(t *testing.T) {
	st := openRecoveryStore(t, filepath.Join(t.TempDir(), "queue.db"))
	sess := &operatorQueueSession{fakeSession: &fakeSession{events: make(chan *pb.RecordEnvelope, 32), deliverCalls: &atomic.Int32{}}}
	k := newHybridKernel(t, st, nil, &sessionDriver{session: sess})
	ctx := t.Context()
	run, err := k.StartRun(ctx, &pb.RunSpec{RunId: "queue-run", RuntimeId: "fake", Prompt: "initial"}, 0)
	if err != nil {
		t.Fatal(err)
	}
	snapshot := func() *pb.InputQueueSnapshot {
		resp, err := k.GetRun(ctx, run.RunId)
		if err != nil {
			t.Fatal(err)
		}
		if resp.InputQueue != nil {
			t.Fatal("leaked without opt-in")
		}
		shared := proto.CloneOf(resp)
		shared.CollaborationMode = pb.CollaborationMode_COLLABORATION_MODE_SHARED
		k.AttachInputQueue(ctx, shared)
		if shared.InputQueue != nil {
			t.Fatal("leaked to shared run")
		}
		k.AttachInputQueue(ctx, resp)
		if resp.InputQueue == nil {
			t.Fatalf("missing queue state=%v origin=%v mode=%v", resp.State, resp.Origin, resp.CollaborationMode)
		}
		return resp.InputQueue
	}
	for _, id := range []string{"alpha", "beta"} {
		_, err := k.DeliverInput(ctx, run.RunId, "send-"+id, nil, &pb.DeliverInputCommand{InputId: id, Content: "before " + id, Mode: pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN})
		if err != nil {
			t.Fatal(err)
		}
	}
	first := snapshot()
	if len(first.Items) != 2 {
		t.Fatalf("queue %v", first)
	}
	request := &pb.UpdateQueuedInputRequest{RunId: run.RunId, CommandId: "move", Revision: first.Revision, InputId: "beta", Action: pb.InputQueueAction_INPUT_QUEUE_ACTION_UP}
	update := func(req *pb.UpdateQueuedInputRequest, want bool) {
		t.Helper()
		res, err := k.UpdateQueuedInput(ctx, req)
		if err != nil || res.Accepted != want {
			t.Fatalf("want=%t result=%v err=%v", want, res, err)
		}
	}
	update(request, true)
	update(request, true)
	second := snapshot()
	if second.Items[0].InputId != "beta" || second.Revision == first.Revision {
		t.Fatal(second)
	}
	request.InputId = "alpha"
	if _, err = k.UpdateQueuedInput(ctx, request); !errors.Is(err, core.ErrInvalidSessionRequest) {
		t.Fatalf("reused id: %v", err)
	}
	request.CommandId = "stale"
	update(request, false)
	request.CommandId = "update"
	request.Revision = second.Revision
	request.Text = strings.Repeat("x", 1024*1024)
	request.Action = pb.InputQueueAction_INPUT_QUEUE_ACTION_EDIT
	update(request, false)
	if snapshot().Revision != second.Revision {
		t.Fatal("oversized edit changed the queue")
	}
	request.CommandId = "update-short"
	request.Text = "edited alpha"
	update(request, true)
	update(request, true)
	if snapshot().Items[1].Text != "edited alpha" {
		t.Fatal("wrong text")
	}
	request.CommandId = "remove"
	request.Action = pb.InputQueueAction_INPUT_QUEUE_ACTION_WITHDRAW
	request.Text = ""
	request.InputId = "beta"
	request.Revision = snapshot().Revision
	update(request, true)
	update(request, true)
	last := snapshot()
	if len(last.Items) != 1 || last.Items[0].InputId != "alpha" || sess.changes != 3 {
		t.Fatalf("queue %v changes=%d", last, sess.changes)
	}
	edit := waitWaveRecord(t, k, run, func(rec *pb.RecordEnvelope) bool {
		return rec.GetSemanticEvent().GetKind() == pb.SemanticEventKind_SEMANTIC_EVENT_KIND_QUEUED_INPUT_EDITED
	})
	removed := waitWaveRecord(t, k, run, func(rec *pb.RecordEnvelope) bool {
		return rec.GetSemanticEvent().GetKind() == pb.SemanticEventKind_SEMANTIC_EVENT_KIND_QUEUED_INPUT_WITHDRAWN
	})
	if edit.Seq >= removed.Seq || edit.GetSemanticEvent().Text != "edited alpha" || removed.GetSemanticEvent().Attributes["input_id"] != "beta" {
		t.Fatal("missing or misordered corrections")
	}
	sess.mu.Lock()
	sess.queue[0].Text = "Bearer " + strings.Repeat("abcdef", 8)
	sess.mu.Unlock()
	masked := snapshot().Items[0]
	if masked.Editable || strings.Contains(masked.Text, "abcdef") {
		t.Fatal("redacted input editable or exposed")
	}
}
