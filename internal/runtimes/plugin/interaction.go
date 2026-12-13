package plugin

import (
	"context"
	"crypto/sha256"
	"slices"
	"sort"
	"sync"

	"agentd.dev/agentd/internal/runtimes"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

// The plugin RPC identifies a question only by session and native ID.
// Host IDs must never be recycled, even after an accepted RPC with no echo.
type pluginInteractions struct {
	mu      sync.Mutex
	ids     runtimes.InteractionIDs
	native  map[string]*pluginRequest
	pending map[string]*pluginRequest
	seen    map[requestTurn]struct{}
	used    map[[sha256.Size]byte]bool
}

type requestTurn struct{ native, turn [sha256.Size]byte }

type pluginRequest struct {
	native, host, turn string
	path               []string
	request            *pb.InteractionRequest
	sending            bool
	reused             bool
}

func (p *pluginInteractions) close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.native, p.pending, p.seen, p.used = nil, nil, nil, nil
}

func (p *pluginInteractions) project(rec *pb.RecordEnvelope) ([]*pb.RecordEnvelope, bool) {
	switch rec.GetControlEvent().GetKind() {
	case pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED:
		p.mu.Lock()
		defer p.mu.Unlock()
		req := rec.GetControlEvent().GetInteraction()
		id, turn := req.GetRequestId(), rec.GetTurnId()
		if id == "" {
			p.pending = nil
			return nil, false
		}
		// A retransmission may carry a shorter remaining timeout. The kernel
		// retains the first deadline; all other question fields must agree.
		question := proto.CloneOf(req)
		question.ExpiresAt, question.TimeoutSeconds = nil, 0
		if prev := p.native[id]; prev != nil && prev.request != nil {
			if prev.turn == turn && slices.Equal(prev.path, rec.GetAgentPath()) && proto.Equal(prev.request, question) {
				return []*pb.RecordEnvelope{hostRecord(rec, prev.host)}, true
			}
			p.pending = nil
			return nil, false
		}
		key := requestTurn{sha256.Sum256([]byte(id)), sha256.Sum256([]byte(turn))}
		// The allocator also uses opaque host IDs for new native IDs after
		// its first-use cache fills. A translation alone does not imply reuse.
		reused := p.used[key.native]
		_, repeated := p.seen[key]
		_, unscoped := p.seen[requestTurn{key.native, sha256.Sum256(nil)}]
		if repeated || unscoped || (reused && turn == "") {
			p.pending = nil
			return nil, false
		}
		if p.native == nil {
			p.native = make(map[string]*pluginRequest)
			p.pending = make(map[string]*pluginRequest)
			p.seen = make(map[requestTurn]struct{})
			p.used = make(map[[sha256.Size]byte]bool)
		}
		host := p.ids.Allocate(id)
		p.used[key.native] = true
		entry := &pluginRequest{native: id, host: host, turn: turn, path: slices.Clone(rec.GetAgentPath()), request: question, reused: reused}
		p.native[id], p.pending[host], p.seen[key] = entry, entry, struct{}{}
		return []*pb.RecordEnvelope{hostRecord(rec, host)}, true
	case pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED:
		p.mu.Lock()
		defer p.mu.Unlock()
		id, turn := rec.GetControlEvent().GetInteraction().GetRequestId(), rec.GetTurnId()
		entry := p.native[id]
		// An unscoped echo is safe only for a first-use native ID. A late
		// resolution must not close a newer question with the same wire ID.
		if entry == nil || (turn == "" && entry.reused) || (turn != "" && entry.turn != "" && entry.turn != turn) ||
			!slices.Equal(entry.path, rec.GetAgentPath()) {
			return nil, true
		}
		delete(p.pending, entry.host)
		delete(p.native, id)
		return []*pb.RecordEnvelope{hostRecord(rec, entry.host)}, true
	case pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED:
		return p.endTurn(rec), true
	}
	return []*pb.RecordEnvelope{rec}, true
}

// An aborted plugin turn may end without sending an interaction resolution.
// Retire only that turn's outstanding requests, in deterministic order.
func (p *pluginInteractions) endTurn(rec *pb.RecordEnvelope) []*pb.RecordEnvelope {
	p.mu.Lock()
	defer p.mu.Unlock()
	var ids []string
	if rec.GetTurnId() != "" {
		for id, entry := range p.native {
			if entry.turn != rec.GetTurnId() || !slices.Equal(entry.path, rec.GetAgentPath()) {
				continue
			}
			delete(p.native, id)
			if entry.request != nil {
				ids = append(ids, entry.host)
			}
		}
	}
	sort.Strings(ids)
	var records []*pb.RecordEnvelope
	for _, host := range ids {
		entry := p.pending[host]
		delete(p.pending, host)
		resolution := proto.CloneOf(rec)
		resolution.Payload = &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
			Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED, Message: "plugin turn ended",
			Interaction: &pb.InteractionRequest{RequestId: host, Kind: entry.request.GetKind()},
		}}
		records = append(records, resolution)
	}
	return append(records, rec)
}

func hostRecord(rec *pb.RecordEnvelope, host string) *pb.RecordEnvelope {
	if rec.GetControlEvent().GetInteraction().GetRequestId() == host {
		return rec
	}
	out := proto.CloneOf(rec)
	out.GetControlEvent().GetInteraction().RequestId = host
	return out
}

// Ignoring stale echoes and closing unanswered questions can change the
// number of records. Keep the host stream contiguous without editing RPC data.
func sequenceRecord(rec *pb.RecordEnvelope, seq uint64) *pb.RecordEnvelope {
	if rec.GetSeq() != seq {
		rec = proto.CloneOf(rec)
		rec.Seq = seq
	}
	return rec
}

func (s *remoteSession) emit(ctx context.Context, rec *pb.RecordEnvelope) bool {
	select {
	case s.events <- rec:
		return true
	case <-ctx.Done():
		return false
	}
}

func (s *remoteSession) AnswerInteraction(ctx context.Context, cmd *pb.AnswerInteractionCommand) error {
	p := &s.interactions
	p.mu.Lock()
	entry := p.pending[cmd.GetRequestId()]
	if entry == nil || entry.sending || s.closing.Load() {
		p.mu.Unlock()
		return controlResult(nil, false, &pb.FailureDetail{
			Code: pb.FailureCode_FAILURE_CODE_POLICY_REJECTED, Message: "plugin interaction is not pending",
		})
	}
	entry.sending = true
	p.mu.Unlock()

	// An echo or a new turn can arrive before this RPC returns. Never
	// hold the pump lock over the call or retire a replacement request.
	answer := proto.CloneOf(cmd)
	answer.RequestId = entry.native
	resp, err := s.rpc.AnswerPluginInteraction(ctx, &pb.AnswerPluginInteractionRequest{PluginSessionId: s.id, Answer: answer})
	err = controlResult(err, resp.GetAccepted(), resp.GetFailure())
	p.mu.Lock()
	defer p.mu.Unlock()
	entry.sending = false
	if err == nil && p.pending[entry.host] == entry {
		// The kernel owns the fallback WAL receipt when the echo is absent.
		delete(p.pending, entry.host)
		entry.request = nil
	}
	return err
}
