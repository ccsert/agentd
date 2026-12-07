package core

import (
	"crypto/sha256"
	"slices"
	"sync"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

type inputQueue struct {
	mu      sync.Mutex
	pending []*pendingInput
	flushed []inputIdentity
}

type pendingInput struct {
	key      inputIdentity
	record   *agentdv1.RecordEnvelope
	accepted bool
}

type inputIdentity struct {
	interaction bool
	id          string
	actor       string
	text        [sha256.Size]byte
}

func userInputRecord(inputID string, sender *agentdv1.ActorRef, content string) *agentdv1.RecordEnvelope {
	event := &agentdv1.SemanticEvent{
		Kind: agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_USER_INPUT, Text: content, Sender: proto.CloneOf(sender),
	}
	if inputID != "" {
		event.Attributes = map[string]string{"input_id": inputID}
	}
	return &agentdv1.RecordEnvelope{Payload: &agentdv1.RecordEnvelope_SemanticEvent{SemanticEvent: event}}
}

func interactionResolutionRecord(commandID string, sender *agentdv1.ActorRef, answer *agentdv1.AnswerInteractionCommand) *agentdv1.RecordEnvelope {
	message := answer.GetAnswerText()
	if message == "" && answer.GetApproved() {
		message = "approved"
	}
	event := &agentdv1.ControlEvent{
		Kind:      agentdv1.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED,
		CommandId: commandID, Sender: proto.CloneOf(sender), Message: message,
		Interaction: &agentdv1.InteractionRequest{
			RequestId: answer.GetRequestId(), Options: slices.Clone(answer.GetSelectedOptions()),
		},
	}
	return &agentdv1.RecordEnvelope{Payload: &agentdv1.RecordEnvelope_ControlEvent{ControlEvent: event}}
}

func inputKey(record *agentdv1.RecordEnvelope) inputIdentity {
	if event := record.GetSemanticEvent(); event != nil {
		return inputIdentity{
			id: event.GetAttributes()["input_id"], actor: event.GetSender().GetActorId(),
			text: sha256.Sum256([]byte(event.GetText())),
		}
	}
	event := record.GetControlEvent()
	return inputIdentity{interaction: true, id: event.GetInteraction().GetRequestId()}
}

func (key inputIdentity) matches(other inputIdentity) bool {
	if key.interaction || other.interaction {
		return key.interaction == other.interaction && key.id == other.id
	}
	if key.id != "" && other.id != "" {
		return key.id == other.id
	}
	return key.text == other.text && (key.actor == other.actor || key.actor == "" || other.actor == "")
}

// Register before calling the driver: it can echo synchronously, before returning
// the receipt. Only an accepted receipt makes an omitted echo eligible to flush.
func (q *inputQueue) expect(record *agentdv1.RecordEnvelope) *pendingInput {
	pending := &pendingInput{key: inputKey(record), record: record}
	q.mu.Lock()
	q.pending = append(q.pending, pending)
	q.mu.Unlock()
	return pending
}

func (q *inputQueue) resolve(pending *pendingInput, accepted bool) {
	if pending == nil {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	pending.accepted = accepted
	if !accepted {
		q.pending = slices.DeleteFunc(q.pending, func(p *pendingInput) bool { return p == pending })
	}
}

// consumeEcho reports whether the corresponding input already exists in WAL.
// Legacy driver events may carry only text and actor. Match such echoes in FIFO
// order, with earlier synthesized inputs preceding newer pending ones.
func (q *inputQueue) consumeEcho(record *agentdv1.RecordEnvelope) bool {
	key := inputKey(record)
	q.mu.Lock()
	defer q.mu.Unlock()
	for i, previous := range q.flushed {
		if previous.matches(key) {
			q.flushed = slices.Delete(q.flushed, i, i+1)
			return true
		}
	}
	for i, pending := range q.pending {
		if pending.key.matches(key) {
			q.pending = slices.Delete(q.pending, i, i+1)
			break
		}
	}
	return false
}

func (q *inputQueue) takeAccepted() []*agentdv1.RecordEnvelope {
	q.mu.Lock()
	defer q.mu.Unlock()
	var records []*agentdv1.RecordEnvelope
	q.pending = slices.DeleteFunc(q.pending, func(p *pendingInput) bool {
		if !p.accepted {
			return false
		}
		records = append(records, p.record)
		q.flushed = append(q.flushed, p.key)
		return true
	})
	return records
}
