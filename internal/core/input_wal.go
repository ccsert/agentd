package core

import (
	"crypto/sha256"
	"net/url"
	"slices"
	"strconv"
	"strings"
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
	key        inputIdentity
	record     *agentdv1.RecordEnvelope
	accepted   bool
	useSummary bool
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

func inputWALRecord(inputID string, sender *agentdv1.ActorRef, content string, parts []*agentdv1.InputPart) *agentdv1.RecordEnvelope {
	if content != "" {
		return userInputRecord(inputID, sender, content)
	}
	if len(parts) == 0 {
		return nil
	}
	texts := make([]string, 0, len(parts))
	redacted := false
	for _, part := range parts {
		switch part.GetKind() {
		case "text":
			texts = append(texts, part.GetText())
		case "image":
			uri, stripped := inputSummaryURI(part.GetUri())
			redacted = redacted || stripped
			texts = append(texts, strings.TrimSpace("Image: "+strings.Join([]string{part.GetLabel(), part.GetMimeType(), uri}, " ")))
		case "file_ref":
			path := part.GetPath()
			if part.GetStartLine() > 0 {
				path += ":" + strconv.Itoa(int(part.GetStartLine()))
				if part.GetEndLine() > part.GetStartLine() {
					path += "-" + strconv.Itoa(int(part.GetEndLine()))
				}
			}
			texts = append(texts, strings.TrimSpace("File: "+strings.TrimSpace(part.GetLabel()+" "+path)))
		default:
			texts = append(texts, "[attachment]")
		}
	}
	record := userInputRecord(inputID, sender, strings.Join(texts, "\n"))
	record.Redacted = redacted
	return record
}

// URI metadata can carry credentials, and opaque URIs can carry an entire
// attachment. Keep a readable location and let the WAL redactor scrub it.
func inputSummaryURI(raw string) (string, bool) {
	uri, err := url.Parse(raw)
	if err != nil || uri.Opaque != "" || strings.EqualFold(uri.Scheme, "data") {
		return "", raw != ""
	}
	stripped := uri.User != nil || uri.RawQuery != "" || uri.ForceQuery || uri.Fragment != ""
	uri.User, uri.RawQuery, uri.ForceQuery, uri.Fragment, uri.RawFragment = nil, "", false, "", ""
	display, _ := url.PathUnescape(uri.String())
	return display, stripped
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
func (q *inputQueue) expect(record *agentdv1.RecordEnvelope, useSummary bool) *pendingInput {
	pending := &pendingInput{key: inputKey(record), record: record, useSummary: useSummary}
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

// consumeEcho drops inputs already in WAL. Parts-only inputs use the kernel's
// summary even if the driver emits its own text for the same input ID.
// Legacy driver events may carry only text and actor. Match such echoes in FIFO
// order, with earlier synthesized inputs preceding newer pending ones.
func (q *inputQueue) consumeEcho(record *agentdv1.RecordEnvelope) *agentdv1.RecordEnvelope {
	key := inputKey(record)
	q.mu.Lock()
	defer q.mu.Unlock()
	for i, previous := range q.flushed {
		if previous.matches(key) {
			q.flushed = slices.Delete(q.flushed, i, i+1)
			return nil
		}
	}
	for i, pending := range q.pending {
		if pending.key.matches(key) {
			q.pending = slices.Delete(q.pending, i, i+1)
			if pending.useSummary {
				record = proto.CloneOf(record)
				record.Payload = pending.record.Payload
				record.Redacted = record.GetRedacted() || pending.record.GetRedacted()
			} else if key.interaction {
				// An immediate driver echo can beat the command return. Keep the
				// driver location and message, but use the host's command identity.
				record = proto.CloneOf(record)
				host := pending.record.GetControlEvent()
				echo := record.GetControlEvent()
				echo.CommandId = host.GetCommandId()
				echo.Sender = proto.CloneOf(host.GetSender())
			}
			break
		}
	}
	return record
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
