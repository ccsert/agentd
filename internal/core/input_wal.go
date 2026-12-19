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
	changes []*agentdv1.RecordEnvelope
	mu      sync.Mutex
	pending []*pendingInput
	flushed []inputIdentity
	written map[[sha256.Size]byte]struct{}
}

type pendingInput struct {
	key        inputIdentity
	record     *agentdv1.RecordEnvelope
	accepted   bool
	queued     bool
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

func (q *inputQueue) hasPending() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.pending) > 0 || len(q.changes) > 0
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
	q.resolveDelivery(pending, accepted, agentdv1.DeliveryStatus_DELIVERY_STATUS_UNSPECIFIED)
}

func (q *inputQueue) resolveDelivery(pending *pendingInput, accepted bool, status agentdv1.DeliveryStatus) {
	if pending == nil {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	pending.accepted = accepted
	pending.queued = status == agentdv1.DeliveryStatus_DELIVERY_STATUS_QUEUED_LOCAL_WAL ||
		status == agentdv1.DeliveryStatus_DELIVERY_STATUS_QUEUED_NATIVE
	if !accepted {
		q.pending = slices.DeleteFunc(q.pending, func(p *pendingInput) bool { return p == pending })
	}
}

// A logical input can be echoed before its receipt, after a synthesized
// record, or both. Keep only its digest for the lifetime of this stream.
// Interaction receipts are deduplicated by the stream pump.
func (q *inputQueue) firstInput(key inputIdentity) bool {
	if key.interaction || key.id == "" {
		return true
	}
	id := sha256.Sum256([]byte(key.id))
	if _, seen := q.written[id]; seen {
		return false
	}
	if q.written == nil {
		q.written = make(map[[sha256.Size]byte]struct{})
	}
	q.written[id] = struct{}{}
	return true
}

// Prefer a matching input ID over a legacy echo with the same text. For
// anonymous inputs retain FIFO matching by exact text and compatible actor.
func (q *inputQueue) consumeEcho(record *agentdv1.RecordEnvelope) *agentdv1.RecordEnvelope {
	key := inputKey(record)
	if !key.interaction && len(record.GetAgentPath()) > 0 {
		return record
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	// A repeated keyed echo must never consume a newer anonymous input
	// that happens to have the same body.
	if !q.firstInput(key) {
		q.flushed = slices.DeleteFunc(q.flushed, func(p inputIdentity) bool {
			return !p.interaction && p.id == key.id
		})
		return nil
	}
	index := -1
	if !key.interaction && key.id != "" {
		index = slices.IndexFunc(q.pending, func(p *pendingInput) bool {
			return !p.key.interaction && p.key.id == key.id
		})
	}
	if index < 0 {
		for i, previous := range q.flushed {
			if previous.matches(key) {
				q.flushed = slices.Delete(q.flushed, i, i+1)
				return nil
			}
		}
		index = slices.IndexFunc(q.pending, func(p *pendingInput) bool { return p.key.matches(key) })
	}
	if index >= 0 {
		pending := q.pending[index]
		q.pending = slices.Delete(q.pending, index, index+1)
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
		if key.id == "" {
			key.id = pending.key.id
			if !q.firstInput(key) {
				return nil
			}
		}
		if !key.interaction {
			if turnModel := pending.record.GetSemanticEvent().GetTurnModel(); turnModel != nil {
				record = proto.CloneOf(record)
				record.GetSemanticEvent().TurnModel = proto.CloneOf(turnModel)
			}
		}
		if !key.interaction && key.id != "" && record.GetSemanticEvent().GetAttributes()["input_id"] == "" {
			record = proto.CloneOf(record)
			event := record.GetSemanticEvent()
			if event.Attributes == nil {
				event.Attributes = make(map[string]string)
			}
			event.Attributes["input_id"] = key.id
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
		if q.firstInput(p.key) {
			// A real driver echo may already have started its turn. Mark only
			// host-synthesized inputs that were explicitly accepted into a queue.
			if p.queued && p.key.id != "" && !p.key.interaction {
				p.record.GetSemanticEvent().Attributes["queued"] = "true"
			}
			records = append(records, p.record)
			// Resolutions are deduplicated separately by host request ID.
			if !p.key.interaction {
				q.flushed = append(q.flushed, p.key)
			}
		}
		return true
	})
	records = append(records, q.changes...)
	q.changes = nil
	return records
}

// Compose reference material only at the driver boundary. It must never be a
// system prompt or a second input, and must not accumulate in semantic history.
func driverInputSpec(spec *agentdv1.RunSpec) *agentdv1.RunSpec {
	if spec.GetPriorContext() == "" {
		return spec
	}
	driver := proto.CloneOf(spec)
	driver.Prompt = driver.PriorContext + "\n\nCurrent user request:\n" + driver.Prompt
	driver.PriorContext = ""
	return driver
}

// Before the event pump starts, retain the authored text and match legacy
// anonymous echoes against the actual prompt the driver received.
func (q *inputQueue) expectInitial(input *agentdv1.RecordEnvelope, spec *agentdv1.RunSpec, delivered string) {
	p := q.expect(input, spec.GetPrompt() == "" || spec.GetPriorContext() != "" || (spec.GetInputId() != "" && len(spec.GetInputParts()) > 0))
	if spec.GetPriorContext() != "" {
		p.key.text = sha256.Sum256([]byte(delivered))
	}
	p.accepted = true
}
