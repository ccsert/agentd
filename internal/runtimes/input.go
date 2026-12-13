package runtimes

import pb "agentd.dev/agentd/sdk/go/agentd/v1"

// UserInputEvent preserves the delivery ID so the kernel can match an echo
// even when a driver's attachment summary differs from the WAL summary.
func UserInputEvent(id string, sender *pb.ActorRef, text string) *pb.SemanticEvent {
	event := &pb.SemanticEvent{Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_USER_INPUT, Text: text, Sender: sender}
	if id != "" {
		event.Attributes = map[string]string{"input_id": id}
	}
	return event
}
