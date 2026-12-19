package core

import (
	"testing"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestInputEchoRetainsIdentity(t *testing.T) {
	const content = "inspect"
	actor := &pb.ActorRef{ActorId: "author"}
	parts := []*pb.InputPart{{Kind: "image", MimeType: "image/png"}}
	t.Run("early text only echo", func(t *testing.T) {
		var q inputQueue
		p := q.expect(inputWALRecord("user-id", actor, content, parts), false)
		raw := userInputRecord("", actor, content)
		raw.GetSemanticEvent().Attributes = map[string]string{"source": "driver"}
		got := q.consumeEcho(raw)
		q.resolve(p, true)
		attrs := got.GetSemanticEvent().GetAttributes()
		if attrs["input_id"] != "user-id" || attrs["source"] != "driver" || raw.GetSemanticEvent().GetAttributes()["input_id"] != "" || len(q.takeAccepted()) != 0 {
			t.Fatalf("lost input identity or changed driver envelope: %v", got)
		}
	})
	t.Run("early and late image echoes", func(t *testing.T) {
		var q inputQueue
		p := q.expect(inputWALRecord("one", actor, content, parts), false)
		echo := userInputRecord("one", actor, content+" [image]")
		if q.consumeEcho(echo) == nil {
			t.Fatal("first echo dropped")
		}
		q.resolve(p, true)
		if len(q.takeAccepted()) != 0 || q.consumeEcho(echo) != nil {
			t.Fatal("duplicate keyed input")
		}
		if q.consumeEcho(userInputRecord("two", actor, content+" [image]")) == nil {
			t.Fatal("distinct input dropped")
		}
	})
	t.Run("repeated ID cannot consume a new anonymous input", func(t *testing.T) {
		var q inputQueue
		keyed := userInputRecord("original", actor, content)
		if q.consumeEcho(keyed) == nil {
			t.Fatal("first input missing")
		}
		p := q.expect(userInputRecord("", actor, content), false)
		if q.consumeEcho(keyed) != nil {
			t.Fatal("duplicate keyed echo persisted")
		}
		q.resolve(p, true)
		if len(q.takeAccepted()) != 1 {
			t.Fatal("old keyed echo swallowed a new anonymous input")
		}
	})
	t.Run("child echo is independent of parent", func(t *testing.T) {
		var q inputQueue
		p := q.expect(userInputRecord("shared", actor, content), false)
		child := userInputRecord("shared", actor, content)
		child.AgentPath = []string{"child"}
		if q.consumeEcho(child) == nil {
			t.Fatal("child input missing")
		}
		q.resolve(p, true)
		if len(q.takeAccepted()) != 1 {
			t.Fatal("child input consumed the parent input")
		}
	})
	t.Run("do not guess missing IDs", func(t *testing.T) {
		var q inputQueue
		p := q.expect(inputWALRecord("", actor, content, parts), false)
		q.resolve(p, true)
		if len(q.takeAccepted()) != 1 || q.consumeEcho(userInputRecord("", actor, content+" [image]")) == nil {
			t.Fatal("different anonymous inputs were merged")
		}
	})
}

func TestOnlyQueuedReceiptsMarkSyntheticInput(t *testing.T) {
	for _, status := range []pb.DeliveryStatus{
		pb.DeliveryStatus_DELIVERY_STATUS_QUEUED_LOCAL_WAL, pb.DeliveryStatus_DELIVERY_STATUS_QUEUED_NATIVE,
		pb.DeliveryStatus_DELIVERY_STATUS_STARTED, pb.DeliveryStatus_DELIVERY_STATUS_INJECTED,
	} {
		var q inputQueue
		p := q.expect(inputWALRecord("q", nil, "question", nil), false)
		q.resolveDelivery(p, true, status)
		got := q.takeAccepted()
		queued := status == pb.DeliveryStatus_DELIVERY_STATUS_QUEUED_LOCAL_WAL || status == pb.DeliveryStatus_DELIVERY_STATUS_QUEUED_NATIVE
		if len(got) != 1 || (got[0].GetSemanticEvent().GetAttributes()["queued"] == "true") != queued {
			t.Fatalf("status %v: %v", status, got)
		}
		if q.consumeEcho(userInputRecord("q", nil, "question")) != nil {
			t.Fatalf("duplicate delivery after %v", status)
		}
	}
}
