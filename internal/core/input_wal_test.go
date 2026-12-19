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

func TestPriorContextIsOnlyInDriverPrompt(t *testing.T) {
	spec := &pb.RunSpec{PriorContext: "quoted material", Prompt: "current request", InputId: "turn", Workspace: &pb.WorkspaceSpec{
		Mode: pb.WorkspaceMode_WORKSPACE_MODE_EPHEMERAL, ReuseExistingWorktree: true}, CollaborationMode: localOnly}
	if err := validateManagedWorkspace(spec, originLocal); err != nil {
		t.Fatal(err)
	}
	if err := validateManagedWorkspace(spec, originRemote); err == nil {
		t.Fatal("remote context accepted")
	}
	d := driverInputSpec(spec)
	if d.Prompt != "quoted material\n\nCurrent user request:\ncurrent request" || d.PriorContext != "" || spec.Prompt != "current request" || requestFingerprint(spec) == requestFingerprint(d) {
		t.Fatal("lost prompt separation")
	}
	for _, id := range []string{"turn", ""} {
		for _, late := range []bool{false, true} {
			var q inputQueue
			q.expectInitial(inputWALRecord(spec.InputId, nil, spec.Prompt, nil), spec, d.Prompt)
			echo := userInputRecord(id, nil, d.Prompt)
			if late {
				got := q.takeAccepted()
				if len(got) != 1 || got[0].GetSemanticEvent().GetText() != spec.Prompt || q.consumeEcho(echo) != nil {
					t.Fatal("late echo exposed prior context")
				}
			} else if got := q.consumeEcho(echo); got.GetSemanticEvent().GetText() != spec.Prompt || len(q.takeAccepted()) != 0 {
				t.Fatal("immediate echo exposed prior context")
			}
		}
	}
	spec.NativeSessionHandle = "old"
	if validateManagedWorkspace(spec, originLocal) == nil {
		t.Fatal("accepted previous native handle")
	}
	spec.NativeSessionHandle = ""
	spec.PriorContext = string(make([]byte, 16<<10+1))
	if validateManagedWorkspace(spec, originLocal) == nil {
		t.Fatal("oversized context")
	}
}
