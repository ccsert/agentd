package transport_test

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/transport"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
)

type scopedTestDriver struct {
	tunnelDriver
	token string
}

func (d *scopedTestDriver) ID() string { return "scoped-test-runtime" }
func (d *scopedTestDriver) OpenSession(ctx context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	if token := req.Spec.GetRunCredentials()["AGENTD_RUN_TOKEN"]; token != "" {
		d.token = token
	}
	return d.tunnelDriver.OpenSession(ctx, req)
}

func bearerRequest[T any](msg *T, token string) *connect.Request[T] {
	req := connect.NewRequest(msg)
	req.Header().Set("Authorization", "Bearer "+token)
	return req
}

func TestScopedRunBearerAuthorization(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, k, st, _ := tunnelFixture(t, "")
	driver := &scopedTestDriver{tunnelDriver: tunnelDriver{sessions: make(chan *tunnelSession, 4)}}
	k.Runtimes().MustRegister(driver)
	start := func(id, group string, visibility pb.AgentVisibility) *tunnelSession {
		t.Helper()
		_, err := k.StartRun(ctx, &pb.RunSpec{RuntimeId: driver.ID(), RunId: id, WorkspaceGroup: group, AgentVisibility: visibility}, 0)
		if err != nil {
			t.Fatal(err)
		}
		return receive(t, driver.sessions)
	}
	requireCode := func(err error, want connect.Code) {
		t.Helper()
		if connect.CodeOf(err) != want {
			t.Fatalf("got %v, want %v", err, want)
		}
	}
	caller := start("caller", "group", pb.AgentVisibility_AGENT_VISIBILITY_SIBLINGS_READONLY)
	readToken := driver.token
	start("writer", "group", pb.AgentVisibility_AGENT_VISIBILITY_SIBLINGS_COLLABORATE)
	writeToken := driver.token
	peer := start("peer", "group", 0)
	start("unrelated", "other", 0)
	ts := httptest.NewServer(transport.NewDaemonServer(config.Config{}, "machine", k).WithLocalAuthToken("operator").Handler())
	defer ts.Close()
	client := agentdv1connect.NewDaemonServiceClient(ts.Client(), ts.URL)
	if _, err := client.ApplyWorkspaceMerge(ctx, bearerRequest(&pb.ApplyWorkspaceMergeRequest{}, readToken)); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("scoped merge: %v", err)
	}
	if _, err := client.RunGC(ctx, bearerRequest(&pb.RunGCRequest{}, readToken)); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("scoped GC: %v", err)
	}

	for _, token := range []string{readToken, writeToken} {
		_, err := client.CleanupRunWorkspace(ctx, bearerRequest(&pb.CleanupRunWorkspaceRequest{RunId: "peer", Force: true}, token))
		requireCode(err, connect.CodePermissionDenied)
		_, err = client.PushRunWorkspace(ctx, bearerRequest(&pb.PushRunWorkspaceRequest{RunId: "peer"}, token))
		requireCode(err, connect.CodePermissionDenied)
		_, err = client.CancelRun(ctx, bearerRequest(&pb.CancelRunRequest{RunId: "peer", CommandId: "cmd-scoped-cancel"}, token))
		requireCode(err, connect.CodePermissionDenied)
	}

	for _, token := range []string{readToken, writeToken} {
		_, err := client.ListManagedArtifacts(ctx, bearerRequest(&pb.ListManagedArtifactsRequest{}, token))
		requireCode(err, connect.CodePermissionDenied)
		_, err = client.CreateWorkspaceSnapshot(ctx, bearerRequest(&pb.CreateWorkspaceSnapshotRequest{}, token))
		requireCode(err, connect.CodePermissionDenied)
		_, err = client.RestoreWorkspaceSnapshot(ctx, bearerRequest(&pb.RestoreWorkspaceSnapshotRequest{}, token))
		requireCode(err, connect.CodePermissionDenied)
		_, err = client.ListWorkspaceSnapshots(ctx, bearerRequest(&pb.ListWorkspaceSnapshotsRequest{}, token))
		requireCode(err, connect.CodePermissionDenied)
		_, err = client.ImportWorkspaceSnapshot(ctx, bearerRequest(&pb.ImportWorkspaceSnapshotRequest{}, token))
		requireCode(err, connect.CodePermissionDenied)
		export, err := client.ExportWorkspaceSnapshot(ctx, bearerRequest(&pb.ExportWorkspaceSnapshotRequest{}, token))
		if err == nil {
			if export.Receive() {
				t.Fatal("scoped snapshot export returned data")
			}
			err = export.Err()
			_ = export.Close()
		}
		requireCode(err, connect.CodePermissionDenied)
	}

	listed, err := client.ListSiblingRuns(ctx, bearerRequest(&pb.ListSiblingRunsRequest{}, readToken))
	if err != nil || len(listed.Msg.GetSiblings()) != 2 {
		t.Fatalf("siblings: %v / %v", listed, err)
	}

	first, err := client.ListSiblingRuns(ctx, bearerRequest(&pb.ListSiblingRunsRequest{Limit: 1}, readToken))
	if err != nil || len(first.Msg.GetSiblings()) != 1 || !first.Msg.GetTruncated() || first.Msg.GetNextCursor() == "" {
		t.Fatalf("first sibling page: %v / %v", first, err)
	}
	second, err := client.ListSiblingRuns(ctx, bearerRequest(&pb.ListSiblingRunsRequest{Limit: 1, Cursor: first.Msg.GetNextCursor()}, readToken))
	if err != nil || len(second.Msg.GetSiblings()) != 1 || second.Msg.GetTruncated() ||
		second.Msg.GetSiblings()[0].GetRunId() == first.Msg.GetSiblings()[0].GetRunId() {
		t.Fatalf("second sibling page: %v / %v", second, err)
	}
	_, err = client.ListSiblingRuns(ctx, bearerRequest(&pb.ListSiblingRunsRequest{RunId: "caller", WorkspaceGroup: "other"}, "operator"))
	requireCode(err, connect.CodeInvalidArgument)

	_, err = client.ListSiblingRuns(ctx, bearerRequest(&pb.ListSiblingRunsRequest{WorkspaceGroup: "other"}, readToken))
	requireCode(err, connect.CodePermissionDenied)
	_, err = client.GetRun(ctx, bearerRequest(&pb.GetRunRequest{RunId: "peer"}, readToken))
	requireCode(err, connect.CodePermissionDenied)
	_, err = client.AbortRun(ctx, bearerRequest(&pb.AbortRunRequest{RunId: "peer"}, writeToken))
	requireCode(err, connect.CodePermissionDenied)
	_, err = client.CheckMergeWorkspaces(ctx, bearerRequest(&pb.CheckMergeWorkspacesRequest{RunIds: []string{"peer"}}, writeToken))
	requireCode(err, connect.CodePermissionDenied)
	_, err = client.GetRunDiff(ctx, bearerRequest(&pb.GetRunDiffRequest{RunId: "unrelated"}, readToken))
	requireCode(err, connect.CodePermissionDenied)
	_, err = client.GetRunDiff(ctx, bearerRequest(&pb.GetRunDiffRequest{RunId: "peer"}, readToken))
	requireCode(err, connect.CodeUnimplemented)

	for _, req := range []*pb.SubscribeEventsRequest{
		{RunId: "unrelated"}, {RunId: "peer", StreamId: "unrelated-stream"}, {StreamId: "unrelated-stream"},
	} {
		stream, err := client.SubscribeEvents(ctx, bearerRequest(req, readToken))
		if err == nil {
			if stream.Receive() {
				t.Fatal("cross-group event read")
			}
			err = stream.Err()
			_ = stream.Close()
		}
		requireCode(err, connect.CodePermissionDenied)
	}
	peer.emitText("visible")
	stream, err := client.SubscribeEvents(ctx, bearerRequest(&pb.SubscribeEventsRequest{StreamId: "peer-stream", Follow: true}, readToken))
	if err != nil {
		t.Fatal(err)
	}
	if !stream.Receive() || stream.Msg().GetRecord().GetSemanticEvent().GetText() != "visible" {
		t.Fatalf("same group event: %v", stream.Err())
	}
	defer stream.Close()
	deliver := &pb.DeliverInputRequest{RunId: "peer", CommandId: "command", Input: &pb.DeliverInputCommand{InputId: "command", Content: "hi", Mode: pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN}, Sender: &pb.ActorRef{ActorId: "spoof"}}
	_, err = client.DeliverInput(ctx, bearerRequest(deliver, writeToken))
	requireCode(err, connect.CodePermissionDenied)
	if err := st.UpdateRunCollaboration(ctx, "peer", pb.CollaborationMode_COLLABORATION_MODE_SHARED); err != nil {
		t.Fatal(err)
	}
	_, err = client.DeliverInput(ctx, bearerRequest(deliver, readToken))
	requireCode(err, connect.CodePermissionDenied)
	result, err := client.DeliverInput(ctx, bearerRequest(deliver, writeToken))
	if err != nil || !result.Msg.GetResult().GetAccepted() {
		t.Fatalf("deliver: %v / %v", result, err)
	}
	if _, err := client.GetRun(ctx, bearerRequest(&pb.GetRunRequest{RunId: "peer"}, "operator")); err != nil {
		t.Fatal(err)
	}
	// A successful delivery now wakes the WAL pump immediately. Verify the
	// authorized record before ending the caller, then require revocation on
	// the very next read without any further traffic from the peer.
	if !stream.Receive() {
		t.Fatalf("missing authorized input: %v", stream.Err())
	}
	event := stream.Msg().GetRecord().GetSemanticEvent()
	if event.GetKind() != pb.SemanticEventKind_SEMANTIC_EVENT_KIND_USER_INPUT || event.GetText() != "hi" ||
		event.GetSender().GetKind() != "agent" || event.GetSender().GetActorId() != "writer" {
		t.Fatalf("unexpected scoped input: %v", event)
	}
	caller.succeed()
	if stream.Receive() {
		t.Fatal("scoped subscription survived token revocation")
	}
	requireCode(stream.Err(), connect.CodePermissionDenied)
	_ = stream.Close()
	peer.emitText("after revocation")
	eventually(t, "scoped input with server-assigned sender", func() bool {
		records, err := st.ListRecordsAfter(ctx, "peer-stream", 0, 16)
		if err != nil {
			return false
		}
		for _, record := range records {
			event := record.GetSemanticEvent()
			if event.GetText() == "hi" {
				return event.GetSender().GetActorId() == "writer" && event.GetSender().GetKind() == "agent"
			}
		}
		return false
	})
	if err := k.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	_, err = client.ListSiblingRuns(ctx, bearerRequest(&pb.ListSiblingRunsRequest{}, readToken))
	requireCode(err, connect.CodeUnauthenticated)
}

func TestWorkspaceCleanupRPCAndResolvedWorkdir(t *testing.T) {
	_, k, st, _ := tunnelFixture(t, "")
	ctx := t.Context()
	path := t.TempDir()
	if err := st.CreateEventStream(ctx, "stream", "", "stored", "session"); err != nil {
		t.Fatal(err)
	}
	if err := st.UpsertRun(ctx, spi.RunRecord{RunID: "stored", SessionID: "session", StreamID: "stream", Workdir: path, State: pb.RunState_RUN_STATE_RUNNING}); err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(transport.NewDaemonServer(config.Config{}, "machine", k).WithLocalAuthToken("operator").Handler())
	t.Cleanup(ts.Close)
	client := agentdv1connect.NewDaemonServiceClient(ts.Client(), ts.URL)
	run, err := client.GetRun(ctx, bearerRequest(&pb.GetRunRequest{RunId: "stored"}, "operator"))
	if err != nil || run.Msg.GetResolvedWorkdir() != path {
		t.Fatalf("GetRun = %v, %v", run, err)
	}
	for runID, want := range map[string]connect.Code{
		"": connect.CodeInvalidArgument, "missing": connect.CodeNotFound, "stored": connect.CodeFailedPrecondition,
	} {
		_, err := client.CleanupRunWorkspace(ctx, bearerRequest(&pb.CleanupRunWorkspaceRequest{RunId: runID}, "operator"))
		if connect.CodeOf(err) != want {
			t.Errorf("CleanupRunWorkspace(%q) = %v, want %v", runID, err, want)
		}
	}
	noAuth := httptest.NewServer(transport.NewDaemonServer(config.Config{}, "machine", k).Handler())
	t.Cleanup(noAuth.Close)
	local := agentdv1connect.NewDaemonServiceClient(noAuth.Client(), noAuth.URL)
	run, err = local.GetRun(ctx, connect.NewRequest(&pb.GetRunRequest{RunId: "stored"}))
	if err != nil || run.Msg.GetResolvedWorkdir() != "" {
		t.Fatalf("unauthenticated GetRun = %v, %v", run, err)
	}
}
