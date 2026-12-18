package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

func TestHeartbeatOnlyControlPlane(t *testing.T) {
	ctx, srv, c := hybridPlane(t)
	desc := &pb.MachineDescriptor{MachineId: "inventory", HeartbeatOnly: true}
	en, err := c.EnrollMachine(ctx, connect.NewRequest(&pb.EnrollMachineRequest{Machine: desc, EnrollmentToken: "test"}))
	if err != nil || !slices.Contains(en.Msg.GetServerCapabilities(), "heartbeat_only") {
		t.Fatalf("enrollment: %v, %v", en, err)
	}
	reg, err := c.RegisterMachine(ctx, connect.NewRequest(&pb.RegisterMachineRequest{Machine: desc}))
	if err != nil || !slices.Contains(reg.Msg.GetServerCapabilities(), "heartbeat_only") {
		t.Fatalf("registration: %v, %v", reg, err)
	}
	view := func() machineView {
		rows := adminJSON[[]machineView](t, ctx, srv.URL, "GET", "/admin/machines", "", http.StatusOK)
		if len(rows) != 1 {
			t.Fatalf("machine count %d", len(rows))
		}
		return rows[0]
	}
	if v := view(); v.Online || v.Mode != "heartbeat_only" {
		t.Fatal("unexpected initial state", v)
	}
	if _, err := c.Heartbeat(ctx, connect.NewRequest(&pb.HeartbeatRequest{MachineId: "inventory", ActiveRunCount: 2})); err != nil {
		t.Fatal(err)
	}
	if v := view(); !v.Online || v.ActiveRunCount != 2 {
		t.Fatal("missing heartbeat", v)
	}
	if _, err := c.ClaimRuns(ctx, connect.NewRequest(&pb.ClaimRunsRequest{MachineId: "inventory", MaxClaims: 1})); err == nil {
		t.Fatal("dispatch accepted")
	}
	if _, err := c.PollCommands(ctx, connect.NewRequest(&pb.PollCommandsRequest{MachineId: "inventory"})); err == nil {
		t.Fatal("poll accepted")
	}
	desc.HeartbeatOnly = false
	if _, err := c.RegisterMachine(ctx, connect.NewRequest(&pb.RegisterMachineRequest{Machine: desc})); err == nil {
		t.Fatal("silent downgrade")
	}
}

func TestCapabilityBundle(t *testing.T) {
	ctx, server, client := hybridPlane(t)
	const path = "/admin/capabilities"
	get := func(method, body string) *pb.CapabilityBundle {
		data := adminJSON[json.RawMessage](t, ctx, server.URL, method, path, body, http.StatusOK)
		var bundle pb.CapabilityBundle
		if err := protojson.Unmarshal(data, &bundle); err != nil {
			t.Fatal(err)
		}
		return &bundle
	}
	syncBundle := func(version string, want *pb.CapabilityBundle) {
		t.Helper()
		resp, err := client.SyncCapabilityBundle(ctx, connect.NewRequest(&pb.SyncCapabilityBundleRequest{
			MachineId: "owner", CurrentVersion: version,
		}))
		if err != nil || resp.Msg.GetChanged() != (want != nil) || !proto.Equal(resp.Msg.GetBundle(), want) {
			t.Fatalf("sync from version %q: %v, %v", version, resp, err)
		}
	}
	heartbeat := func(reported, active string) {
		t.Helper()
		resp, err := client.Heartbeat(ctx, connect.NewRequest(&pb.HeartbeatRequest{
			MachineId: "owner", CapabilityBundleVersion: reported,
		}))
		if err != nil || resp.Msg.GetReRegisterRequired() || resp.Msg.GetCapabilityBundleVersion() != active {
			t.Fatalf("heartbeat from version %q: %v, %v", reported, resp, err)
		}
		machines := adminJSON[[]machineView](t, ctx, server.URL, "GET", "/admin/machines", "", http.StatusOK)
		if len(machines) != 1 || machines[0].CapabilityBundleVersion != reported {
			t.Fatalf("reported version %q missing from machine view: %+v", reported, machines)
		}
	}

	registerHybridMachine(t, ctx, client, "owner")
	if bundle := get("GET", ""); !proto.Equal(bundle, &pb.CapabilityBundle{}) {
		t.Fatalf("initial bundle: %v", bundle)
	}
	syncBundle("cached", nil)
	v1 := get("PUT", `{"bundleVersion":"v1","envDefaults":{"MODE":"example"}}`)
	if v1.GetBundleVersion() != "v1" || !v1.GetUpdatedAt().IsValid() || v1.GetEnvDefaults()["MODE"] != "example" ||
		!proto.Equal(get("GET", ""), v1) {
		t.Fatalf("stored v1 bundle: %v", v1)
	}
	heartbeat("cached", "v1")
	syncBundle("cached", v1)
	syncBundle("v1", nil)

	v2 := get("PUT", `{"bundle_version":"v2","updated_at":"2025-01-01T00:00:00Z","policy":{}}`)
	if v2.GetUpdatedAt().AsTime().Year() != 2025 || v2.GetPolicy() == nil || !proto.Equal(get("GET", ""), v2) {
		t.Fatalf("stored v2 bundle: %v", v2)
	}
	heartbeat("v1", "v2")
	syncBundle("v1", v2)
	syncBundle("v2", nil)

	adminJSON[json.RawMessage](t, ctx, server.URL, "PUT", path, `{"unknownField":true}`, http.StatusBadRequest)
	if !proto.Equal(get("GET", ""), v2) {
		t.Fatal("invalid update replaced the active bundle")
	}
	if _, err := client.SyncCapabilityBundle(ctx, connect.NewRequest(&pb.SyncCapabilityBundleRequest{})); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("missing machine ID: %v", err)
	}
}

func TestLocalRunSyncAndEvents(t *testing.T) {
	ctx, server, client := hybridPlane(t)
	summary := hybridRun()
	summary.NativeSessionHandle = "native-local"
	summary.WorkspaceSummary = &pb.WorkspaceSummary{
		Mode: pb.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE, CheckoutBranch: "example",
	}
	summary.Usage = &pb.UsageMetrics{InputTokens: 7}
	summary.LatestSeq = 2

	syncRun := func(owner, final string) (*connect.Response[pb.SyncLocalRunResponse], error) {
		return client.SyncLocalRun(ctx, connect.NewRequest(&pb.SyncLocalRunRequest{
			MachineId: owner, Run: summary, FinalSummary: final,
		}))
	}
	if _, err := syncRun("", ""); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("missing machine ID: %v", err)
	}
	if got, err := syncRun("owner", ""); err != nil || !got.Msg.GetAccepted() || !got.Msg.GetCollaborationAllowed() {
		t.Fatalf("sync local run: %v, %v", got, err)
	}
	if _, err := syncRun("other", ""); connect.CodeOf(err) != connect.CodeAlreadyExists {
		t.Fatalf("second machine took over local run: %v", err)
	}

	record := func(seq uint64, message string) *pb.RecordEnvelope {
		return &pb.RecordEnvelope{RunId: summary.GetRunId(), StreamId: summary.GetStreamId(), Seq: seq,
			Payload: &pb.RecordEnvelope_SemanticEvent{SemanticEvent: &pb.SemanticEvent{
				Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA, Text: message,
			}},
		}
	}
	req := &pb.PushLocalEventsRequest{MachineId: "other", RunId: summary.GetRunId(), StreamId: summary.GetStreamId(), Records: []*pb.RecordEnvelope{record(1, "wrong owner")}}
	if _, err := client.PushLocalEvents(ctx, connect.NewRequest(req)); connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatalf("another machine wrote local events: %v", err)
	}
	req.MachineId = "owner"
	push := func(want uint64, records ...*pb.RecordEnvelope) {
		t.Helper()
		req.Records = records
		resp, err := client.PushLocalEvents(ctx, connect.NewRequest(req))
		if err != nil || resp.Msg.GetAckedSeq() != want {
			t.Fatalf("WAL ack = %v, %v, want %d", resp, err, want)
		}
	}
	push(0, record(2, "second"))
	push(0, record(2, "replay"))

	path := "/admin/runs/" + summary.GetRunId() + "/events"
	history := func() []json.RawMessage {
		return adminJSON[[]json.RawMessage](t, ctx, server.URL, "GET", path, "", http.StatusOK)
	}
	if got := history(); len(got) != 0 {
		t.Fatalf("published records before filling the gap: %s", got)
	}
	watch := adminRequest(t, ctx, server.URL, "GET", path+"?follow=1", "", http.StatusOK)
	defer watch.Close()
	decoder := json.NewDecoder(watch)
	summary.State = pb.RunState_RUN_STATE_FAILED
	summary.Failure = &pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_PROCESS_CRASHED}
	if got, err := syncRun("owner", "summary"); err != nil || !got.Msg.GetAccepted() {
		t.Fatalf("sync terminal summary: %v, %v", got, err)
	}
	push(2, record(1, "first"))
	push(2, record(1, "replay"), record(2, "replay"))
	wantText := []string{"first", "second"}
	checkRecord := func(data json.RawMessage, i int) {
		t.Helper()
		got := decodeRecord(t, data)
		if got.GetSeq() != uint64(i+1) || got.GetSemanticEvent().GetText() != wantText[i] {
			t.Fatalf("event %d: %v", i, got)
		}
	}
	for i := range wantText {
		var data json.RawMessage
		if err := decoder.Decode(&data); err != nil {
			t.Fatal(err)
		}
		checkRecord(data, i)
	}
	if err := decoder.Decode(new(json.RawMessage)); !errors.Is(err, io.EOF) {
		t.Fatalf("follow did not end after final WAL: %v", err)
	}
	replayed := history()
	if len(replayed) != len(wantText) {
		t.Fatalf("history: %s", replayed)
	}
	for i, data := range replayed {
		checkRecord(data, i)
	}

	runs := adminJSON[[]runView](t, ctx, server.URL, "GET", "/admin/runs", "", http.StatusOK)
	if len(runs) != 1 {
		t.Fatalf("local run upsert created duplicate views: %+v", runs)
	}
	run := runs[0]
	if run.Origin != pb.RunOrigin_RUN_ORIGIN_LOCAL.String() || run.LeaseEpoch != 0 || run.MachineID != "owner" ||
		run.RunID != summary.GetRunId() || run.SessionID != summary.GetSessionId() || run.RuntimeID != summary.GetRuntimeId() ||
		run.State != summary.GetState().String() || run.LocalSyncMode != summary.GetLocalSyncMode().String() ||
		run.CollaborationMode != summary.GetCollaborationMode().String() || run.NativeSessionHandle != summary.GetNativeSessionHandle() ||
		run.FinalSummary != "summary" || run.Streams[summary.GetStreamId()] != 2 ||
		!proto.Equal(run.WorkspaceSummary, summary.GetWorkspaceSummary()) || !proto.Equal(run.Usage, summary.GetUsage()) ||
		!proto.Equal(run.Failure, summary.GetFailure()) {
		t.Fatalf("invalid local run view: %+v", run)
	}
	adminJSON[json.RawMessage](t, ctx, server.URL, "POST", "/admin/runs/"+run.RunID+"/fence", "", http.StatusConflict)
}

func TestLocalRunCollaboration(t *testing.T) {
	for _, mode := range []string{"poll", "attach"} {
		t.Run(mode, func(t *testing.T) {
			ctx, server, client := hybridPlane(t)
			const owner = "owner"
			registerHybridMachine(t, ctx, client, owner)
			registerHybridMachine(t, ctx, client, "other")
			summary := hybridRun()
			path := "/admin/runs/" + summary.GetRunId() + "/steer"
			syncRun := func(allowed bool) {
				t.Helper()
				resp, err := client.SyncLocalRun(ctx, connect.NewRequest(&pb.SyncLocalRunRequest{MachineId: owner, Run: summary}))
				if err != nil || !resp.Msg.GetAccepted() || resp.Msg.GetCollaborationAllowed() != allowed {
					t.Fatalf("local run sync: %v, %v", resp, err)
				}
			}
			summary.CollaborationMode = pb.CollaborationMode_COLLABORATION_MODE_LOCAL_ONLY
			syncRun(true)
			adminJSON[json.RawMessage](t, ctx, server.URL, "POST", path, `{"content":"blocked"}`, http.StatusConflict)

			summary.CollaborationMode = pb.CollaborationMode_COLLABORATION_MODE_SHARED
			summary.LocalSyncMode = pb.LocalSyncMode_LOCAL_SYNC_MODE_METADATA_USAGE
			syncRun(true)
			adminJSON[json.RawMessage](t, ctx, server.URL, "POST", path, `{"content":"blocked"}`, http.StatusConflict)
			summary.LocalSyncMode = pb.LocalSyncMode_LOCAL_SYNC_MODE_FULL_REDACTED
			adminJSON[json.RawMessage](t, ctx, server.URL, "PUT", "/admin/capabilities", `{"bundleVersion":"denied","policy":{}}`, http.StatusOK)
			syncRun(false)
			adminJSON[json.RawMessage](t, ctx, server.URL, "POST", path, `{"content":"blocked"}`, http.StatusConflict)
			adminJSON[json.RawMessage](t, ctx, server.URL, "PUT", "/admin/capabilities",
				`{"bundleVersion":"allowed","policy":{"allowSharedLocalCollaboration":true}}`, http.StatusOK)

			queue := func() commandResponse {
				t.Helper()
				queued := adminJSON[commandResponse](t, ctx, server.URL, "POST", path,
					`{"content":"keep going","sender":{"actor_id":"a1","display_name":"Collaborator","kind":"human"}}`, http.StatusAccepted)
				if queued.CommandID == "" {
					t.Fatal("command ID missing from queue response")
				}
				return queued
			}
			poll := func(machine string) []*pb.CommandEnvelope {
				t.Helper()
				resp, err := client.PollCommands(ctx, connect.NewRequest(&pb.PollCommandsRequest{
					MachineId: machine, ActiveRunIds: []string{summary.GetRunId()},
				}))
				if err != nil {
					t.Fatal(err)
				}
				return resp.Msg.GetCommands()
			}
			var (
				queued    commandResponse
				delivered *pb.CommandEnvelope
			)
			result := func() *pb.CommandResult {
				return &pb.CommandResult{CommandId: queued.CommandID, RunId: summary.GetRunId(), Accepted: true}
			}
			switch mode {
			case "poll":
				queued = queue()
				if got := poll("other"); len(got) != 0 {
					t.Fatalf("commands leaked to a different machine: %v", got)
				}
				got := poll(owner)
				if len(got) != 1 {
					t.Fatalf("poll commands: %v", got)
				}
				delivered = got[0]
				resp, err := client.AckCommand(ctx, connect.NewRequest(&pb.AckCommandRequest{MachineId: owner, Result: result()}))
				if err != nil || !resp.Msg.GetAccepted() || len(poll(owner)) != 0 {
					t.Fatalf("poll acknowledgment: %v, %v", resp, err)
				}
			case "attach":
				protocols := &http.Protocols{}
				protocols.SetUnencryptedHTTP2(true)
				transport := &http.Transport{Protocols: protocols}
				t.Cleanup(transport.CloseIdleConnections)
				attached := agentdv1connect.NewControlPlaneServiceClient(&http.Client{Transport: transport}, server.URL).Attach(ctx)
				defer attached.CloseResponse()
				defer attached.CloseRequest()
				if err := attached.Send(&pb.AttachRequest{MachineId: owner, Message: &pb.AttachRequest_Heartbeat{
					Heartbeat: &pb.HeartbeatRequest{MachineId: owner},
				}}); err != nil {
					t.Fatal(err)
				}
				hb, err := attached.Receive()
				if err != nil || hb.GetHeartbeat().GetCapabilityBundleVersion() != "allowed" {
					t.Fatalf("attach heartbeat: %v, %v", hb, err)
				}
				queued = queue()
				frame, err := attached.Receive()
				if err != nil {
					t.Fatal(err)
				}
				delivered = frame.GetCommand()
				if err := attached.Send(&pb.AttachRequest{MachineId: owner, Message: &pb.AttachRequest_CommandResult{CommandResult: result()}}); err != nil {
					t.Fatal(err)
				}
			}
			wantSender := &pb.ActorRef{ActorId: "a1", DisplayName: "Collaborator", Kind: "human"}
			if delivered.GetCommandId() != queued.CommandID || delivered.GetRunId() != summary.GetRunId() ||
				delivered.GetSessionId() != summary.GetSessionId() || delivered.GetDeliverInput().GetContent() != "keep going" ||
				!proto.Equal(delivered.GetSender(), wantSender) {
				t.Fatalf("delivered command: %v", delivered)
			}
			eventually(t, "local command receipt", func() bool {
				receipt := adminJSON[commandResponse](t, ctx, server.URL, "GET", "/admin/commands/"+queued.CommandID, "", http.StatusOK)
				return receipt.Result.GetAccepted()
			})
		})
	}
}

func TestAdminCompactCommand(t *testing.T) {
	for _, origin := range []string{"platform", "shared-local"} {
		t.Run(origin, func(t *testing.T) {
			ctx, server, client := hybridPlane(t)
			const owner = "owner"
			registerHybridMachine(t, ctx, client, owner, &pb.RuntimeDescriptor{RuntimeId: "fake", Installed: true})
			var runID, sessionID, body, instructions string
			var sender *pb.ActorRef
			if origin == "shared-local" {
				summary := hybridRun()
				resp, err := client.SyncLocalRun(ctx, connect.NewRequest(&pb.SyncLocalRunRequest{MachineId: owner, Run: summary}))
				if err != nil || !resp.Msg.GetAccepted() || !resp.Msg.GetCollaborationAllowed() {
					t.Fatalf("sync shared run: %v, %v", resp, err)
				}
				runID, sessionID = summary.GetRunId(), summary.GetSessionId()
				body = `{"instructions":"keep decisions","sender":{"actor_id":"a1","kind":"human"}}`
				instructions, sender = "keep decisions", &pb.ActorRef{ActorId: "a1", Kind: "human"}
			} else {
				run := adminJSON[dispatchResponse](t, ctx, server.URL, "POST", "/admin/runs",
					`{"runtime_id":"fake","prompt":"test"}`, http.StatusCreated)
				resp, err := client.ClaimRuns(ctx, connect.NewRequest(&pb.ClaimRunsRequest{MachineId: owner, MaxClaims: 1}))
				if err != nil || len(resp.Msg.GetRuns()) != 1 || resp.Msg.GetRuns()[0].GetSpec().GetRunId() != run.RunID {
					t.Fatalf("claim platform run: %v, %v", resp, err)
				}
				runID, sessionID = run.RunID, run.SessionID
			}
			path := "/admin/runs/" + runID + "/compact"
			queued := adminJSON[commandResponse](t, ctx, server.URL, "POST", path, body, http.StatusAccepted)
			poll := func() []*pb.CommandEnvelope {
				t.Helper()
				resp, err := client.PollCommands(ctx, connect.NewRequest(&pb.PollCommandsRequest{
					MachineId: owner, ActiveRunIds: []string{runID},
				}))
				if err != nil {
					t.Fatal(err)
				}
				return resp.Msg.GetCommands()
			}
			commands := poll()
			if queued.CommandID == "" || len(commands) != 1 {
				t.Fatalf("queue response %v, delivered commands %v", queued, commands)
			}
			cmd := commands[0]
			if cmd.GetCommandId() != queued.CommandID || cmd.GetRunId() != runID || cmd.GetSessionId() != sessionID ||
				cmd.GetCompact() == nil || cmd.GetCompact().GetInstructions() != instructions || !proto.Equal(cmd.GetSender(), sender) {
				t.Fatalf("delivered compact command: %v", cmd)
			}
			result := &pb.CommandResult{CommandId: queued.CommandID, RunId: runID, Accepted: true,
				DeliveryStatus: pb.DeliveryStatus_DELIVERY_STATUS_STARTED}
			ack, err := client.AckCommand(ctx, connect.NewRequest(&pb.AckCommandRequest{MachineId: owner, Result: result}))
			if err != nil || !ack.Msg.GetAccepted() {
				t.Fatalf("acknowledge compact: %v, %v", ack, err)
			}
			receipt := adminJSON[commandResponse](t, ctx, server.URL, "GET", "/admin/commands/"+queued.CommandID, "", http.StatusOK)
			if receipt.CommandID != queued.CommandID || !proto.Equal(receipt.Result, result) || len(poll()) != 0 {
				t.Fatalf("compact receipt: %+v", receipt)
			}
		})
	}
}

func hybridPlane(t *testing.T) (context.Context, *httptest.Server, agentdv1connect.ControlPlaneServiceClient) {
	t.Helper()
	cp := newMinimalCP(slog.New(slog.NewTextHandler(io.Discard, nil)), false)
	server := httptest.NewUnstartedServer(cp.handler())
	server.Config.Protocols = &http.Protocols{}
	server.Config.Protocols.SetHTTP1(true)
	server.Config.Protocols.SetUnencryptedHTTP2(true)
	server.Start()
	t.Cleanup(server.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx, server, agentdv1connect.NewControlPlaneServiceClient(server.Client(), server.URL)
}

func registerHybridMachine(t *testing.T, ctx context.Context, client agentdv1connect.ControlPlaneServiceClient, id string, runtimes ...*pb.RuntimeDescriptor) {
	t.Helper()
	_, err := client.RegisterMachine(ctx, connect.NewRequest(&pb.RegisterMachineRequest{
		Machine: &pb.MachineDescriptor{MachineId: id, Runtimes: runtimes},
	}))
	if err != nil {
		t.Fatal(err)
	}
}

func hybridRun() *pb.RunSummary {
	return &pb.RunSummary{
		RunId: "local-run", SessionId: "local-session", StreamId: "local-stream", RuntimeId: "fake",
		State: pb.RunState_RUN_STATE_RUNNING, CollaborationMode: pb.CollaborationMode_COLLABORATION_MODE_SHARED,
		LocalSyncMode: pb.LocalSyncMode_LOCAL_SYNC_MODE_FULL_REDACTED,
	}
}
