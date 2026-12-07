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
	"time"

	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

type compactingTestSession struct {
	*fakeSession
	commands map[string]string
}

func (s *compactingTestSession) Compact(_ context.Context, commandID, instructions string) (*pb.CommandResult, error) {
	if _, exists := s.commands[commandID]; exists {
		return nil, errors.New("compaction was called twice for the same command")
	}
	s.commands[commandID] = instructions
	return &pb.CommandResult{Accepted: true}, nil
}

func TestCompactRunDispatchAndCollaboration(t *testing.T) {
	ctx := t.Context()
	session := &compactingTestSession{
		fakeSession: &fakeSession{events: make(chan *pb.RecordEnvelope)},
		commands:    make(map[string]string),
	}
	st := openRecoveryStore(t, filepath.Join(t.TempDir(), "state.db"))
	k := newHybridKernel(t, st, nil, &sessionDriver{session: session})
	if _, err := k.StartRun(ctx, &pb.RunSpec{RunId: "run", RuntimeId: "fake"}, 0); err != nil {
		t.Fatal(err)
	}

	var calls sync.WaitGroup
	for range 4 {
		calls.Go(func() {
			result, err := k.CompactRun(ctx, "run", "direct", "keep decisions")
			if err != nil || !result.GetAccepted() || result.GetCommandId() != "direct" ||
				result.GetRunId() != "run" || result.GetProcessedAt() == nil {
				t.Errorf("direct compact = %v, %v", result, err)
			}
		})
	}
	calls.Wait()
	cmd := &pb.CommandEnvelope{RunId: "run", CommandId: "blocked", Command: &pb.CommandEnvelope_Compact{
		Compact: &pb.CompactCommand{Instructions: "keep decisions and open questions"},
	}}
	result, err := k.ExecuteCommand(ctx, cmd)
	if err != nil || result.GetAccepted() || result.GetFailure().GetCode() != pb.FailureCode_FAILURE_CODE_COLLABORATION_DISABLED {
		t.Fatalf("private run accepted remote compact: %v, %v", result, err)
	}
	if _, err := k.SetRunCollaboration(ctx, "run", shared); err != nil {
		t.Fatal(err)
	}
	cmd.CommandId = "remote"
	result, err = k.ExecuteCommand(ctx, cmd)
	if err != nil || !result.GetAccepted() || len(session.commands) != 2 ||
		session.commands["direct"] != "keep decisions" || session.commands["remote"] != cmd.GetCompact().GetInstructions() {
		t.Fatalf("shared compact = %v, %v, calls %v", result, err, session.commands)
	}
}

func TestCompactRunUnsupported(t *testing.T) {
	k, st, _ := openTestRun(t, 0)
	result, err := k.CompactRun(t.Context(), "run", "compact", "")
	if err != nil || result.GetAccepted() ||
		result.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED ||
		result.GetFailure().GetCode() != pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION ||
		result.GetFailure().GetMessage() != "runtime does not support native compaction" {
		t.Fatalf("compact without extension = %v, %v", result, err)
	}
	receipt, found, err := st.GetCommandResult(t.Context(), "compact")
	if err != nil || !found || !proto.Equal(result, receipt) {
		t.Fatalf("stored compact receipt = %v, %t, %v", receipt, found, err)
	}
}

type mcpProbeDriver struct {
	hybridDriver
	probed   []pb.ProbeLevel
	caps     *pb.RuntimeCapabilities
	probeErr error
}

func (d *mcpProbeDriver) Probe(_ context.Context, level pb.ProbeLevel) (*pb.RuntimeDescriptor, error) {
	d.probed = append(d.probed, level)
	return &pb.RuntimeDescriptor{Capabilities: d.caps}, d.probeErr
}

func TestConditionalMCPInjection(t *testing.T) {
	for _, tc := range []struct {
		name     string
		caps     *pb.RuntimeCapabilities
		probeErr error
		want     []string
	}{
		{"http only", &pb.RuntimeCapabilities{SupportsMcpHttp: true}, nil, []string{"http", "required", "local"}},
		{"stdio only", &pb.RuntimeCapabilities{SupportsMcpStdio: true}, nil, []string{"stdio", "required", "local"}},
		{"neither", &pb.RuntimeCapabilities{}, nil, []string{"required", "local"}},
		{"no declaration", nil, nil, []string{"http", "stdio", "required", "local"}},
		{"probe unavailable", nil, errors.New("unavailable"), []string{"http", "stdio", "required", "local"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			var opened *pb.RunSpec
			driver := &mcpProbeDriver{caps: tc.caps, probeErr: tc.probeErr}
			driver.open = func(req spi.OpenRequest, _ *hybridSession) { opened = req.Spec }
			st := openRecoveryStore(t, filepath.Join(t.TempDir(), "state.db"))
			k := newHybridKernel(t, st, nil, driver)
			k.SetHybridPolicy(core.HybridPolicy{Profile: "profile"})
			if err := k.ApplyCapabilityBundle(ctx, &pb.CapabilityBundle{BundleVersion: "test", McpServers: []*pb.McpServerSpec{
				{Name: "http", Transport: "http", Optional: true, TargetRuntimes: []string{"fake", "other"}},
				{Name: "stdio", Transport: "stdio", Optional: true},
				{Name: "required", Transport: "stdio", Locked: true, TargetRuntimes: []string{"fake"}},
				{Name: "local", Transport: "http", Locked: true, TargetRuntimes: []string{"other"}},
			}}); err != nil {
				t.Fatal(err)
			}
			spec := &pb.RunSpec{RuntimeId: "fake", McpServers: []*pb.McpServerSpec{{Name: "local", Command: "run-config"}}}
			if _, err := k.StartRun(ctx, spec, 0); err != nil {
				t.Fatal(err)
			}
			var names []string
			for _, server := range opened.GetMcpServers() {
				names = append(names, server.GetName())
			}
			if !slices.Equal(names, tc.want) || opened.GetMcpServers()[len(names)-1].GetCommand() != "run-config" ||
				!slices.Equal(driver.probed, []pb.ProbeLevel{pb.ProbeLevel_PROBE_LEVEL_LOCAL}) {
				t.Fatalf("injected = %v, probes = %v", opened.GetMcpServers(), driver.probed)
			}
			spec.McpServers = []*pb.McpServerSpec{{Name: "required", Command: "override"}}
			_, err := k.StartRun(ctx, spec, 0)
			requirePolicyRejected(t, err)
		})
	}
}

func TestStructuredInputWAL(t *testing.T) {
	ctx := t.Context()
	const secret = "private-input-credential"
	var session *hybridSession
	parts := []*pb.InputPart{
		{Kind: "text", Text: "Inspect " + secret},
		{Kind: "image", Label: "screenshot", MimeType: "image/png", DataBase64: "YWJjZA==",
			Uri: "https://account:uri-password@example.test/" + secret + "?token=query-secret#fragment-secret"},
		{Kind: "image", Uri: "data:image/png;base64,ZmFrZQ=="},
		{Kind: "file_ref", Path: "notes.md", StartLine: 4, EndLine: 12},
	}
	k, st := hybridFixture(t, &hybridDriver{open: func(req spi.OpenRequest, s *hybridSession) {
		session = s
		if req.Spec.GetPrompt() != "" || !proto.Equal(req.Spec.GetInputParts()[0], parts[0]) {
			t.Errorf("driver received altered prompt parts: %v", req.Spec.GetInputParts())
		}
		echo := semantic(input, "driver echo")
		echo.GetSemanticEvent().Attributes = map[string]string{"input_id": "initial"}
		echo.GetSemanticEvent().ArgumentsJson = `{"data":"YWJjZA=="}`
		echo.TurnId = "turn"
		s.events <- echo
	}}, nil)
	started, err := k.StartRun(ctx, &pb.RunSpec{
		RuntimeId: "fake", InputId: "initial", InputParts: parts, RunCredentials: map[string]string{"key": secret},
	}, 0)
	if err != nil {
		t.Fatal(err)
	}
	runID := started.GetRunId()
	for _, cmd := range []*pb.DeliverInputCommand{
		{InputId: "follow", Parts: parts},
		{InputId: "rejected", Parts: []*pb.InputPart{{Kind: "text", Text: "rejected text"}}},
		{InputId: "legacy", Content: "legacy text", Parts: parts},
	} {
		res, err := k.DeliverInput(ctx, runID, cmd.GetInputId(), &pb.ActorRef{ActorId: "actor"}, cmd)
		if err != nil || res.GetAccepted() != (cmd.GetInputId() != "rejected") {
			t.Fatalf("deliver %q = %v, %v", cmd.GetInputId(), res, err)
		}
	}
	session.events <- semantic(text, "reply")
	waitForAssistantText(t, k, started.GetStreamId(), "reply")
	lateEcho := semantic(input, "late driver echo")
	lateEcho.GetSemanticEvent().Attributes = map[string]string{"input_id": "follow"}
	session.events <- lateEcho
	if result, err := k.CancelRun(ctx, runID, "cancel", "", false); err != nil || !result.GetAccepted() {
		t.Fatalf("cancel = %v, %v", result, err)
	}
	records, err := st.ListRecordsAfter(ctx, started.GetStreamId(), 0, 32)
	if err != nil {
		t.Fatal(err)
	}
	var inputs []*pb.RecordEnvelope
	for _, rec := range records {
		if rec.GetSemanticEvent().GetKind() == input {
			inputs = append(inputs, rec)
		}
	}
	if len(inputs) != 3 {
		t.Fatalf("input WAL = %v", inputs)
	}
	for i, rec := range inputs[:2] {
		event := rec.GetSemanticEvent()
		wantID := []string{"initial", "follow"}[i]
		for _, snippet := range []string{"Inspect [REDACTED]", "screenshot", "image/png", "https://example.test/[REDACTED]", "notes.md:4-12"} {
			if !strings.Contains(event.GetText(), snippet) {
				t.Errorf("missing %q in %v", snippet, event)
			}
		}
		for _, value := range []string{secret, "uri-password", "query-secret", "fragment-secret", "YWJjZA==", "ZmFrZQ=="} {
			if strings.Contains(rec.String(), value) {
				t.Errorf("input WAL leaked %q", value)
			}
		}
		if !rec.GetRedacted() || event.GetAttributes()["input_id"] != wantID {
			t.Errorf("input WAL identity/redaction = %v", rec)
		}
	}
	if inputs[0].GetTurnId() != "turn" || inputs[1].GetSemanticEvent().GetSender().GetActorId() != "actor" ||
		inputs[2].GetSemanticEvent().GetText() != "legacy text" {
		t.Fatalf("input WAL metadata = %v", inputs)
	}
}

type inspectingTestWorkspace struct {
	hybridWorkspace
	inspect func(context.Context, string) (*pb.WorkspaceSummary, error)
}

func (w inspectingTestWorkspace) Name() string { return "inspecting-workspace" }

func (w inspectingTestWorkspace) Inspect(ctx context.Context, path string) (*pb.WorkspaceSummary, error) {
	return w.inspect(ctx, path)
}

func TestTerminalWorkspaceInspection(t *testing.T) {
	for _, tc := range []struct {
		name     string
		epoch    int64
		probeErr error
	}{
		{name: "leased completion", epoch: 10},
		{name: "local sync"},
		{name: "unavailable workspace", probeErr: errors.New("unavailable")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			session := &fakeSession{events: make(chan *pb.RecordEnvelope, 1)}
			st := openRecoveryStore(t, filepath.Join(t.TempDir(), "state.db"))
			k := newHybridKernel(t, st, nil, &sessionDriver{session: session})
			k.SetHybridPolicy(core.HybridPolicy{Profile: "profile", LocalSyncMode: usage})
			var inspections atomic.Int32
			k.Workspaces().MustRegister(inspectingTestWorkspace{hybridWorkspace{mode: docker}, func(ctx context.Context, path string) (*pb.WorkspaceSummary, error) {
				inspections.Add(1)
				if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > 3*time.Second || path != "/private/workspace" || !session.closed.Load() {
					t.Errorf("inspection must use prepared path and run after close with a short deadline")
				}
				return &pb.WorkspaceSummary{Mode: docker, CheckoutBranch: "final", HeadSha: "final-sha", WorkspaceRef: "safe-ref"}, tc.probeErr
			}})
			started, err := k.StartRun(ctx, &pb.RunSpec{RuntimeId: "fake", Workspace: &pb.WorkspaceSpec{
				Mode: docker, RepoUrl: "https://example.test/repo", BaseRef: "base", CheckoutBranch: "initial",
			}}, tc.epoch)
			if err != nil {
				t.Fatal(err)
			}
			session.events <- &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
				Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL, RunState: pb.RunState_RUN_STATE_SUCCEEDED,
			}}}
			followCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			if err := k.Subscribe(followCtx, started.GetStreamId(), 0, true, func(*pb.RecordEnvelope) error { return nil }); err != nil {
				t.Fatal(err)
			}
			meta, found, err := st.GetRunHybridMeta(ctx, started.GetRunId())
			want := &pb.WorkspaceSummary{Mode: docker, RepoUrl: "https://example.test/repo", BaseRef: "base",
				CheckoutBranch: "final", HeadSha: "final-sha", WorkspaceRef: "safe-ref"}
			if tc.probeErr != nil {
				want.CheckoutBranch, want.HeadSha, want.WorkspaceRef = "initial", "head", ""
			}
			if err != nil || !found || !proto.Equal(meta.WorkspaceSummary, want) || inspections.Load() != 1 {
				t.Fatalf("terminal workspace = %v, found = %t, calls = %d, error = %v", meta.WorkspaceSummary, found, inspections.Load(), err)
			}
			if tc.epoch > 0 {
				pending, err := st.ListPendingTerminals(ctx, 10)
				if err != nil || len(pending) != 1 || pending[0].GetWorkspaceBranch() != want.GetCheckoutBranch() ||
					pending[0].GetWorkspaceHeadSha() != want.GetHeadSha() {
					t.Fatalf("CompleteRun outbox = %v, %v", pending, err)
				}
				return
			}
			pending, err := st.ListPendingLocalRunSyncs(ctx, 10)
			if err != nil || len(pending) != 1 || pending[0].Run.GetState() != pb.RunState_RUN_STATE_SUCCEEDED ||
				!proto.Equal(pending[0].Run.GetWorkspaceSummary(), want) {
				t.Fatalf("SyncLocalRun snapshot = %v, %v", pending, err)
			}
		})
	}
}
