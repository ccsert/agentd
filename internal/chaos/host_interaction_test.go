package chaos_test

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"agentd.dev/agentd/internal/localnet"
	"agentd.dev/agentd/internal/runtimes/acp"
	"agentd.dev/agentd/internal/runtimes/claude"
	"agentd.dev/agentd/internal/runtimes/codex"
	"agentd.dev/agentd/internal/runtimes/cursor"
	"agentd.dev/agentd/internal/runtimes/pi"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"google.golang.org/protobuf/proto"
)

const (
	hostRequested = pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED
	hostResolved  = pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED
)

func runHostPeer(peer string) int {
	name, reuse := strings.CutSuffix(peer, "-reuse")
	switch name {
	case "acp":
		return hostACPPeer()
	case "codex":
		return hostCodexPeer(reuse)
	case "claude":
		return hostClaudePeer(reuse)
	case "pi":
		return hostPiPeer(reuse)
	}
	return 2
}

func hostDriver(t *testing.T, name string) spi.RuntimeDriver {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	switch name {
	case "codex":
		return codex.NewWithSessionStore(exe, t.TempDir())
	case "claude":
		return claude.New(exe)
	case "acp":
		return acp.New(acp.Spec{ID: "host-acp", Executable: exe, Args: []string{"--acp"}, Source: "builtin"})
	case "pi":
		return pi.NewWithSessionStore(exe, t.TempDir())
	case "cursor":
		return cursor.NewWithExecutable("cursor", filepath.Join(t.TempDir(), "missing"))
	}
	t.Fatal("unknown driver")
	return nil
}

type hostScenario struct {
	name, mode, reply        string
	manual, timeout, approve bool
}

func TestHostInteractionLifecycle(t *testing.T) {
	for _, name := range []string{"codex", "claude", "acp", "pi"} {
		t.Run(name, func(t *testing.T) {
			for _, tc := range []hostScenario{
				{"allow", "ask", "host-allowed", true, false, true},
				{"deny", "ask", "host-denied", true, false, false},
				{"ordinary tool", "auto_safe", "host-allowed", true, false, true},
				{"timeout", "ask", "host-denied", false, true, false},
				{"automatic", "auto", "host-allowed", false, false, false},
				{"unattended", "unattended", "host-denied", false, false, false},
			} {
				t.Run(tc.name, func(t *testing.T) { testHostScenario(t, name, tc) })
			}
		})
	}
}

func startHostRun(t *testing.T, ctx context.Context, peer string, tc hostScenario) (*chaosProfile, *pb.StartRunResponse) {
	t.Helper()
	root := chaosProfileTempDir(t)
	for _, key := range []string{"HOME", "USERPROFILE", "CODEX_HOME", "CLAUDE_CONFIG_DIR", "PI_CODING_AGENT_DIR"} {
		t.Setenv(key, root)
	}
	t.Setenv("GORACE", "atexit_sleep_ms=0")
	t.Setenv("AGENTD_TEST_HOST_PEER", peer)
	p := launchChaosProfile(t, t.Context(), root, "host")
	name := strings.TrimSuffix(peer, "-reuse")
	driver := hostDriver(t, name)
	if err := p.app.Runtimes.Upsert(driver); err != nil {
		t.Fatal(err)
	}
	p.connect(t, ctx)
	spec := &pb.RunSpec{RuntimeId: driver.ID(), Prompt: "Read the fixture", CloseAfterTurn: true,
		Workspace:    &pb.WorkspaceSpec{Mode: pb.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR, LocalPath: p.workspaceRoot},
		ApprovalMode: tc.mode, InteractionTimeoutSeconds: 10}
	if tc.timeout {
		spec.InteractionTimeoutSeconds = 1
	}
	if name == "pi" {
		spec.UserConfigurationMode = "exclude"
	}
	start, err := p.client.StartRun(ctx, chaosAuth(&pb.StartRunRequest{Spec: spec}, p.token))
	if err != nil {
		t.Fatal(err)
	}
	return p, start.Msg
}

func testHostScenario(t *testing.T, name string, tc hostScenario) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	p, start := startHostRun(t, ctx, name, tc)
	id := start.GetRunId()
	var requestID string
	var requestSeq uint64
	get := func(ctx context.Context) *pb.GetRunResponse {
		resp, err := p.client.GetRun(ctx, chaosAuth(&pb.GetRunRequest{RunId: id}, p.token))
		if err != nil {
			t.Fatal(err)
		}
		return resp.Msg
	}
	var answer *pb.AnswerInteractionRequest
	var receipt *pb.CommandResult
	if tc.manual || tc.timeout {
		request := readHostRequest(t, ctx, p, start)
		requestID = request.GetControlEvent().GetInteraction().GetRequestId()
		requestSeq = request.GetSeq()
		first := get(ctx)
		if first.GetState() != pb.RunState_RUN_STATE_WAITING_INTERACTION || len(first.GetPendingInteractions()) != 1 || requestID == "" {
			t.Fatalf("missing pending request: %v", first)
		}
		// Drop the callback client completely. The replacement resumes from a
		// cursor and must observe the original deadline and the same pending ID.
		p.client = newHostClient(t, p)
		replayed := readHostRecords(t, ctx, p, start, requestSeq-1)
		after := get(ctx)
		if len(replayed) == 0 || !proto.Equal(replayed[0], request) || len(after.GetPendingInteractions()) != 1 ||
			!proto.Equal(first.PendingInteractions[0], after.PendingInteractions[0]) ||
			after.PendingInteractions[0].GetRequestId() != requestID || !after.PendingInteractions[0].GetExpiresAt().IsValid() {
			t.Fatalf("pending request changed on reconnect: %v", after.GetPendingInteractions())
		}
		if tc.manual {
			answer = &pb.AnswerInteractionRequest{RunId: id, CommandId: "host-decision", Sender: &pb.ActorRef{Kind: "human", ActorId: "reviewer"},
				Answer: &pb.AnswerInteractionCommand{RequestId: requestID, Approved: tc.approve}}
			if name == "acp" && !tc.approve {
				answer.Answer.SelectedOptions = []string{"deny"}
			}
			receipt = answerHostConcurrently(t, ctx, p, answer)
		}
	}
	waitForChaos(t, "terminal after host interaction", func(ctx context.Context) bool {
		r := get(ctx)
		switch r.State {
		case pb.RunState_RUN_STATE_SUCCEEDED:
			if len(r.PendingInteractions) != 0 || r.InteractionPolicy.GetApprovalMode() != tc.mode {
				t.Fatalf("unexpected terminal projection %v", r)
			}
			return true
		case pb.RunState_RUN_STATE_FAILED, pb.RunState_RUN_STATE_CANCELLED:
			t.Fatalf("terminal failure: %v", r.Failure)
		}
		return false
	})
	p.client = newHostClient(t, p)
	if tc.manual {
		again, err := p.client.AnswerInteraction(ctx, chaosAuth(proto.CloneOf(answer), p.token))
		if err != nil || !proto.Equal(again.Msg.GetResult(), receipt) {
			t.Fatalf("lost original receipt: %v %v", again, err)
		}
	}
	if tc.manual || tc.timeout {
		late, err := p.client.AnswerInteraction(ctx, chaosAuth(&pb.AnswerInteractionRequest{RunId: id, CommandId: "late", Answer: &pb.AnswerInteractionCommand{RequestId: requestID, Approved: true}}, p.token))
		if err != nil || late.Msg.GetResult().GetAccepted() {
			t.Fatalf("late answer %v %v", late, err)
		}
	}
	records := readHostRecords(t, ctx, p, start, 0)
	var requests, resolved int
	var reply string
	for i, r := range records {
		if r.Seq != uint64(i+1) || r.GetStreamId() != start.StreamId {
			t.Fatalf("WAL gap at %d", i)
		}
		if s := r.GetSemanticEvent(); s.GetKind() == pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA {
			reply += s.Text
		}
		e := r.GetControlEvent()
		switch e.GetKind() {
		case hostRequested:
			requests++
		case hostResolved:
			resolved++
			if tc.manual || tc.timeout {
				if e.GetInteraction().GetRequestId() != requestID || r.Seq <= requestSeq {
					t.Fatalf("invalid resolution: %v", e)
				}
				if tc.manual && (e.CommandId != answer.CommandId || !proto.Equal(e.Sender, answer.Sender)) {
					t.Errorf("resolution lost command attribution: %v", e)
				}
				if tc.timeout && (e.GetSender().GetActorId() != "system:interaction-timeout" || e.CommandId == "") {
					t.Errorf("timeout not attributed to watchdog: %v", e)
				}
			}
		}
	}
	if tc.timeout && (name == "acp" || name == "pi") {
		tc.reply = "host-cancelled"
	}
	if reply != tc.reply {
		t.Errorf("peer response %q, want %q", reply, tc.reply)
	}
	if tc.manual || tc.timeout {
		if requests != 1 || resolved != 1 {
			t.Fatalf("WAL requests=%d resolved=%d", requests, resolved)
		}
	} else if requests != 0 || resolved > 1 {
		t.Fatalf("non-interactive run emitted %d requests, %d resolutions", requests, resolved)
	}
}

func newHostClient(t *testing.T, p *chaosProfile) agentdv1connect.DaemonServiceClient {
	t.Helper()
	addr := p.app.Config.ListenAddr
	if runtime.GOOS == "windows" {
		addr = p.address
	}
	c, url, err := localnet.NewHTTPClient(addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.CloseIdleConnections)
	return agentdv1connect.NewDaemonServiceClient(c, url)
}

func readHostRequest(t *testing.T, ctx context.Context, p *chaosProfile, start *pb.StartRunResponse) *pb.RecordEnvelope {
	t.Helper()
	return readHostRequestAfter(t, ctx, p, start, 0)
}

func readHostRequestAfter(t *testing.T, ctx context.Context, p *chaosProfile, start *pb.StartRunResponse, after uint64) *pb.RecordEnvelope {
	t.Helper()
	sub, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := p.client.SubscribeEvents(sub, chaosAuth(&pb.SubscribeEventsRequest{RunId: start.RunId, StreamId: start.StreamId, Follow: true, AfterSeq: after}, p.token))
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	for stream.Receive() {
		r := stream.Msg().GetRecord()
		if r.GetControlEvent().GetKind() == hostRequested {
			cancel()
			return proto.CloneOf(r)
		}
		if r.GetControlEvent().GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL {
			t.Fatalf("terminal before approval: %v", r.GetControlEvent())
		}
	}
	t.Fatalf("request stream closed: %v", stream.Err())
	return nil
}

func readHostRecords(t *testing.T, ctx context.Context, p *chaosProfile, start *pb.StartRunResponse, after uint64) []*pb.RecordEnvelope {
	t.Helper()
	stream, err := p.client.SubscribeEvents(ctx, chaosAuth(&pb.SubscribeEventsRequest{RunId: start.RunId, StreamId: start.StreamId, AfterSeq: after}, p.token))
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	var result []*pb.RecordEnvelope
	for stream.Receive() {
		result = append(result, proto.CloneOf(stream.Msg().GetRecord()))
	}
	if err := stream.Err(); err != nil {
		t.Fatal(err)
	}
	return result
}

func answerHostConcurrently(t *testing.T, ctx context.Context, p *chaosProfile, req *pb.AnswerInteractionRequest) *pb.CommandResult {
	t.Helper()
	var group sync.WaitGroup
	var receipts [4]*pb.CommandResult
	for i := range receipts {
		group.Go(func() {
			r, err := p.client.AnswerInteraction(ctx, chaosAuth(proto.CloneOf(req), p.token))
			if err != nil || !r.Msg.GetResult().GetAccepted() {
				t.Errorf("answer %d: %v %v", i, r, err)
				return
			}
			receipts[i] = r.Msg.GetResult()
		})
	}
	group.Wait()
	for i, r := range receipts {
		if r == nil || !proto.Equal(r, receipts[0]) {
			t.Fatalf("changed command receipt %d", i)
		}
	}
	return receipts[0]
}
