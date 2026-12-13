package releaseupgrade

import (
	"context"
	"crypto/sha256"
	"fmt"
	"slices"
	"testing"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	acp "github.com/coder/acp-go-sdk"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

const crashMode = "wait-for-approval"

// No tool is executed. The peer only reports a context measurement and
// requests a decision, then blocks on the daemon's ACP connection.
func (a *releaseACPAgent) requestApproval(ctx context.Context, id acp.SessionId) error {
	if err := a.connection.SessionUpdate(ctx, acp.SessionNotification{SessionId: id,
		Update: acp.SessionUpdate{UsageUpdate: &acp.SessionUsageUpdate{SessionUpdate: "usage_update", Size: 4096, Used: 1337}},
	}); err != nil {
		return err
	}
	_, err := a.connection.RequestPermission(ctx, acp.RequestPermissionRequest{
		SessionId: id, ToolCall: acp.ToolCallUpdate{ToolCallId: "fixture", Title: acp.PatchSet("Approve fixture?")},
		Options: []acp.PermissionOption{
			{OptionId: "allow", Name: "Allow once", Kind: acp.PermissionOptionKindAllowOnce},
			{OptionId: "deny", Name: "Deny", Kind: acp.PermissionOptionKindRejectOnce},
		},
	})
	return err
}

func TestCrashDuringApproval(t *testing.T) {
	if *candidateBinary == "" {
		t.Skip("requires a packaged candidate")
	}
	checkCrashDuringApproval(t, newReleaseProfile(t, loopbackAddr(t)))
}

func TestDefaultEndpointRecovery(t *testing.T) {
	if *candidateBinary == "" {
		t.Skip("requires a packaged candidate")
	}
	checkCrashDuringApproval(t, newReleaseProfile(t, "auto"))
}

func checkCrashDuringApproval(t *testing.T, p releaseProfile) {
	binary := resolveBinary(t, *candidateBinary)
	build := p.inspectBuild(t, binary, candidateRole)
	// Only the interrupted daemon should launch the blocking ACP fixture.
	crash := p
	crash.env = slices.Clone(p.env)
	for i, v := range crash.env {
		if v == fixtureEnv+"=1" {
			crash.env[i] = fixtureEnv + "=" + crashMode
		}
	}
	first := crash.launch(t, binary, build.Version)
	token := readReleaseLocalToken(t, p.data)
	var started pb.StartRunResponse
	p.readJSON(t, binary, &started, "run", "--watch=false", "--approval", "ask", "--runtime", "release-acp", "--workdir", p.workspace, "wait for decision")
	id := started.GetRunId()
	if id == "" {
		t.Fatal("missing run id")
	}
	var waiting pb.GetRunResponse
	if err := retry(t.Context(), 12*time.Second, func(ctx context.Context) error {
		data, err := p.call(ctx, binary, "--json", "status", id)
		if err != nil {
			return err
		}
		if err := protojson.Unmarshal(data, &waiting); err != nil {
			return err
		}
		if waiting.GetState() != pb.RunState_RUN_STATE_WAITING_INTERACTION || len(waiting.GetPendingInteractions()) != 1 {
			return fmt.Errorf("expected one live approval, got state %s with %d requests", waiting.GetState(), len(waiting.GetPendingInteractions()))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	approval := waiting.GetPendingInteractions()[0]
	if approval.GetRequestId() == "" || approval.GetKind() != "approval" {
		t.Fatal("missing live approval identity")
	}
	before := p.replay(t, binary, id)
	var usage *pb.UsageMetrics
	for _, r := range before {
		if u := r.GetControlEvent().GetUsage(); u != nil {
			usage = u
		}
	}
	if usage.GetContextWindowTokens() != 4096 || usage.GetContextUsedTokens() != 1337 || uint64(len(before)) != waiting.GetLatestSeq() {
		t.Fatal("incomplete pre-crash WAL or missing usage measurement")
	}

	// Terminate this disposable daemon alone, without orderly shutdown.
	if err := first.cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	first.waitForStop(t, true)
	var recovered []*pb.RecordEnvelope
	var recoveredDigest [sha256.Size]byte
	for restart := 1; restart <= 2; restart++ {
		daemon := p.launch(t, binary, build.Version)
		if daemon.machineID != first.machineID || readReleaseLocalToken(t, p.data) != token {
			t.Fatal("restart changed profile identity")
		}
		p.verifyStaleAnswer(t, binary, id, approval.GetRequestId())
		var run pb.GetRunResponse
		p.readJSON(t, binary, &run, "status", id)
		if run.GetState() != pb.RunState_RUN_STATE_UNKNOWN_RECONCILING || run.GetFailure().GetCode() != pb.FailureCode_FAILURE_CODE_RESUME_UNSAFE {
			t.Fatalf("unexpected recovery state %s", run.GetState())
		}
		if !proto.Equal(usage, run.GetUsage()) {
			t.Fatalf("restart %d lost reported usage: got %v, want %v", restart, run.GetUsage(), usage)
		}
		h := run.GetRecoveryHandoff()
		if len(run.GetPendingInteractions()) != 0 || !h.GetPendingInteraction() || h.GetLastSeq() != waiting.GetLatestSeq() ||
			h.GetPreviousState() != waiting.GetState() || h.GetClassification() != pb.RecoveryClassification_RECOVERY_CLASSIFICATION_SIDE_EFFECTS_UNKNOWN {
			t.Fatalf("interrupted approval treated as actionable or safe to replay: %v", h)
		}
		records := p.replay(t, binary, id)
		if len(records) != len(before)+1 || run.GetLatestSeq() != uint64(len(records)) {
			t.Fatalf("restart %d returned %d records after %d", restart, len(records), len(before))
		}
		compareTranscript(t, before, records[:len(before)])
		tail := records[len(before)].GetControlEvent()
		if tail.GetKind() != terminalKind || tail.GetRunState() != run.GetState() || !proto.Equal(tail.GetUsage(), usage) {
			t.Fatal("missing terminal outcome or recorded usage")
		}
		compareTranscript(t, records[len(before):], p.resume(t, binary, waiting.GetStreamId(), waiting.GetLatestSeq()))
		if restart == 1 {
			recovered = records
		} else {
			compareTranscript(t, recovered, records)
			// Exercise StartRun followed by a live stream from the same CLI
			// invocation, including the candidate's default named pipe.
			fresh := p.createRun(t, binary)
			verifyNewRun(t, p.candidateRecords(t, binary, fresh))
		}
		daemon.stop(t)
		digest := p.walDigest(t, records)
		if restart == 1 {
			recoveredDigest = digest
		} else if digest != recoveredDigest {
			t.Fatal("second restart rewrote the recovered WAL")
		}
	}
	t.Logf("candidate %s @ %s: killed while waiting, two restarts, %d original records plus one terminal, context 1337/4096, stale answers rejected, fresh run streamed", build.Version, build.Commit, len(before))
}

func (p releaseProfile) verifyStaleAnswer(t *testing.T, binary, runID, requestID string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	// The CLI generates a new command ID on each restart. Require a typed
	// rejection so a broken transport cannot masquerade as a stale approval.
	data, err := p.call(ctx, binary, "--json", "answer", runID, requestID, "--deny")
	if err == nil {
		t.Fatal("daemon accepted an answer for an interrupted approval")
	}
	var result pb.CommandResult
	if decodeErr := protojson.Unmarshal(data, &result); decodeErr != nil {
		t.Fatalf("missing rejection receipt: %v (%v)", decodeErr, err)
	}
	if result.GetRunId() != runID || result.GetCommandId() == "" || result.GetAccepted() ||
		result.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_NO_ACTIVE_TURN {
		t.Fatalf("unexpected stale answer receipt: %v", &result)
	}
}
