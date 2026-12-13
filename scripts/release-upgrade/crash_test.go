package releaseupgrade

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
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
	binary := resolveBinary(t, *candidateBinary)
	p := newReleaseProfile(t)
	var build buildIdentity
	if err := json.Unmarshal(p.mustCall(t, binary, "--json", "version"), &build); err != nil {
		t.Fatal(err)
	}
	if err := build.validate(buildIdentity{Version: os.Getenv("AGENTD_CANDIDATE_VERSION"), Commit: os.Getenv("AGENTD_CANDIDATE_COMMIT")}); err != nil {
		t.Fatal(err)
	}
	for i, v := range p.env {
		if v == fixtureEnv+"=1" {
			p.env[i] = fixtureEnv + "=" + crashMode
		}
	}
	first := p.launch(t, binary, build.Version)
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
	for restart := 1; restart <= 2; restart++ {
		daemon := p.launch(t, binary, build.Version)
		if daemon.machineID != first.machineID || readReleaseLocalToken(t, p.data) != token {
			t.Fatal("restart changed profile identity")
		}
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
		}
		daemon.stop(t)
		p.walDigest(t, records)
	}
	t.Logf("candidate %s @ %s: killed while waiting, two restarts, %d original records plus one terminal, context 1337/4096, no actionable approval", build.Version, build.Commit, len(before))
}
