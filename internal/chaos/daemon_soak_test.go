//go:build darwin || linux

package chaos_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"agentd.dev/agentd/internal/localnet"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"
)

// Launch the production daemon with only a synthetic ACP peer in a private
// profile. Every wave uses fresh clients but retains the same daemon and WAL.
func TestDaemonTaskSoak(t *testing.T) {
	bin := os.Getenv("AGENTD_TEST_SOAK_BINARY")
	if bin == "" {
		t.Skip("run make test-daemon-soak to exercise a built daemon")
	}
	if !filepath.IsAbs(bin) {
		t.Fatal("expected an absolute daemon path")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	root := chaosProfileTempDir(t)
	dir := filepath.Join(root, ".agentd", "runtimes.d")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	manifest := fmt.Sprintf(`apiVersion: agentd.dev/v1
kind: RuntimeManifest
metadata:
  id: soak-acp
  displayName: Local test peer
spec:
  protocolFamily: acp
  executable: %q
  args: ["--acp"]
  envAllowlist: ["AGENTD_TEST_HOST_PEER", "GORACE"]
`, exe)
	if err := os.WriteFile(filepath.Join(dir, "peer.yaml"), []byte(manifest), 0600); err != nil {
		t.Fatal(err)
	}
	d := startLoadedDaemon(t, ctx, bin, root, "tasks", "none", pb.ProbeLevel_PROBE_LEVEL_UNSPECIFIED, "AGENTD_TEST_HOST_PEER=acp", "GORACE=atexit_sleep_ms=0")
	const waves = 30
	var times []time.Duration
	var baseline int
	for wave := 1; wave <= waves; wave++ {
		start := time.Now()
		if !t.Run(fmt.Sprintf("wave-%02d", wave), func(t *testing.T) { d.taskWave(t, ctx, wave) }) {
			return
		}
		times = append(times, time.Since(start))
		if wave == 1 || wave%5 == 0 {
			time.Sleep(150 * time.Millisecond)
			n := openDescriptorCount(t, ctx, d.cmd.Process.Pid)
			if wave == 1 {
				baseline = n
			}
			t.Logf("wave=%d idle_fds=%d", wave, n)
			if n > baseline+8 {
				t.Fatalf("idle descriptors increased from %d to %d", baseline, n)
			}
		}
	}
	slices.Sort(times)
	t.Logf("waves=%d tasks=%d concurrent=4 wave_p95=%v", waves, 4*waves, times[(waves*95+99)/100-1])
}

func (d *loadedDaemon) taskClient(t *testing.T) (*chaosProfile, func()) {
	t.Helper()
	c, base, err := localnet.NewHTTPClient(d.cfg.DefaultLocalSocketAddr())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.CloseIdleConnections)
	return &chaosProfile{client: agentdv1connect.NewDaemonServiceClient(c, base), token: d.token}, c.CloseIdleConnections
}

func (d *loadedDaemon) taskWave(t *testing.T, ctx context.Context, wave int) {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	p, disconnect := d.taskClient(t)
	var runs [4]*pb.StartRunResponse
	start, work := errgroup.WithContext(ctx)
	for i := range runs {
		dir := t.TempDir()
		start.Go(func() error {
			mode := "ask"
			if i == 3 {
				mode = "auto"
			}
			id := fmt.Sprintf("wave-%d-run-%d", wave, i)
			spec := &pb.RunSpec{SessionId: id, RuntimeId: "soak-acp", Prompt: "read sample", CloseAfterTurn: true, ApprovalMode: mode, InteractionTimeoutSeconds: 15,
				Workspace: &pb.WorkspaceSpec{Mode: pb.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR, LocalPath: dir}}
			r, err := p.client.StartRun(work, chaosAuth(&pb.StartRunRequest{Spec: spec, IdempotencyKey: id}, p.token))
			if err != nil {
				return err
			}
			if r.Msg.GetSessionId() != id || r.Msg.GetRunId() == "" || r.Msg.GetStreamId() == "" {
				return fmt.Errorf("unexpected run identity for %s", id)
			}
			runs[i] = r.Msg
			return nil
		})
	}
	if err := start.Wait(); err != nil {
		t.Fatal(err)
	}
	var pending [3]*pb.RecordEnvelope
	for i := range pending {
		pending[i] = readHostRequest(t, ctx, p, runs[i])
	}
	disconnect()
	q, _ := d.taskClient(t)
	for i, req := range pending {
		replay := readHostRecords(t, ctx, q, runs[i], req.Seq-1)
		if len(replay) == 0 || !proto.Equal(req, replay[0]) {
			t.Fatalf("approval changed on reconnect for task %d", i)
		}
	}
	for i := range 2 {
		id := runs[i].RunId
		req := &pb.AnswerInteractionRequest{RunId: id, CommandId: "decision-" + id, Answer: &pb.AnswerInteractionCommand{RequestId: pending[i].GetControlEvent().GetInteraction().GetRequestId(), Approved: i == 0}}
		if i == 1 {
			req.Answer.SelectedOptions = []string{"deny"}
		}
		answerHostConcurrently(t, ctx, q, req)
	}
	id := runs[2].RunId
	stopped, err := q.client.CancelRun(ctx, chaosAuth(&pb.CancelRunRequest{RunId: id, CommandId: "cancel-" + id, ForceKill: true}, q.token))
	if err != nil || !stopped.Msg.GetResult().GetAccepted() {
		t.Fatalf("cancel: %v %v", stopped, err)
	}
	for {
		status, err := q.client.GetStatus(ctx, chaosAuth(&pb.GetStatusRequest{SkipRuntimeProbe: true}, q.token))
		if err != nil {
			t.Fatal(err)
		}
		if status.Msg.GetActiveRunCount() == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	for i, run := range runs {
		state := pb.RunState_RUN_STATE_SUCCEEDED
		if i == 2 {
			state = pb.RunState_RUN_STATE_CANCELLED
		}
		r, err := q.client.GetRun(ctx, chaosAuth(&pb.GetRunRequest{RunId: run.RunId}, q.token))
		if err != nil || r.Msg.GetState() != state || len(r.Msg.GetPendingInteractions()) != 0 {
			t.Fatalf("task %d: %v %v", i, r, err)
		}
		records := readHostRecords(t, ctx, q, run, 0)
		checkTaskWAL(t, run, records, state, i)
	}
}

func checkTaskWAL(t *testing.T, run *pb.StartRunResponse, records []*pb.RecordEnvelope, state pb.RunState, i int) {
	t.Helper()
	var requested, resolved, terminal int
	var text string
	for n, r := range records {
		if r.GetRunId() != run.RunId || r.GetStreamId() != run.StreamId || r.GetSessionId() != run.SessionId || r.GetSeq() != uint64(n+1) {
			t.Fatalf("task %d identity or sequence mismatch at %d", i, n)
		}
		switch e := r.GetControlEvent(); e.GetKind() {
		case hostRequested:
			requested++
		case hostResolved:
			resolved++
		case pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL:
			terminal++
			if n != len(records)-1 || e.GetRunState() != state {
				t.Fatalf("task %d invalid terminal", i)
			}
		}
		if s := r.GetSemanticEvent(); s.GetKind() == pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA {
			text += s.Text
		}
	}
	if terminal != 1 || resolved > 1 || (i < 3 && requested != 1) || (i < 2 && resolved != 1) || (i == 3 && requested != 0) {
		t.Fatalf("task %d requests=%d resolved=%d terminal=%d", i, requested, resolved, terminal)
	}
	want := [4]string{"host-allowed", "host-denied", "", "host-allowed"}
	if text != want[i] {
		t.Fatalf("task %d reply=%q", i, text)
	}
}
