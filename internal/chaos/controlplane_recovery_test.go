package chaos_test

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"agentd.dev/agentd/internal/procgroup"
	v1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
)

const (
	crashMachine  = "crash-node"
	crashFinished = "run-finished-before-kill"
	crashInflight = "run-inflight-at-kill"
)

func TestChaos4SIGKILLCrashRecovery(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "state.db")
	uploads := newChaosUploads(t)
	var dispatched, recovering, holdWAL atomic.Bool
	restartClaim := make(chan *v1.ClaimRunsRequest, 1)
	reports := make(chan *v1.CompleteRunRequest, 4)
	plane := &chaosPlane{pollOnly: true, leaseTTL: 120}
	plane.claim = func(_ context.Context, req *v1.ClaimRunsRequest) (*v1.ClaimRunsResponse, error) {
		if recovering.Load() {
			select {
			case restartClaim <- req:
			default:
			}
		} else if dispatched.CompareAndSwap(false, true) {
			return &v1.ClaimRunsResponse{Runs: []*v1.ClaimedRun{
				chaosAssignment(crashFinished, 1), chaosAssignment(crashInflight, 1),
			}}, nil
		}
		return &v1.ClaimRunsResponse{}, nil
	}
	plane.push = func(req *v1.PushEventsRequest) *v1.PushEventsResponse {
		if req.GetMachineId() != crashMachine || req.GetLeaseEpoch() != 1 {
			t.Errorf("unexpected WAL upload identity: %v", req)
		}
		return uploads.push(req)
	}
	plane.complete = func(req *v1.CompleteRunRequest) *v1.CompleteRunResponse {
		stream := crashMachine + "-" + req.GetRunId()
		count, tail := uploads.tail(stream)
		if count != 6 || tail.GetControlEvent().GetKind() != v1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL ||
			tail.GetControlEvent().GetRunState() != req.GetTerminalState() {
			t.Errorf("completion for %s before terminal WAL: count=%d tail=%v report=%v", stream, count, tail, req)
		}
		reports <- req
		return &v1.CompleteRunResponse{Accepted: true}
	}
	endpoint := serveChaosPlane(t, plane, false, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case agentdv1connect.ControlPlaneServiceCompleteRunProcedure:
				if !recovering.Load() {
					http.Error(w, "temporarily refusing terminal reports", http.StatusServiceUnavailable)
					return
				}
			case agentdv1connect.ControlPlaneServicePushEventsProcedure:
				if holdWAL.Load() {
					http.Error(w, "temporarily refusing more WAL", http.StatusServiceUnavailable)
					return
				}
			}
			next.ServeHTTP(w, r)
		})
	})

	before := startChaosDaemon(t, endpoint, path)
	db := inspectChaosDB(t, path)
	waitForChaos(t, "successful terminal pending after HTTP 503 and in-flight WAL acknowledged", func(ctx context.Context) bool {
		var lastError string
		err := db.QueryRowContext(ctx, "SELECT last_error FROM terminal_outbox WHERE run_id = ? AND status = 'pending'", crashFinished).Scan(&lastError)
		return err == nil && lastError == "HTTP 503 (unavailable)" && chaosCrashCursor(ctx, db, crashInflight, 3, 3)
	})
	if count, tail := uploads.tail(crashMachine + "-" + crashFinished); count != 6 ||
		tail.GetControlEvent().GetRunState() != v1.RunState_RUN_STATE_SUCCEEDED {
		t.Fatalf("pre-crash successful WAL: count %d, tail %v", count, tail)
	}
	if count, _ := uploads.tail(crashMachine + "-" + crashInflight); count != 3 {
		t.Fatalf("pre-crash in-flight WAL received %d records, want 3", count)
	}
	holdWAL.Store(true)
	if _, err := fmt.Fprintln(before.stdin, "buffer"); err != nil {
		t.Fatal(err)
	}
	waitForChaos(t, "in-flight WAL persisted beyond the acknowledged prefix", func(ctx context.Context) bool {
		var state string
		err := db.QueryRowContext(ctx, "SELECT state FROM runs WHERE run_id = ?", crashInflight).Scan(&state)
		return err == nil && state == "running" && chaosCrashCursor(ctx, db, crashInflight, 5, 3)
	})

	// Kill the actual daemon process without closing SQLite or draining its
	// kernel. Process.Kill is SIGKILL on Unix and TerminateProcess on Windows.
	if err := before.cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	var killed *exec.ExitError
	if err := before.wait(t); !errors.As(err, &killed) {
		t.Fatalf("expected abrupt process exit, got %v", err)
	}

	recovering.Store(true)
	holdWAL.Store(false)
	after := startChaosDaemon(t, endpoint, path)
	claim := awaitChaos(t, restartClaim, "first claim after restarting the same state.db")
	if claim.GetMachineId() != crashMachine || len(claim.GetHeldRunIds()) != 0 {
		t.Fatalf("restarted daemon reported ghost leases: %v", claim)
	}

	recovered := make(map[string]*v1.CompleteRunRequest, 2)
	for range 2 {
		report := awaitChaos(t, reports, "redelivered terminal report")
		if report.GetMachineId() != crashMachine || report.GetLeaseEpoch() != 1 {
			t.Fatalf("unexpected recovered report identity: %v", report)
		}
		recovered[report.GetRunId()] = report
	}
	if finished := recovered[crashFinished]; finished.GetTerminalState() != v1.RunState_RUN_STATE_SUCCEEDED {
		t.Fatalf("prior successful terminal was not redelivered: %v", finished)
	}
	inflight := recovered[crashInflight]
	if inflight.GetTerminalState() != v1.RunState_RUN_STATE_UNKNOWN_RECONCILING ||
		inflight.GetCleanupState() != v1.CleanupState_CLEANUP_STATE_UNKNOWN ||
		inflight.GetFailure().GetCode() != v1.FailureCode_FAILURE_CODE_RESUME_UNSAFE {
		t.Fatalf("unsafe in-flight run reconciliation: %v", inflight)
	}
	_, tail := uploads.tail(crashMachine + "-" + crashInflight)
	if tail.GetControlEvent().GetCleanupState() != v1.CleanupState_CLEANUP_STATE_UNKNOWN ||
		tail.GetControlEvent().GetFailure().GetCode() != v1.FailureCode_FAILURE_CODE_RESUME_UNSAFE {
		t.Fatalf("wrong reconciliation WAL terminal: %v", tail)
	}
	waitForChaos(t, "acknowledged outbox and full WAL for both runs", func(ctx context.Context) bool {
		return outboxHasStatus(ctx, db, crashFinished, "acked") && outboxHasStatus(ctx, db, crashInflight, "acked") &&
			chaosCrashCursor(ctx, db, crashFinished, 6, 6) && chaosCrashCursor(ctx, db, crashInflight, 6, 6)
	})
	var state string
	if err := db.QueryRowContext(t.Context(), "SELECT state FROM runs WHERE run_id = ?", crashInflight).Scan(&state); err != nil || state != "unknown_reconciling" {
		t.Fatalf("persisted reconciliation state: %q, %v", state, err)
	}
	if err := after.stdin.Close(); err != nil {
		t.Fatal(err)
	}
	if err := after.wait(t); err != nil {
		t.Fatalf("restarted daemon did not shut down cleanly: %v\n%s", err, after.output.String())
	}
}

func chaosCrashCursor(ctx context.Context, db *sql.DB, runID string, wantLatest, wantAcked int) bool {
	var latest, acked int
	err := db.QueryRowContext(ctx, "SELECT latest_seq, acked_seq FROM event_streams WHERE stream_id = ?", crashMachine+"-"+runID).Scan(&latest, &acked)
	return err == nil && latest == wantLatest && acked == wantAcked
}

type chaosDaemon struct {
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	output bytes.Buffer
	done   chan error
	waited bool
}

func startChaosDaemon(t *testing.T, endpoint, dbPath string) *chaosDaemon {
	t.Helper()
	child := &chaosDaemon{done: make(chan error, 1)}
	child.cmd = exec.Command(os.Args[0], "-test.run=^TestChaosSIGKILLDaemonHelper$")
	child.cmd.Env = append(os.Environ(),
		"AGENTD_CHAOS_DAEMON_HELPER=1",
		"AGENTD_CHAOS_DAEMON_ENDPOINT="+endpoint,
		"AGENTD_CHAOS_DAEMON_DB="+dbPath,
	)
	child.cmd.Stdout, child.cmd.Stderr = &child.output, &child.output
	child.cmd.WaitDelay = 2 * time.Second
	procgroup.Configure(child.cmd)
	stdin, err := child.cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	child.stdin = stdin
	if err := child.cmd.Start(); err != nil {
		_ = stdin.Close()
		t.Fatal(err)
	}
	assignErr := procgroup.Assign(child.cmd)
	go func() { child.done <- child.cmd.Wait() }()
	t.Cleanup(func() {
		defer procgroup.Release(child.cmd)
		if !child.waited {
			_ = procgroup.Terminate(child.cmd, 0)
			select {
			case <-child.done:
			case <-time.After(5 * time.Second):
				t.Error("daemon subprocess did not exit")
				return
			}
		}
		if t.Failed() {
			t.Logf("daemon subprocess output:\n%s", child.output.String())
		}
	})
	if assignErr != nil {
		t.Fatal(assignErr)
	}
	return child
}

func (d *chaosDaemon) wait(t *testing.T) error {
	t.Helper()
	err := awaitChaos(t, d.done, "daemon subprocess exit")
	d.waited = true
	return err
}

func TestChaosSIGKILLDaemonHelper(t *testing.T) {
	if os.Getenv("AGENTD_CHAOS_DAEMON_HELPER") != "1" {
		return
	}
	node := openChaosNode(t, os.Getenv("AGENTD_CHAOS_DAEMON_DB"), crashMachine, func(session *chaosSession) {
		if session.id == crashFinished {
			session.emit(1, 4)
			session.succeed()
		} else {
			session.emit(1, 3)
		}
	})
	if _, err := node.kernel.ReconcileInterruptedRuns(t.Context()); err != nil {
		t.Fatal(err)
	}
	node.connect(t, os.Getenv("AGENTD_CHAOS_DAEMON_ENDPOINT"))
	input := bufio.NewScanner(os.Stdin)
	for input.Scan() {
		if input.Text() != "buffer" {
			t.Fatalf("unknown runtime control: %q", input.Text())
		}
		for {
			session := awaitChaos(t, node.driver.opened, "in-flight runtime for buffering")
			if session.id == crashInflight {
				session.emit(4, 5)
				break
			}
		}
	}
	if err := input.Err(); err != nil {
		t.Fatal(err)
	}
}
