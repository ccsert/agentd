package chaos_test

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"agentd.dev/agentd/internal/procgroup"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

const (
	chaosTreeHelperEnv = "AGENTD_CHAOS_TREE_HELPER"
	chaosTreeGrace     = 2 * time.Second
)

func TestChaos6DescendantProcessTreeReaping(t *testing.T) {
	for _, tc := range []struct {
		name  string
		force bool
	}{{"graceful", false}, {"force", true}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			reap := chaosTreeReaper(t)
			var session *chaosTreeSession
			driver := isolationDriver{id: "chaos-tree", open: func(context.Context, spi.OpenRequest) (spi.RuntimeSession, error) {
				var err error
				session, err = openChaosTree(reap)
				if err != nil {
					return nil, err
				}
				return session, nil
			}}
			k, st := newIsolationKernel(t, ctx, driver)
			run, err := k.StartRun(ctx, &pb.RunSpec{RuntimeId: driver.id}, 4)
			if err != nil {
				t.Fatal(err)
			}
			wal := isolationWAL{streamID: run.GetStreamId()}
			record := wal.wait(t, ctx, st, "grandchild PID in SQLite WAL", func(rec *pb.RecordEnvelope) bool {
				return strings.HasPrefix(rec.GetSemanticEvent().GetText(), "grandchild:")
			})
			grandchild, err := strconv.Atoi(strings.TrimPrefix(record.GetSemanticEvent().GetText(), "grandchild:"))
			if err != nil || grandchild <= 0 {
				t.Fatalf("invalid grandchild PID in WAL: %v", record)
			}
			if record.GetRunId() != run.GetRunId() || record.GetStreamId() != run.GetStreamId() || record.GetSeq() == 0 {
				t.Fatalf("invalid WAL ownership for grandchild PID: %v", record)
			}
			pids := []int{session.cmd.Process.Pid, grandchild}
			for _, pid := range pids {
				if alive, err := chaosProcessAlive(pid); err != nil || !alive {
					t.Fatalf("process %d must be alive before CancelRun: alive=%t, err=%v", pid, alive, err)
				}
			}

			cleanupCtx, stop := context.WithTimeout(ctx, chaosTreeGrace+time.Second)
			defer stop()
			receipt, err := k.CancelRun(cleanupCtx, run.GetRunId(), "cmd-cancel-tree", "chaos cancel", tc.force)
			if err != nil || !receipt.GetAccepted() {
				t.Fatalf("cancel process tree: %v, %v", receipt, err)
			}
			for _, pid := range pids {
				awaitIsolationCondition(t, cleanupCtx, fmt.Sprintf("PID %d to exit", pid), func() bool {
					alive, err := chaosProcessAlive(pid)
					if err != nil {
						t.Fatalf("probe process %d: %v", pid, err)
					}
					return !alive
				})
			}
			if gotForce := <-session.closedWithForce; gotForce != tc.force || session.aborted == tc.force {
				t.Fatalf("cancel routing: force=%t, abort=%t, requested force=%t", gotForce, session.aborted, tc.force)
			}

			const wantState = pb.RunState_RUN_STATE_CANCELLED
			const wantCleanup = pb.CleanupState_CLEANUP_STATE_CONFIRMED
			state, err := k.GetRun(ctx, run.GetRunId())
			if err != nil || state.GetState() != wantState || state.GetCleanupState() != wantCleanup {
				t.Fatalf("persisted cancelled run: %v, %v", state, err)
			}
			pending, err := st.ListPendingTerminals(ctx, 16)
			if err != nil || len(pending) != 1 {
				t.Fatalf("pending terminal reports: %v, %v", pending, err)
			}
			report := pending[0]
			if report.GetRunId() != run.GetRunId() || report.GetLeaseEpoch() != 4 ||
				report.GetTerminalState() != wantState || report.GetCleanupState() != wantCleanup {
				t.Fatalf("wrong terminal outbox report: %v", report)
			}
		})
	}
}

type chaosTreeSession struct {
	isolationSession
	cmd             *exec.Cmd
	done            <-chan struct{}
	closedWithForce chan bool
	aborted         bool // Kernel serializes Abort and Close. The test reads after Close signals.
}

func openChaosTree(reap func(int)) (*chaosTreeSession, error) {
	cmd := exec.Command(os.Args[0], "-test.run=^TestChaosParentAgentHelper$")
	cmd.Env = append(os.Environ(), chaosTreeHelperEnv+"=parent")
	cmd.Stderr = os.Stderr
	procgroup.Configure(cmd)
	gate, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	defer gate.Close()
	stdout, childOut, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	cmd.Stdout = childOut
	err = cmd.Start()
	_ = childOut.Close()
	if err != nil {
		_ = stdout.Close()
		return nil, err
	}
	if err := procgroup.Assign(cmd); err != nil {
		_ = stdout.Close()
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		return nil, err
	}

	records := make(chan *pb.RecordEnvelope, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer close(records)
		var pid int
		if _, err := fmt.Fscanln(bufio.NewReader(stdout), &pid); err == nil && pid > 0 {
			reap(pid)
			records <- isolationText("grandchild:" + strconv.Itoa(pid))
		}
		_ = stdout.Close()
		_ = cmd.Wait()
	}()
	session := &chaosTreeSession{
		isolationSession: isolationSession{events: records},
		cmd:              cmd, done: done, closedWithForce: make(chan bool, 1),
	}
	// Inherit the group or job only after the workload leader is assigned.
	if _, err := gate.Write([]byte{1}); err != nil {
		ctx, cancel := context.WithTimeout(context.Background(), chaosTreeGrace)
		defer cancel()
		session.Close(ctx, true)
		return nil, err
	}
	return session, nil
}

func (s *chaosTreeSession) Abort(context.Context, string) error {
	s.aborted = true
	return nil
}

func (s *chaosTreeSession) Close(ctx context.Context, force bool) pb.CleanupState {
	grace := chaosTreeGrace
	if force {
		grace = 0
	}
	state := procgroup.Terminate(s.cmd, grace)
	s.closedWithForce <- force
	select {
	case <-s.done:
		return procgroup.ConfirmAfterWait(s.cmd, state)
	case <-ctx.Done():
		return pb.CleanupState_CLEANUP_STATE_TIMEOUT
	}
}

func TestChaosParentAgentHelper(t *testing.T) {
	if os.Getenv(chaosTreeHelperEnv) != "parent" {
		return
	}
	if _, err := io.ReadFull(os.Stdin, make([]byte, 1)); err != nil {
		t.Fatal(err)
	}
	// The grandchild must inherit the parent's group rather than start a new one.
	cmd := exec.Command(os.Args[0], "-test.run=^TestChaosGrandchildSleeperHelper$")
	cmd.Env = append(os.Environ(), chaosTreeHelperEnv+"=grandchild")
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	fmt.Println(cmd.Process.Pid)
	_ = cmd.Wait()
	os.Exit(0)
}

func TestChaosGrandchildSleeperHelper(t *testing.T) {
	if os.Getenv(chaosTreeHelperEnv) == "grandchild" {
		timer := time.NewTimer(60 * time.Second)
		<-timer.C
		os.Exit(0)
	}
}
