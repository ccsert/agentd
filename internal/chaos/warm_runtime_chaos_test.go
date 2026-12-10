package chaos_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/workspaces/localdir"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

type warmTreeDriver struct{ isolationDriver }

func (*warmTreeDriver) SupportsWarmReuse() bool { return true }

type warmTreeSession struct {
	*chaosTreeSession
	records chan *pb.RecordEnvelope
}

func (s *warmTreeSession) Events() <-chan *pb.RecordEnvelope { return s.records }
func (*warmTreeSession) NativeSessionHandle() string         { return "fixture-native" }
func (s *warmTreeSession) ParkForReuse() bool                { close(s.records); return true }
func (*warmTreeSession) ResumeWarm(context.Context, spi.OpenRequest) error {
	return spi.ErrWarmUnavailable
}

func TestChaosWarmDrainAndShutdownReapProcessTree(t *testing.T) {
	for _, shutdown := range []bool{false, true} {
		t.Run(fmt.Sprintf("shutdown=%t", shutdown), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			reap := chaosTreeReaper(t)
			dir := t.TempDir()
			var tree *warmTreeSession
			var projection string
			d := &warmTreeDriver{isolationDriver{id: "warm-tree", open: func(_ context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
				projection = req.Skills.RootDir
				session, err := openChaosTree(reap)
				if err != nil {
					return nil, err
				}
				tree = &warmTreeSession{chaosTreeSession: session, records: make(chan *pb.RecordEnvelope, 2)}
				tree.records <- <-session.Events()
				tree.records <- &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
					Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, RunState: pb.RunState_RUN_STATE_SUCCEEDED,
				}}}
				return tree, nil
			}}}
			k, st := newIsolationKernel(t, ctx, d)
			k.Workspaces().MustRegister(localdir.New([]string{dir}))
			k.WithStorage(core.StorageConfig{ScratchDir: filepath.Join(dir, "scratch")})
			started, err := k.StartRun(ctx, &pb.RunSpec{RunId: "warm-tree-run", RuntimeId: d.id, CloseAfterTurn: true, WarmIdleSeconds: 60,
				Workspace: &pb.WorkspaceSpec{Mode: pb.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR, LocalPath: dir},
				Skills:    []*pb.SkillSpec{{Name: "fixture", Content: "fixture instructions"}},
			}, 4)
			if err != nil {
				t.Fatal(err)
			}
			wal := isolationWAL{streamID: started.GetStreamId()}
			pidRecord := wal.wait(t, ctx, st, "warm process PID", func(rec *pb.RecordEnvelope) bool {
				return strings.HasPrefix(rec.GetSemanticEvent().GetText(), "grandchild:")
			})
			grandchild, err := strconv.Atoi(strings.TrimPrefix(pidRecord.GetSemanticEvent().GetText(), "grandchild:"))
			if err != nil {
				t.Fatal(err)
			}
			wal.wait(t, ctx, st, "warm terminal", func(rec *pb.RecordEnvelope) bool {
				return rec.GetControlEvent().GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL
			})
			reports, err := st.ListPendingTerminals(ctx, 5)
			if err != nil || len(reports) != 1 || reports[0].GetCleanupState() != pb.CleanupState_CLEANUP_STATE_DEFERRED {
				t.Fatalf("expected deferred terminal outbox: %v, %v", reports, err)
			}
			leases, err := k.HeldRunIDs(ctx)
			if err != nil || len(leases) != 0 {
				t.Fatalf("idle process holds a lease: %v, %v", leases, err)
			}
			if info, err := os.Stat(projection); err != nil || !info.IsDir() {
				t.Fatalf("warm skill projection unavailable: %v", err)
			}
			for _, pid := range []int{tree.cmd.Process.Pid, grandchild} {
				if alive, err := chaosProcessAlive(pid); err != nil || !alive {
					t.Fatalf("expected parked process %d, alive=%v: %v", pid, alive, err)
				}
			}
			if shutdown {
				if err := k.Shutdown(ctx); err != nil {
					t.Fatal(err)
				}
			} else {
				k.SetRemoteWarmDrain(true)
			}
			for _, pid := range []int{tree.cmd.Process.Pid, grandchild} {
				awaitIsolationCondition(t, ctx, fmt.Sprintf("parked PID %d to exit", pid), func() bool {
					alive, err := chaosProcessAlive(pid)
					return err == nil && !alive
				})
			}
			if _, err := os.Stat(projection); !os.IsNotExist(err) {
				t.Fatalf("skill projection left after retirement: %v", err)
			}
		})
	}
}
