package core

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

type preparationDriver struct {
	spi.RuntimeDriver
	id                       string
	gate                     chan struct{}
	count, discarded, opened atomic.Int32
	err                      error
}

func (d *preparationDriver) ID() string                       { return d.id }
func (d *preparationDriver) Source() string                   { return "builtin" }
func (d *preparationDriver) SupportsProcessPreparation() bool { return true }
func (d *preparationDriver) PrepareProcess(ctx context.Context, _ string) (spi.PreparedProcess, error) {
	d.count.Add(1)
	if d.gate != nil {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-d.gate:
		}
	}
	return &processFixture{driver: d}, nil
}

type processFixture struct {
	spi.RuntimeSession
	driver *preparationDriver
}

func (p *processFixture) Discard() { p.driver.discarded.Add(1) }
func (p *processFixture) OpenSession(context.Context, spi.OpenRequest) (spi.RuntimeSession, error) {
	p.driver.opened.Add(1)
	if p.driver.err != nil {
		return nil, p.driver.err
	}
	return p, nil
}

func testPreparedRequest() spi.OpenRequest {
	return spi.OpenRequest{Spec: &pb.RunSpec{RuntimeId: "one", CollaborationMode: localOnly, UserQuestionsMode: "host",
		Workspace: &pb.WorkspaceSpec{Mode: pb.WorkspaceMode_WORKSPACE_MODE_EPHEMERAL}}, ResolvedWorkdir: "isolated"}
}

func TestPreparedProcessSingleTransfer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := &preparationDriver{id: "one", gate: make(chan struct{})}
		reg := spi.NewRuntimeRegistry()
		reg.MustRegister(d)
		k := NewKernel(reg, nil, nil, nil)
		ctx := WithPreparedProcess(t.Context())
		if !k.PrepareRuntime(ctx, d.id) || !k.PrepareRuntime(ctx, d.id) {
			t.Fatal("prepare rejected")
		}
		synctest.Wait()
		if d.count.Load() != 1 || k.ActiveRunCount() != 0 {
			t.Fatal("duplicate process or premature run")
		}
		req := testPreparedRequest()
		for _, try := range []struct {
			ctx    context.Context
			driver *preparationDriver
			origin pb.RunOrigin
		}{
			{ctx, d, originRemote}, {t.Context(), d, originLocal}, {ctx, &preparationDriver{id: d.id}, originLocal},
		} {
			if s, err := k.openPrepared(try.ctx, try.driver, req, try.origin); err != nil || s != nil {
				t.Fatal("unrelated launch consumed process")
			}
		}
		aborted, cancel := context.WithCancel(ctx)
		cancel()
		if _, err := k.openPrepared(aborted, d, req, originLocal); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		results := make(chan bool, 2)
		for range 2 {
			go func() { s, err := k.openPrepared(ctx, d, req, originLocal); results <- s != nil && err == nil }()
		}
		synctest.Wait()
		close(d.gate)
		if <-results == <-results || d.opened.Load() != 1 || d.discarded.Load() != 0 {
			t.Fatal("expected exactly one handoff")
		}
		if err := k.Shutdown(ctx); err != nil {
			t.Fatal(err)
		}
		if k.PrepareRuntime(ctx, d.id) {
			t.Fatal("accepted after shutdown")
		}
	})
}

func TestPreparedProcessExpiryShutdownAndLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg := spi.NewRuntimeRegistry()
		k := NewKernel(reg, nil, nil, nil)
		ctx := t.Context()
		a, b, c := &preparationDriver{id: "one"}, &preparationDriver{id: "two"}, &preparationDriver{id: "three", gate: make(chan struct{})}
		for _, d := range []*preparationDriver{a, b, c} {
			reg.MustRegister(d)
		}
		if !k.PrepareRuntime(ctx, a.id) || !k.PrepareRuntime(ctx, b.id) || k.PrepareRuntime(ctx, c.id) {
			t.Fatal("pool limit")
		}
		synctest.Wait()
		time.Sleep(preparedIdle - 10*time.Second)
		if !k.PrepareRuntime(ctx, a.id) {
			t.Fatal("active editing should extend the same preparation")
		}
		synctest.Wait()
		time.Sleep(11 * time.Second)
		synctest.Wait()
		if a.discarded.Load() != 0 || a.count.Load() != 1 || b.discarded.Load() != 1 {
			t.Fatal("did not renew just the active preparation")
		}
		time.Sleep(preparedIdle)
		synctest.Wait()
		if a.discarded.Load() != 1 || b.discarded.Load() != 1 {
			t.Fatal("not expired")
		}
		k.PrepareRuntime(ctx, b.id)
		k.PrepareRuntime(ctx, c.id)
		synctest.Wait()
		if err := k.Shutdown(ctx); err != nil {
			t.Fatal(err)
		}
		if b.discarded.Load() != 2 || c.count.Load() != 1 || len(k.preparing) != 0 {
			t.Fatal("pending startup or idle process survived")
		}
	})
}

func TestPreparedProcessFailuresAndIsolation(t *testing.T) {
	for _, mutate := range []func(*pb.RunSpec){
		func(s *pb.RunSpec) { s.NativeSessionHandle = "resume" },
		func(s *pb.RunSpec) { s.ForkSession = true },
		func(s *pb.RunSpec) { s.Workspace.EnvVars = map[string]string{"A": "B"} },
		func(s *pb.RunSpec) { s.Workspace.Mode = localDir },
		func(s *pb.RunSpec) { s.Workspace.RestoreSnapshotId = "restore" },
		func(s *pb.RunSpec) { s.CollaborationMode = shared },
		func(s *pb.RunSpec) { s.RunCredentials = map[string]string{"key": "value"} },
		func(s *pb.RunSpec) { s.ModelProvider = &pb.ModelProviderConfig{} },
		func(s *pb.RunSpec) { s.McpServers = []*pb.McpServerSpec{{Name: "extra"}} },
		func(s *pb.RunSpec) { s.UserConfigurationMode = "exclude" },
		func(s *pb.RunSpec) { s.UserQuestionsMode = "unattended" },
		func(s *pb.RunSpec) { s.CloseAfterTurn = true },
	} {
		r := testPreparedRequest()
		mutate(r.Spec)
		if canPrepareRun(r) {
			t.Fatalf("unsafe configuration %v", r.Spec)
		}
	}
	for _, fail := range []error{spi.ErrWarmUnavailable, errors.New("ambiguous startup")} {
		d := &preparationDriver{id: "one", err: fail}
		reg := spi.NewRuntimeRegistry()
		reg.MustRegister(d)
		k := NewKernel(reg, nil, nil, nil)
		ctx := WithPreparedProcess(t.Context())
		k.PrepareRuntime(ctx, d.id)
		_, err := k.openPrepared(ctx, d, testPreparedRequest(), originLocal)
		if (err == nil) != (fail == spi.ErrWarmUnavailable) || d.discarded.Load() != 1 {
			t.Fatalf("wrong fallback: %v", err)
		}
		if err := k.Shutdown(ctx); err != nil {
			t.Fatal(err)
		}
	}
}

func TestPreparedProcessStalledInitializationDoesNotHoldSend(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := &preparationDriver{id: "one", gate: make(chan struct{})}
		reg := spi.NewRuntimeRegistry()
		reg.MustRegister(d)
		k := NewKernel(reg, nil, nil, nil)
		ctx := WithPreparedProcess(t.Context())
		k.PrepareRuntime(ctx, d.id)
		start := time.Now()
		s, err := k.openPrepared(ctx, d, testPreparedRequest(), originLocal)
		if s != nil || err != nil || time.Since(start) != preparationJoinLimit {
			t.Fatalf("expected bounded cold fallback: %v after %v", err, time.Since(start))
		}
		synctest.Wait()
		if len(k.preparing) != 0 || d.opened.Load() != 0 {
			t.Fatal("stalled process still pending or opened a session")
		}
		if err := k.Shutdown(ctx); err != nil {
			t.Fatal(err)
		}
	})
}
