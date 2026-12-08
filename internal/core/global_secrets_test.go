package core_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

type secretTestWorkspace struct {
	visibilityWorkspace
	workdir string
}

func (w secretTestWorkspace) Prepare(context.Context, string, *pb.WorkspaceSpec) (spi.PreparedWorkspace, error) {
	return spi.PreparedWorkspace{Path: w.workdir, Driver: w.Name()}, nil
}

type secretFailingDriver struct {
	fakeDriver
	message string
}

func (*secretFailingDriver) ID() string { return "secret-failing" }
func (d *secretFailingDriver) OpenSession(context.Context, spi.OpenRequest) (spi.RuntimeSession, error) {
	return nil, errors.New(d.message)
}

func TestKernelGlobalSecretsScrubOutputErrorsAndDiffs(t *testing.T) {
	ctx := t.Context()
	const first = "Q7"
	const next = "  new-plugin-secret  "
	sessions := make(chan *hybridSession, 1)
	driver := &hybridDriver{open: func(_ spi.OpenRequest, session *hybridSession) {
		session.events <- semantic(text, first)
		sessions <- session
	}}
	k, _ := hybridFixture(t, driver, nil)
	k.ReplaceGlobalSecrets(first, first, "")
	w := secretTestWorkspace{visibilityWorkspace: visibilityWorkspace{
		hybridWorkspace: hybridWorkspace{mode: dir}, patch: first + next,
	}, workdir: t.TempDir()}
	k.Workspaces().MustRegister(w)
	started, err := k.StartRun(ctx, &pb.RunSpec{
		RunId: "redaction", RuntimeId: driver.ID(), Workspace: &pb.WorkspaceSpec{Mode: dir, PluginDriver: w.Name()},
	}, 0)
	if err != nil {
		t.Fatal(err)
	}
	var session *hybridSession
	select {
	case session = <-sessions:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	waitForAssistantText(t, k, started.GetStreamId(), "[REDACTED]")
	k.RegisterGlobalSecrets(next)
	k.ReplaceGlobalSecrets(next)
	session.events <- semantic(text, first+next)
	waitForAssistantText(t, k, started.GetStreamId(), "[REDACTED][REDACTED]")

	diff, err := k.GetRunDiff(ctx, &pb.GetRunDiffRequest{RunId: "redaction", IncludePatch: true})
	if err != nil || diff.GetPatch() != "[REDACTED][REDACTED]" || len(diff.GetFiles()) != 1 || diff.GetFiles()[0].GetPath() != diff.GetPatch() {
		t.Fatalf("diff redaction failed: %v", err)
	}
	failing := &secretFailingDriver{message: first + next}
	k.Runtimes().MustRegister(failing)
	_, err = k.StartRun(ctx, &pb.RunSpec{RuntimeId: failing.ID()}, 0)
	if err == nil || !strings.Contains(err.Error(), first+"[REDACTED]") || strings.Contains(err.Error(), next) {
		t.Fatal("startup error did not use the replacement secret set")
	}
}
