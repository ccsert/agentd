package core

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

const repositoryBindingKey = "repository_binding"

// PushRunWorkspace uses the Run's recorded ownership and HEAD. Never accept a
// filesystem path or a destination repository from the RPC caller.
func (k *Kernel) PushRunWorkspace(ctx context.Context, req *pb.PushRunWorkspaceRequest) (*pb.PushRunWorkspaceResponse, error) {
	id, ref := req.GetRunId(), req.GetRepoCredentialsRef()
	if strings.TrimSpace(id) == "" || !spi.ValidCommitSHA(req.GetExpectedHeadSha()) || spi.ValidateRepoWriteRef(req.GetTargetRef()) != nil {
		return nil, fmt.Errorf("%w: a run, a full commit SHA and a full branch ref are required", ErrInvalidSessionRequest)
	}
	if strings.TrimSpace(ref) == "" || strings.TrimSpace(ref) != ref || strings.HasPrefix(ref, "run_cred:") {
		return nil, spi.ErrRepoCredentialScope
	}
	// Coordinate with pruning and graceful shutdown, just like preparation.
	ctx, done, err := k.beginStartup(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	lock := k.runLock(id)
	lock.Lock()
	defer lock.Unlock()
	provider, run, meta, err := k.terminalWorkspace(ctx, id)
	if err != nil {
		return nil, err
	}
	summary := meta.WorkspaceSummary
	pusher, canPush := provider.(spi.WorkspacePusher)
	keyer, canLock := provider.(spi.WorkspaceWriteKeyer)
	if !canPush || !canLock {
		return nil, unsupportedSessionOption("workspace provider cannot publish a commit")
	}
	if run.State != pb.RunState_RUN_STATE_SUCCEEDED || run.CleanupState != pb.CleanupState_CLEANUP_STATE_CONFIRMED ||
		!summary.GetManagedWorktree() || summary.GetShadowGit() || summary.GetHeadSha() != req.GetExpectedHeadSha() {
		return nil, spi.ErrRepoPushSource
	}
	key, err := keyer.WriteConflictKey(ctx, &pb.WorkspaceSpec{Mode: provider.Mode(), WorktreePath: run.Workdir, ReuseExistingWorktree: true})
	if err != nil || key == "" {
		return nil, spi.ErrRepoPushSource
	}
	lease := &workspaceLease{kernel: k, owner: mustUUIDv7()}
	if lease.tryAcquire(key) != nil {
		return nil, workspaceBusyError(key)
	}
	defer lease.release()
	record, err := k.store.GetManagedArtifact(ctx, pathArtifactID(artifactWorktree, run.Workdir))
	if err != nil || !record.Managed || record.Kind != artifactWorktree || record.Status != artifactRetained ||
		record.RunID != id || record.SessionID != run.SessionID || record.Driver != provider.Name() ||
		record.Path != run.Workdir || record.Metadata[repositoryBindingKey] == "" {
		return nil, spi.ErrRepoPushSource
	}
	remote, err := pusher.PushWorkspace(ctx, spi.WorkspacePush{
		Workdir: run.Workdir, SessionID: run.SessionID, RepositoryBinding: record.Metadata[repositoryBindingKey],
		HeadSHA: req.GetExpectedHeadSha(), TargetRef: req.GetTargetRef(), CredentialsRef: ref,
	})
	if err != nil {
		// No provider diagnostics, credentials or command output in the RPC.
		for _, safe := range []error{spi.ErrRepoCredentialExpired, spi.ErrRepoCredentialScope, spi.ErrRepoCredentialNotFound,
			spi.ErrRepoPushSource, context.Canceled, context.DeadlineExceeded} {
			if errors.Is(err, safe) {
				return nil, safe
			}
		}
		return nil, spi.ErrRepoPushUnconfirmed
	}
	if remote != req.GetExpectedHeadSha() {
		return nil, spi.ErrRepoPushUnconfirmed
	}
	return &pb.PushRunWorkspaceResponse{HeadSha: req.GetExpectedHeadSha(), RemoteSha: remote, TargetRef: req.GetTargetRef()}, nil
}
