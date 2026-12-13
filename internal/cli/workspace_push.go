package cli

import (
	"errors"
	"fmt"
	"strings"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
	"github.com/spf13/cobra"
)

func (opts runOptions) remoteWorkspace() (*pb.WorkspaceSpec, error) {
	if opts.repoURL == "" || opts.repoCredentialRef != "" && strings.TrimSpace(opts.repoCredentialRef) == "" {
		return nil, errors.New("--repo-credentials-ref requires a repository URL and a nonempty credential reference")
	}
	return &pb.WorkspaceSpec{Mode: pb.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE, RepoUrl: opts.repoURL,
		BaseRef: opts.baseRef, CheckoutBranch: opts.branch, RepoCredentialsRef: opts.repoCredentialRef}, nil
}

func newWorkspacePushCmd(flags *globalFlags) *cobra.Command {
	var req pb.PushRunWorkspaceRequest
	cmd := &cobra.Command{
		Use: "workspace-push <run_id>", Short: "Publish a completed Run's commit to one authorized branch and verify the remote SHA",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if !spi.ValidCommitSHA(req.ExpectedHeadSha) || spi.ValidateRepoWriteRef(req.TargetRef) != nil ||
				strings.TrimSpace(req.RepoCredentialsRef) == "" || strings.HasPrefix(strings.TrimSpace(req.RepoCredentialsRef), "run_cred:") {
				return errors.New("a full commit SHA, refs/heads/ branch and profile credential reference are required")
			}
			client, err := flags.daemonClient()
			if err != nil {
				return err
			}
			req.RunId = args[0]
			res, err := client.PushRunWorkspace(cmd.Context(), connect.NewRequest(&req))
			if err != nil {
				return fmt.Errorf("push run workspace: %w", err)
			}
			if res.Msg.GetRemoteSha() != req.ExpectedHeadSha || res.Msg.GetHeadSha() != req.ExpectedHeadSha || res.Msg.GetTargetRef() != req.TargetRef {
				return spi.ErrRepoPushUnconfirmed
			}
			if flags.jsonOut {
				return writeProtoLine(cmd.OutOrStdout(), res.Msg)
			}
			_, err = fmt.Fprintf(cmd.OutOrStdout(), "%s\t%s\n", res.Msg.GetTargetRef(), res.Msg.GetRemoteSha())
			return err
		},
	}
	f := cmd.Flags()
	f.StringVar(&req.ExpectedHeadSha, "expected-head-sha", "", "full commit SHA observed at Run completion")
	f.StringVar(&req.TargetRef, "target-ref", "", "exact remote branch under refs/heads/")
	f.StringVar(&req.RepoCredentialsRef, "repo-credentials-ref", "", "profile credential reference for publishing")
	for _, flag := range []string{"expected-head-sha", "target-ref", "repo-credentials-ref"} {
		_ = cmd.MarkFlagRequired(flag)
	}
	return cmd
}
