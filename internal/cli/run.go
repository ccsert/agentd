package cli

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/vault"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"github.com/google/uuid"
	"github.com/spf13/cobra"
)

type runOptions struct {
	runExtensionOptions
	localWorktree, shadowGit                             bool
	shadowBaseID, workspaceGroup                         string
	visibility                                           agentdv1.AgentVisibility
	runtime, prompt, model, effort, system, resume       string
	sessionID, runID, inputID, actor, questions          string
	approval                                             string
	warmIdleSeconds                                      int32
	workdir, repoURL, repoCredentialRef, baseRef, branch string
	dockerImage, dockerNetwork, dockerWorkdir            string
	workspacePlugin                                      string
	workspaceOptions                                     []string
	attachments                                          []string
	secrets                                              []string
	autoVaultSecrets                                     bool
	collaboration                                        agentdv1.CollaborationMode
	syncMode                                             agentdv1.LocalSyncMode
}

func (opts *runOptions) bind(cmd *cobra.Command) {
	f := cmd.Flags()
	f.StringVar(&opts.runtime, "runtime", "", "runtime ID")
	f.StringVar(&opts.prompt, "prompt", "", "initial prompt")
	f.StringVar(&opts.model, "model", "", "model ID")
	f.StringVar(&opts.effort, "effort", "", "reasoning effort")
	f.StringVar(&opts.system, "system", "", "system instructions")
	f.StringVar(&opts.resume, "resume", "", "native session handle to resume")
	f.StringVar(&opts.workdir, "workdir", "", "local workspace directory")
	f.StringVar(&opts.actor, "actor", "", "actor ID for input attribution")
	f.StringVar(&opts.approval, "approval", "", "approval mode: auto | ask | auto_safe | unattended")
	f.StringVar(&opts.questions, "user-questions", "unattended", "interaction mode: unattended | host")
	_ = cmd.MarkFlagRequired("runtime")
}

func (opts runOptions) spec() (*agentdv1.RunSpec, error) {
	if strings.TrimSpace(opts.runtime) == "" {
		return nil, fmt.Errorf("--runtime requires a runtime ID")
	}
	if opts.questions != "unattended" && opts.questions != "host" {
		return nil, fmt.Errorf("invalid --user-questions %q (want unattended or host)", opts.questions)
	}
	id := opts.inputID
	if opts.prompt != "" || len(opts.attachments) > 0 {
		var err error
		id, err = idOrNew(id)
		if err != nil {
			return nil, err
		}
	}

	spec := &agentdv1.RunSpec{
		RunId: opts.runID, SessionId: opts.sessionID, InputId: id, RuntimeId: opts.runtime,
		Prompt: opts.prompt, Model: opts.model, ReasoningEffort: opts.effort,
		SystemInstructions: opts.system, NativeSessionHandle: opts.resume,
		Sender: cliActor(opts.actor), UserQuestionsMode: opts.questions, ApprovalMode: opts.approval,
		WorkspaceGroup: opts.workspaceGroup, AgentVisibility: opts.visibility,
		CollaborationMode: opts.collaboration, LocalSyncMode: opts.syncMode,
	}
	parts, err := fileRefParts(opts.attachments)
	if err != nil {
		return nil, err
	}
	spec.InputParts = parts
	workspace, err := opts.workspace()
	if err != nil {
		return nil, err
	}
	spec.Workspace = workspace
	if err := opts.applyWorktreeOptions(spec); err != nil {
		return nil, err
	}
	opts.applySnapshotOptions(spec)
	return spec, nil
}

func fileRefParts(paths []string) ([]*agentdv1.InputPart, error) {
	var parts []*agentdv1.InputPart
	for _, path := range paths {
		if strings.TrimSpace(path) == "" {
			return nil, fmt.Errorf("--attach requires a non-empty path")
		}
		parts = append(parts, &agentdv1.InputPart{
			Kind: "file_ref", Path: path, Label: filepath.Base(path),
		})
	}
	return parts, nil
}

func (opts runOptions) workspace() (*agentdv1.WorkspaceSpec, error) {
	if opts.localWorktree && (opts.repoURL != "" || opts.dockerImage != "" || opts.workspacePlugin != "") {
		return nil, fmt.Errorf("--local-worktree is mutually exclusive with --repo-url, --docker-image, and --workspace-plugin")
	}
	if opts.localWorktree && strings.TrimSpace(opts.workdir) == "" && !opts.reuseWorktree {
		return nil, fmt.Errorf("--local-worktree requires --workdir")
	}
	if opts.shadowGit && !opts.localWorktree {
		return nil, fmt.Errorf("--shadow-git requires --local-worktree")
	}
	if opts.shadowBaseID != "" && !opts.shadowGit {
		return nil, fmt.Errorf("--shadow-base-id requires --shadow-git")
	}
	if (opts.dockerImage != "" && opts.repoURL != "") ||
		(opts.workspacePlugin != "" && (opts.dockerImage != "" || opts.repoURL != "")) {
		return nil, fmt.Errorf("--workspace-plugin, --docker-image, and --repo-url are mutually exclusive")
	}
	if len(opts.workspaceOptions) > 0 && opts.workspacePlugin == "" {
		return nil, fmt.Errorf("--workspace-opt requires --workspace-plugin")
	}
	if opts.dockerImage == "" && (opts.dockerNetwork != "" || opts.dockerWorkdir != "") {
		return nil, fmt.Errorf("--docker-network and --docker-workdir require --docker-image")
	}
	if opts.repoURL == "" && (opts.baseRef != "" || opts.branch != "") {
		return nil, fmt.Errorf("--base-ref and --branch require --repo-url")
	}
	if opts.repoURL != "" || opts.repoCredentialRef != "" {
		return opts.remoteWorkspace()
	}

	var path string
	if opts.workdir != "" {
		var err error
		path, err = filepath.Abs(opts.workdir)
		if err != nil {
			return nil, fmt.Errorf("resolve --workdir: %w", err)
		}
	}
	switch {
	case opts.localWorktree:
		return &agentdv1.WorkspaceSpec{Mode: agentdv1.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE, LocalPath: path, AllowShadowGit: opts.shadowGit, ShadowBaseId: opts.shadowBaseID}, nil
	case opts.workspacePlugin != "":
		options := make(map[string]string, len(opts.workspaceOptions))
		for _, entry := range opts.workspaceOptions {
			key, value, ok := strings.Cut(entry, "=")
			key = strings.TrimSpace(key)
			if !ok || key == "" {
				return nil, fmt.Errorf("invalid --workspace-opt %q (want key=value with a non-blank key)", entry)
			}
			options[key] = value
		}
		return &agentdv1.WorkspaceSpec{
			Mode: agentdv1.WorkspaceMode_WORKSPACE_MODE_PLUGIN, PluginDriver: opts.workspacePlugin,
			PluginOptions: options, LocalPath: path,
		}, nil
	case opts.dockerImage != "":
		return &agentdv1.WorkspaceSpec{
			Mode: agentdv1.WorkspaceMode_WORKSPACE_MODE_DOCKER, LocalPath: path,
			ContainerImage: opts.dockerImage, NetworkMode: opts.dockerNetwork,
			ContainerWorkdir: opts.dockerWorkdir,
		}, nil
	case path != "":
		return &agentdv1.WorkspaceSpec{
			Mode: agentdv1.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR, LocalPath: path,
		}, nil
	default:
		return nil, nil
	}
}

func idOrNew(id string) (string, error) {
	if id != "" {
		return id, nil
	}
	generated, err := uuid.NewV7()
	if err != nil {
		return "", fmt.Errorf("generate UUIDv7: %w", err)
	}
	return generated.String(), nil
}

func cliActor(id string) *agentdv1.ActorRef {
	if id == "" {
		return nil
	}
	return &agentdv1.ActorRef{ActorId: id, DisplayName: id, Kind: "cli"}
}

func newRunCmd(flags *globalFlags) *cobra.Command {
	var opts runOptions
	var watch bool
	var collaboration, syncMode, visibility string
	cmd := &cobra.Command{
		Use:   "run [prompt...]",
		Short: "Start a local run and watch its initial turn",
		PreRunE: func(_ *cobra.Command, _ []string) error {
			if opts.warmIdleSeconds < 0 || opts.warmIdleSeconds > 600 || (opts.warmIdleSeconds > 0 && !opts.closeAfterTurn) {
				return fmt.Errorf("--warm-idle-seconds accepts 0–600 and requires --close-after-turn when positive")
			}
			if opts.closeAfterTurn && !watch {
				return fmt.Errorf("--close-after-turn requires watching the initial turn (remove --watch=false)")
			}
			return nil
		},
		RunE: func(cmd *cobra.Command, args []string) error {
			if len(args) > 0 {
				if cmd.Flags().Changed("prompt") {
					return fmt.Errorf("provide the prompt once, via --prompt or positional arguments")
				}
				opts.prompt = strings.Join(args, " ")
			}
			if (opts.approval == "ask" || opts.approval == "auto_safe") && !cmd.Flags().Changed("user-questions") {
				opts.questions = "host"
			}
			if strings.TrimSpace(opts.prompt) == "" && len(opts.attachments) == 0 {
				if strings.TrimSpace(opts.resume) == "" {
					return fmt.Errorf("a prompt, --attach, or --resume is required")
				}
				if opts.closeAfterTurn {
					return fmt.Errorf("--close-after-turn requires a prompt or --attach")
				}
			}
			run := opts
			var err error
			if cmd.Flags().Changed("collaboration") {
				run.collaboration, err = parseHybridEnum[agentdv1.CollaborationMode]("collaboration", collaboration, collaborationPrefix)
				if err != nil {
					return err
				}
			}
			if cmd.Flags().Changed("sync-mode") {
				run.syncMode, err = parseHybridEnum[agentdv1.LocalSyncMode]("sync-mode", syncMode, syncModePrefix)
				if err != nil {
					return err
				}
			}
			switch visibility {
			case "":
				if cmd.Flags().Changed("visibility") {
					return fmt.Errorf("--visibility requires off, siblings_readonly, or siblings_collaborate")
				}
			case "off":
				run.visibility = agentdv1.AgentVisibility_AGENT_VISIBILITY_OFF
			case "siblings_readonly":
				run.visibility = agentdv1.AgentVisibility_AGENT_VISIBILITY_SIBLINGS_READONLY
			case "siblings_collaborate":
				run.visibility = agentdv1.AgentVisibility_AGENT_VISIBILITY_SIBLINGS_COLLABORATE
			default:
				return fmt.Errorf("invalid --visibility %q (want off, siblings_readonly, or siblings_collaborate)", visibility)
			}
			return runDirect(cmd, flags, run, watch)
		},
	}
	opts.bind(cmd)
	f := cmd.Flags()
	f.StringVar(&opts.sessionID, "session-id", "", "logical session ID")
	f.StringVar(&opts.runID, "run-id", "", "logical run ID")
	f.StringVar(&opts.inputID, "input-id", "", "initial input ID")
	f.StringVar(&opts.workspacePlugin, "workspace-plugin", "", "external workspace driver name")
	f.StringArrayVar(&opts.workspaceOptions, "workspace-opt", nil, "external workspace option key=value (repeatable)")
	f.BoolVar(&opts.localWorktree, "local-worktree", false, "create a Git worktree from --workdir")
	f.BoolVar(&opts.shadowGit, "shadow-git", false, "allow a shadow Git worktree for a non-Git directory")
	f.StringVar(&opts.shadowBaseID, "shadow-base-id", "", "shared shadow Git base snapshot ID")
	f.StringVar(&opts.workspaceGroup, "workspace-group", "", "workspace group for this run")
	f.StringVar(&visibility, "visibility", "", "agent visibility: off | siblings_readonly | siblings_collaborate")
	f.StringVar(&opts.repoCredentialRef, "repo-credentials-ref", "", "read credential reference for a Git worktree")
	f.StringVar(&opts.repoURL, "repo-url", "", "repository URL for a Git worktree")
	f.StringVar(&opts.baseRef, "base-ref", "", "Git worktree base ref")
	f.StringVar(&opts.branch, "branch", "", "Git worktree checkout branch")
	f.StringVar(&opts.dockerImage, "docker-image", "", "container image for isolated in-container runtime execution")
	f.StringVar(&opts.dockerNetwork, "docker-network", "", "container network (defaults to Profile sandbox.default_network, e.g. bridge, none, or custom)")
	f.StringVar(&opts.dockerWorkdir, "docker-workdir", "", "host workdir mount path inside the container (default /workspace)")
	f.StringArrayVar(&opts.attachments, "attach", nil, "attach a file reference (repeatable)")
	f.StringArrayVar(&opts.secrets, "secret", nil, "request a vault secret by name (repeatable)")
	f.BoolVar(&opts.autoVaultSecrets, "auto-vault-secrets", false, "store recognized secrets and replace them with placeholders before sending input")
	f.StringVar(&collaboration, "collaboration", "", "collaboration mode: local_only | shared (defaults to daemon policy)")
	f.StringVar(&syncMode, "sync-mode", "", "local sync mode: off | metadata_usage | full_redacted (defaults to daemon policy)")
	f.Int32Var(&opts.warmIdleSeconds, "warm-idle-seconds", 0, "idle retention in seconds for eligible --close-after-turn sessions")
	f.BoolVar(&watch, "watch", true, "follow events for the initial turn")
	opts.bindRunExtensions(cmd)
	cmd.AddCommand(newRunInspectCmd(flags))
	return cmd
}

func (opts *runOptions) bindRunExtensions(cmd *cobra.Command) {
	f := cmd.Flags()
	f.StringVar(&opts.workdir, "cwd", "", "alias for --workdir")
	f.StringVar(&opts.repoURL, "repo", "", "alias for --repo-url")
	f.StringVar(&opts.worktreePath, "worktree-path", "", "destination or existing path for a Git worktree")
	f.BoolVar(&opts.reuseWorktree, "reuse-worktree", false, "use an existing Git worktree at --worktree-path or --workdir (defaults to the current directory)")
	f.BoolVar(&opts.detachHead, "detach-head", false, "create a Git worktree with detached HEAD")
	f.StringVar(&opts.worktreeCleanup, "worktree-cleanup", "", "worktree cleanup policy: keep (default) | on_success | always")
	f.BoolVar(&opts.deleteBranch, "delete-branch-on-cleanup", false, "remove the managed branch when cleaning up the worktree")
	f.BoolVar(&opts.snapshotBeforeCleanup, "snapshot-before-cleanup", false, "snapshot the workspace before cleanup")
	f.StringVar(&opts.restoreSnapshot, "restore-snapshot", "", "restore this workspace snapshot before starting")
	f.StringVar(&opts.storageDriver, "storage-driver", "", "workspace snapshot storage driver")
	f.BoolVar(&opts.closeAfterTurn, "close-after-turn", false, "gracefully close the run when the initial watched turn finishes")
	f.StringVar(&opts.providerID, "provider-id", "", "model provider ID (defaults to custom with --provider-base-url)")
	f.StringVar(&opts.providerBaseURL, "provider-base-url", "", "model provider base URL")
	f.StringVar(&opts.providerWireAPI, "provider-wire-api", "", "model API: openai_chat | openai_responses | anthropic_messages")
	f.StringVar(&opts.providerKeyEnv, "provider-api-key-env", "", "read the model API key from a local environment variable")
	f.StringVar(&opts.providerKeySecret, "provider-api-key-secret", "", "resolve the model API key from a vault alias")
	f.StringArrayVar(&opts.providerHeaders, "provider-header", nil, "model provider header Key=Value (repeatable)")
	f.StringArrayVar(&opts.skills, "skill", nil, "skill directory, Markdown file, or profile skill name (repeatable)")
	f.StringArrayVar(&opts.mcp, "mcp", nil, "MCP server name=https://host/path, name=stdio:command,arg, or @file.json (repeatable)")
	opts.bindRunReliability(cmd)
	opts.bindRunSandbox(cmd)
	cmd.MarkFlagsMutuallyExclusive("workdir", "cwd")
	cmd.MarkFlagsMutuallyExclusive("repo-url", "repo")
	cmd.MarkFlagsMutuallyExclusive("provider-api-key-env", "provider-api-key-secret")
}

func (opts runOptions) applyRunExtensions(cmd *cobra.Command, flags *globalFlags, spec *agentdv1.RunSpec) error {
	for _, name := range []string{"worktree-path", "worktree-cleanup", "provider-base-url", "provider-wire-api", "provider-api-key-env", "provider-api-key-secret"} {
		if value, _ := cmd.Flags().GetString(name); cmd.Flags().Changed(name) && strings.TrimSpace(value) == "" {
			return fmt.Errorf("--%s requires a non-empty value", name)
		}
	}
	provider, err := opts.modelProvider()
	if err != nil {
		return err
	}
	spec.ModelProvider = provider
	refs := slices.Clone(opts.secrets)
	if opts.providerKeySecret != "" {
		refs = append(refs, opts.providerKeySecret)
	}
	if err := mergeRunVaultSecrets(spec, refs); err != nil {
		return err
	}
	spec.McpServers, err = parseMCPOptions(opts.mcp)
	if err != nil {
		return err
	}
	if len(opts.skills) > 0 {
		cfg, err := config.Load(flags.profile, flags.configPath)
		if err != nil {
			return err
		}
		spec.Skills, err = resolveSkills(opts.skills, cfg.SkillsDir)
		if err != nil {
			return err
		}
	}
	if err := opts.applyRunSandbox(spec); err != nil {
		return err
	}
	return opts.applyRunReliability(cmd, spec)
}

func runDirect(cmd *cobra.Command, flags *globalFlags, opts runOptions, watch bool) error {
	spec, err := opts.spec()
	if err != nil {
		return err
	}
	if err := opts.applyRunExtensions(cmd, flags, spec); err != nil {
		return err
	}
	client, err := flags.daemonClient()
	if err != nil {
		return err
	}
	if opts.autoVaultSecrets {
		cfg, err := config.Load(flags.profile, flags.configPath)
		if err != nil {
			return err
		}
		if err := tokenizeRunSecrets(cfg, spec); err != nil {
			return err
		}
	}
	ctx, cancel := interruptContext(cmd)
	defer cancel()
	if opts.warmIdleSeconds > 0 {
		spec.CloseAfterTurn, spec.WarmIdleSeconds = true, opts.warmIdleSeconds
	}
	started, err := startRun(ctx, client, spec)
	if err != nil {
		return err
	}
	if !watch {
		if flags.jsonOut {
			return writeProtoLine(cmd.OutOrStdout(), started)
		}
		return writeRunHeader(cmd.OutOrStdout(), started)
	}
	if err := writeRunHeader(cmd.ErrOrStderr(), started); err != nil {
		return err
	}
	var initialInput string
	if spec.GetPrompt() != "" || len(spec.GetInputParts()) > 0 {
		initialInput = spec.GetInputId()
	}
	ended, streamErr := streamRunEvents(ctx, client, &agentdv1.SubscribeEventsRequest{RunId: started.GetRunId(), Follow: true},
		&recordRenderer{out: cmd.OutOrStdout(), jsonOut: flags.jsonOut, ui: flags.outputUI(cmd)}, initialInputForWatch(initialInput, opts.warmIdleSeconds), true)
	if !opts.closeAfterTurn || opts.warmIdleSeconds > 0 || !ended || ctx.Err() != nil {
		return streamErr
	}
	res, closeErr := (runControls{client: client, runID: started.GetRunId()}).cancel(ctx, "turn completed", "", false, true)
	if closeErr == nil && !res.GetAccepted() && res.GetDeliveryStatus() != agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_NO_ACTIVE_TURN {
		closeErr = fmt.Errorf("close run after turn: %s", deliveryStatus(res))
	}
	if closeErr != nil {
		return errors.Join(streamErr, closeErr)
	}
	return streamErr
}

func tokenizeRunSecrets(cfg config.Config, spec *agentdv1.RunSpec) error {
	prompt, refs, _, err := vault.TokenizeText(cfg, spec.GetPrompt(), true)
	if err != nil {
		return fmt.Errorf("tokenize run prompt: %w", err)
	}
	spec.Prompt = prompt
	for _, part := range spec.GetInputParts() {
		if part.GetKind() != "text" {
			continue
		}
		tokenized, partRefs, _, err := vault.TokenizeText(cfg, part.GetText(), true)
		if err != nil {
			return fmt.Errorf("tokenize run text input: %w", err)
		}
		part.Text = tokenized
		refs = append(refs, partRefs...)
	}
	return mergeRunVaultSecrets(spec, refs)
}

func startRun(ctx context.Context, client agentdv1connect.DaemonServiceClient, spec *agentdv1.RunSpec) (*agentdv1.StartRunResponse, error) {
	resp, err := client.StartRun(ctx, connect.NewRequest(&agentdv1.StartRunRequest{Spec: spec}))
	if err != nil {
		return nil, fmt.Errorf("start run: %w", err)
	}
	return resp.Msg, nil
}

func initialInputForWatch(id string, warmIdleSeconds int32) string {
	if warmIdleSeconds > 0 {
		return ""
	} // Follow through the daemon's durable terminal.
	return id
}
