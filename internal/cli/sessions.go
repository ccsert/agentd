package cli

import (
	"fmt"
	"io"
	"strings"
	"time"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
	"github.com/spf13/cobra"
	"google.golang.org/protobuf/proto"
)

func newForkCmd(flags *globalFlags) *cobra.Command {
	var opts runOptions
	var collaboration, syncMode string
	var follow, noFollow bool
	var anchor string
	cmd := &cobra.Command{
		Use: "fork <source_run_id> [prompt...]", Short: "Fork an existing run's native session",
		Args: cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if strings.TrimSpace(args[0]) == "" {
				return fmt.Errorf("source_run_id must be non-empty")
			}
			spec, err := forkOverride(cmd, opts, strings.Join(args[1:], " "), collaboration, syncMode)
			if err != nil {
				return err
			}
			if cmd.Flags().Changed("anchor") {
				if strings.TrimSpace(anchor) == "" {
					return fmt.Errorf("--anchor must be non-empty")
				}
				if spec == nil {
					spec = &agentdv1.RunSpec{}
				}
				spec.ForkAnchor = anchor
			}
			watch := follow
			if !cmd.Flags().Changed("follow") {
				watch = spec.GetInputId() != ""
			}
			req := &agentdv1.ForkRunRequest{SourceRunId: args[0], OverrideSpec: spec}
			return forkDirect(cmd, flags, req, watch && !noFollow)
		},
	}
	f := cmd.Flags()
	f.StringVar(&anchor, "anchor", "", "fork through a root turn using its fork_anchor")
	f.StringVar(&opts.model, "model", "", "model ID override")
	f.StringVar(&opts.effort, "effort", "", "reasoning effort override")
	f.StringVar(&opts.system, "system", "", "system instructions override")
	f.StringVar(&opts.workdir, "workdir", "", "local workspace directory override")
	f.StringVar(&collaboration, "collaboration", "", "collaboration mode: local_only | shared")
	f.StringVar(&syncMode, "sync-mode", "", "local sync mode: off | metadata_usage | full_redacted")
	f.StringArrayVar(&opts.attachments, "attach", nil, "attach a file reference (repeatable)")
	f.BoolVar(&follow, "follow", false, "follow events (by default, when a prompt or attachment is provided)")
	f.BoolVar(&noFollow, "no-follow", false, "return immediately after starting the fork")
	return cmd
}

func forkOverride(cmd *cobra.Command, opts runOptions, prompt, collaboration, syncMode string) (*agentdv1.RunSpec, error) {
	parts, err := fileRefParts(opts.attachments)
	if err != nil {
		return nil, err
	}
	workspace, err := opts.workspace()
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(prompt) == "" {
		prompt = ""
	}
	spec := &agentdv1.RunSpec{
		Prompt: prompt, Model: opts.model, ReasoningEffort: opts.effort, SystemInstructions: opts.system,
		Workspace: workspace, InputParts: parts,
	}
	if prompt != "" || len(parts) > 0 {
		spec.InputId, err = idOrNew("")
		if err != nil {
			return nil, err
		}
	}
	if cmd.Flags().Changed("collaboration") {
		spec.CollaborationMode, err = parseHybridEnum[agentdv1.CollaborationMode]("collaboration", collaboration, collaborationPrefix)
		if err != nil {
			return nil, err
		}
	}
	if cmd.Flags().Changed("sync-mode") {
		spec.LocalSyncMode, err = parseHybridEnum[agentdv1.LocalSyncMode]("sync-mode", syncMode, syncModePrefix)
		if err != nil {
			return nil, err
		}
	}
	if proto.Equal(spec, &agentdv1.RunSpec{}) {
		return nil, nil
	}
	return spec, nil
}

func forkDirect(cmd *cobra.Command, flags *globalFlags, req *agentdv1.ForkRunRequest, follow bool) error {
	client, err := flags.daemonClient()
	if err != nil {
		return err
	}
	ctx, cancel := interruptContext(cmd)
	defer cancel()
	// Older servers silently discard unknown protobuf fields. Never send
	// an anchored fork until the source runtime advertises the capability.
	if req.GetOverrideSpec().GetForkAnchor() != "" {
		run, err := client.GetRun(ctx, connect.NewRequest(&agentdv1.GetRunRequest{RunId: req.GetSourceRunId()}))
		if err != nil {
			return fmt.Errorf("read fork source: %w", err)
		}
		id := run.Msg.GetRuntimeId()
		if id == "" {
			return fmt.Errorf("missing source runtime")
		}
		probe, err := client.ProbeRuntimes(ctx, connect.NewRequest(&agentdv1.ProbeRuntimesRequest{Level: agentdv1.ProbeLevel_PROBE_LEVEL_LOCAL, RuntimeIds: []string{id}}))
		if err != nil {
			return fmt.Errorf("check fork support: %w", err)
		}
		supported := false
		for _, rt := range probe.Msg.GetRuntimes() {
			if rt.GetRuntimeId() == id && rt.GetInstalled() && rt.GetCapabilities().GetSupportsForkAnchor() {
				supported = true
				break
			}
		}
		if !supported {
			return fmt.Errorf("source runtime does not advertise supports_fork_anchor")
		}
	}
	resp, err := client.ForkRun(ctx, connect.NewRequest(req))
	if err != nil {
		return fmt.Errorf("fork run: %w", err)
	}
	started := resp.Msg
	out := cmd.OutOrStdout()
	if flags.jsonOut {
		err = writeProtoLine(out, started)
	} else {
		summary := out
		if follow {
			summary = cmd.ErrOrStderr()
		}
		_, err = fmt.Fprintf(summary, "Forked run %s (session %s) from %s\n",
			started.GetRunId(), started.GetSessionId(), started.GetSourceNativeSessionHandle())
	}
	if err != nil || !follow {
		return err
	}
	return streamEvents(ctx, client, &agentdv1.SubscribeEventsRequest{
		RunId: started.GetRunId(), StreamId: started.GetStreamId(), Follow: true,
	}, &recordRenderer{out: out, jsonOut: flags.jsonOut, ui: flags.ui(out)}, req.GetOverrideSpec().GetInputId(), true)
}

func newSessionsCmd(flags *globalFlags) *cobra.Command {
	var runtimeID, workdir, cursor string
	var limit int32
	cmd := &cobra.Command{
		Use: "sessions", Short: "List a runtime's native sessions",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if strings.TrimSpace(runtimeID) == "" {
				return fmt.Errorf("--runtime requires a runtime ID")
			}
			if limit <= 0 {
				return fmt.Errorf("--limit must be greater than zero")
			}
			client, err := flags.daemonClient()
			if err != nil {
				return err
			}
			resp, err := client.ListRuntimeSessions(cmd.Context(), connect.NewRequest(&agentdv1.ListRuntimeSessionsRequest{
				RuntimeId: runtimeID, Workdir: workdir, Limit: limit, Cursor: cursor,
			}))
			if err != nil {
				return fmt.Errorf("list runtime sessions: %w", err)
			}
			out := cmd.OutOrStdout()
			if flags.jsonOut {
				return writeProtoLine(out, resp.Msg)
			}
			return writeRuntimeSessions(out, flags.outputUI(cmd), resp.Msg)
		},
	}
	f := cmd.Flags()
	f.StringVar(&runtimeID, "runtime", "", "runtime ID")
	f.StringVar(&workdir, "workdir", "", "filter by working directory")
	f.Int32Var(&limit, "limit", 20, "maximum sessions per page")
	f.StringVar(&cursor, "cursor", "", "resume from a previous page's cursor")
	_ = cmd.MarkFlagRequired("runtime")
	return cmd
}

func writeRuntimeSessions(out io.Writer, ui terminalUI, page *agentdv1.ListRuntimeSessionsResponse) error {
	t := uiTable{ui: ui}
	t.header(ui.text("RUNTIME", "运行时"), ui.text("NATIVE_HANDLE", "原生会话标识"), ui.text("TITLE", "标题"),
		ui.text("WORKDIR", "工作目录"), ui.text("UPDATED_AT", "更新时间"))
	for _, session := range page.GetSessions() {
		var updatedAt string
		if at := session.GetUpdatedAt(); at.IsValid() {
			updatedAt = at.AsTime().Format(time.RFC3339Nano)
		}
		t.row(textCell(session.GetRuntimeId()), ui.paint(dim, textCell(session.GetNativeSessionHandle())),
			textCell(session.GetTitle()), textCell(session.GetWorkdir()), ui.paint(dim, updatedAt))
	}
	return writeTablePage(out, &t, page.GetNextCursor())
}
