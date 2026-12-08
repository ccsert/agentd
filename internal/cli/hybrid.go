package cli

import (
	"fmt"
	"io"
	"strings"
	"text/tabwriter"
	"time"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
	"github.com/spf13/cobra"
	"google.golang.org/protobuf/reflect/protoreflect"
)

const (
	originPrefix        = "RUN_ORIGIN_"
	statePrefix         = "RUN_STATE_"
	collaborationPrefix = "COLLABORATION_MODE_"
	syncModePrefix      = "LOCAL_SYNC_MODE_"
)

func newRunsCmd(flags *globalFlags) *cobra.Command {
	var origin, session, cursor, group string
	var states []string
	var limit int32
	list := func(cmd *cobra.Command, _ []string) error {
		if limit <= 0 {
			return fmt.Errorf("--limit must be greater than zero")
		}
		req := &agentdv1.ListRunsRequest{SessionId: session, Limit: limit, Cursor: cursor, WorkspaceGroup: group}
		if cmd.Flags().Changed("origin") {
			var err error
			req.Origin, err = parseHybridEnum[agentdv1.RunOrigin]("origin", origin, originPrefix)
			if err != nil {
				return err
			}
		}
		if cmd.Flags().Changed("state") && len(states) == 0 {
			return fmt.Errorf("--state requires at least one run state")
		}
		for _, state := range states {
			value, err := parseHybridEnum[agentdv1.RunState]("state", state, statePrefix)
			if err != nil {
				return err
			}
			req.States = append(req.States, value)
		}
		client, err := flags.daemonClient()
		if err != nil {
			return err
		}
		resp, err := client.ListRuns(cmd.Context(), connect.NewRequest(req))
		if err != nil {
			return fmt.Errorf("list runs: %w", err)
		}
		out := cmd.OutOrStdout()
		if flags.jsonOut {
			return writeProtoLine(out, resp.Msg)
		}
		return writeRuns(out, resp.Msg)
	}

	cmd := &cobra.Command{
		Use: "runs", Short: "List active and historical runs", Args: cobra.NoArgs,
		SilenceUsage: true, RunE: list,
	}
	cmd.AddCommand(&cobra.Command{
		Use: "list", Short: "List active and historical runs", Args: cobra.NoArgs,
		SilenceUsage: true, RunE: list,
	})
	f := cmd.PersistentFlags()
	f.StringVar(&origin, "origin", "", "filter by origin: local | control_plane")
	f.StringSliceVar(&states, "state", nil, "filter by run state (repeat or comma-separate, e.g. running,succeeded)")
	f.StringVar(&group, "group", "", "filter by workspace group")
	f.StringVar(&session, "session", "", "filter by session ID")
	f.Int32Var(&limit, "limit", 20, "maximum runs per page")
	f.StringVar(&cursor, "cursor", "", "resume from a previous page's cursor")
	return cmd
}

func writeRuns(out io.Writer, resp *agentdv1.ListRunsResponse) error {
	w := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	if _, err := fmt.Fprintln(w, "RUN_ID\tSESSION_ID\tRUNTIME\tORIGIN\tCOLLAB\tSYNC\tSTATE\tSEQ"); err != nil {
		return err
	}
	for _, run := range resp.GetRuns() {
		if _, err := fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%d\n",
			run.GetRunId(), run.GetSessionId(), run.GetRuntimeId(),
			enumLabel(run.GetOrigin(), originPrefix),
			enumLabel(run.GetCollaborationMode(), collaborationPrefix),
			enumLabel(run.GetLocalSyncMode(), syncModePrefix),
			enumLabel(run.GetState(), statePrefix), run.GetLatestSeq()); err != nil {
			return err
		}
	}
	if err := w.Flush(); err != nil {
		return err
	}
	if cursor := resp.GetNextCursor(); cursor != "" {
		_, err := fmt.Fprintf(out, "Next cursor: %s\n", cursor)
		return err
	}
	return nil
}

func newShareCmd(flags *globalFlags) *cobra.Command {
	var mode string
	var on, off bool
	cmd := &cobra.Command{
		Use: "share <run-id>", Short: "Change collaboration mode for a local run",
		Args: cobra.ExactArgs(1), SilenceUsage: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			if strings.TrimSpace(args[0]) == "" {
				return fmt.Errorf("a run ID is required")
			}
			requested := mode
			switch {
			case on:
				requested = "shared"
			case off:
				requested = "local_only"
			}
			value, err := parseHybridEnum[agentdv1.CollaborationMode]("mode", requested, collaborationPrefix)
			if err != nil {
				return err
			}
			client, err := flags.daemonClient()
			if err != nil {
				return err
			}
			resp, err := client.SetRunCollaboration(cmd.Context(), connect.NewRequest(&agentdv1.SetRunCollaborationRequest{
				RunId: args[0], CollaborationMode: value,
			}))
			if err != nil {
				return fmt.Errorf("set run collaboration: %w", err)
			}
			run := resp.Msg.GetRun()
			if run == nil {
				return fmt.Errorf("set run collaboration: daemon returned no run summary")
			}
			out := cmd.OutOrStdout()
			if flags.jsonOut {
				return writeProtoLine(out, resp.Msg)
			}
			_, err = fmt.Fprintf(out, "run_id=%s collaboration=%s\n",
				run.GetRunId(), enumLabel(run.GetCollaborationMode(), collaborationPrefix))
			return err
		},
	}
	f := cmd.Flags()
	f.StringVar(&mode, "mode", "shared", "collaboration mode: local_only | shared")
	f.BoolVar(&on, "on", false, "enable collaboration (shared)")
	f.BoolVar(&off, "off", false, "disable collaboration (local_only)")
	cmd.MarkFlagsMutuallyExclusive("mode", "on", "off")
	return cmd
}

func newCapabilitiesCmd(flags *globalFlags) *cobra.Command {
	return &cobra.Command{
		Use: "capabilities", Short: "Show the daemon's effective capabilities and policy",
		Args: cobra.NoArgs, SilenceUsage: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			client, err := flags.daemonClient()
			if err != nil {
				return err
			}
			resp, err := client.GetEffectiveCapabilities(cmd.Context(), connect.NewRequest(&agentdv1.GetEffectiveCapabilitiesRequest{}))
			if err != nil {
				return fmt.Errorf("get effective capabilities: %w", err)
			}
			out := cmd.OutOrStdout()
			if flags.jsonOut {
				return writeProtoLine(out, resp.Msg)
			}
			return writeCapabilities(out, resp.Msg)
		},
	}
}

func writeCapabilities(out io.Writer, resp *agentdv1.GetEffectiveCapabilitiesResponse) error {
	bundle := resp.GetActiveBundle()
	version := bundle.GetBundleVersion()
	if version == "" {
		version = "(none)"
	}
	w := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	if _, err := fmt.Fprintf(w, "Active bundle version\t%s\nEffective local sync mode\t%s\nRemote dispatch mode\t%s\nMax remote concurrent runs\t%d\n",
		version, enumLabel(resp.GetEffectiveLocalSyncMode(), syncModePrefix),
		resp.GetRemoteDispatchMode(), resp.GetMaxRemoteConcurrentRuns()); err != nil {
		return err
	}
	servers := bundle.GetMcpServers()
	if len(servers) == 0 {
		if _, err := fmt.Fprintln(w, "MCP servers\t(none)"); err != nil {
			return err
		}
	}
	for _, server := range servers {
		name := server.GetName()
		if server.GetLocked() {
			name += " [locked]"
		}
		if _, err := fmt.Fprintf(w, "MCP server\t%s\n", name); err != nil {
			return err
		}
	}
	layers := bundle.GetInstructionLayers()
	if len(layers) == 0 {
		if _, err := fmt.Fprintln(w, "Instruction layers\t(none)"); err != nil {
			return err
		}
	}
	for _, layer := range layers {
		if _, err := fmt.Fprintf(w, "Instruction layer\t%s (priority %d)\n", layer.GetId(), layer.GetPriority()); err != nil {
			return err
		}
	}
	if policy := bundle.GetPolicy(); policy != nil {
		if err := writeGuardrails(w, policy); err != nil {
			return err
		}
	} else if _, err := fmt.Fprintln(w, "Policy guardrails\t(none)"); err != nil {
		return err
	}
	return w.Flush()
}

func writeGuardrails(out io.Writer, policy *agentdv1.PolicyGuardrails) error {
	modes := make([]string, 0, len(policy.GetAllowedWorkspaceModes()))
	for _, mode := range policy.GetAllowedWorkspaceModes() {
		modes = append(modes, enumLabel(mode, "WORKSPACE_MODE_"))
	}
	_, err := fmt.Fprintf(out, "Policy guardrails\n"+
		"  Allowed runtimes\t%s\n  Denied runtimes\t%s\n  Allowed models\t%s\n  Allowed workspace modes\t%s\n"+
		"  Require isolated remote workspace\t%t\n  Max duration (seconds)\t%d\n"+
		"  Min local sync mode\t%s\n  Max local sync mode\t%s\n  Allow shared local collaboration\t%t\n",
		strings.Join(policy.GetAllowedRuntimes(), ", "), strings.Join(policy.GetDeniedRuntimes(), ", "),
		strings.Join(policy.GetAllowedModels(), ", "), strings.Join(modes, ", "),
		policy.GetRequireIsolatedRemoteWorkspace(), policy.GetMaxDurationSeconds(),
		enumLabel(policy.GetMinLocalSyncMode(), syncModePrefix), enumLabel(policy.GetMaxLocalSyncMode(), syncModePrefix),
		policy.GetAllowSharedLocalCollaboration())
	return err
}

func newEventsCmd(flags *globalFlags) *cobra.Command {
	return &cobra.Command{
		Use: "events", Short: "Watch live daemon events until interrupted",
		Args: cobra.NoArgs, SilenceUsage: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			client, err := flags.daemonClient()
			if err != nil {
				return err
			}
			ctx, cancel := interruptContext(cmd)
			defer cancel()
			stream, err := client.WatchDaemonEvents(ctx, connect.NewRequest(&agentdv1.WatchDaemonEventsRequest{}))
			if err != nil {
				return subscriptionError(ctx, err)
			}
			defer func() { _ = stream.Close() }()

			out := cmd.OutOrStdout()
			for stream.Receive() {
				event := stream.Msg().GetEvent()
				if event == nil {
					continue
				}
				if flags.jsonOut {
					err = writeProtoLine(out, event)
				} else {
					err = writeDaemonEvent(out, event)
				}
				if err != nil {
					return err
				}
			}
			return subscriptionError(ctx, stream.Err())
		},
	}
}

func writeDaemonEvent(out io.Writer, event *agentdv1.DaemonEvent) error {
	parts := []string{strings.TrimPrefix(event.GetKind().String(), "DAEMON_EVENT_KIND_")}
	if at := event.GetOccurredAt(); at != nil {
		parts = append(parts, at.AsTime().Format(time.RFC3339Nano))
	}
	if run := event.GetRun(); run != nil {
		parts = append(parts, "run_id="+run.GetRunId(), "state="+enumLabel(run.GetState(), statePrefix),
			"collaboration="+enumLabel(run.GetCollaborationMode(), collaborationPrefix))
	}
	if version := event.GetCapabilityBundleVersion(); version != "" {
		parts = append(parts, "bundle_version="+version)
	}
	if event.GetKind() == agentdv1.DaemonEventKind_DAEMON_EVENT_KIND_CONTROL_PLANE_STATE_CHANGED {
		parts = append(parts, fmt.Sprintf("connected_to_control_plane=%t", event.GetConnectedToControlPlane()))
	}
	_, err := fmt.Fprintln(out, strings.Join(parts, " "))
	return err
}

func enumLabel(value fmt.Stringer, prefix string) string {
	return strings.ToLower(strings.TrimPrefix(value.String(), prefix))
}

func parseHybridEnum[E interface {
	~int32
	Descriptor() protoreflect.EnumDescriptor
}](flag, value, prefix string) (E, error) {
	var zero E
	values := zero.Descriptor().Values()
	name := protoreflect.Name(prefix + strings.ToUpper(strings.TrimSpace(value)))
	if match := values.ByName(name); match != nil && match.Number() != 0 {
		return E(match.Number()), nil
	}
	var choices []string
	for i := 0; i < values.Len(); i++ {
		entry := values.Get(i)
		if entry.Number() != 0 {
			choices = append(choices, strings.ToLower(strings.TrimPrefix(string(entry.Name()), prefix)))
		}
	}
	return zero, fmt.Errorf("invalid --%s %q (expected %s)", flag, value, strings.Join(choices, " | "))
}
