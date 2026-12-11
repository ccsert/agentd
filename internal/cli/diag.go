package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"unicode"

	"agentd.dev/agentd/internal/core"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"github.com/spf13/cobra"
)

type runDiagnostic struct {
	RunID            string                   `json:"run_id"`
	SessionID        string                   `json:"session_id"`
	RuntimeID        string                   `json:"runtime_id"`
	StreamID         string                   `json:"stream_id"`
	State            string                   `json:"state"`
	CleanupState     string                   `json:"cleanup_state"`
	Origin           string                   `json:"origin"`
	LatestSeq        uint64                   `json:"latest_seq"`
	FailureCode      string                   `json:"failure_code,omitempty"`
	FailureRequestID string                   `json:"failure_request_id,omitempty"`
	FailureMessage   string                   `json:"failure_message,omitempty"`
	WorkspaceMode    string                   `json:"workspace_mode,omitempty"`
	WorkspacePolicy  string                   `json:"workspace_cleanup_policy,omitempty"`
	ManagedWorktree  bool                     `json:"managed_worktree"`
	Capabilities     *pb.RuntimeCapabilities  `json:"capabilities,omitempty"`
	RecoveryHandoff  *pb.RecoveryHandoff      `json:"recovery_handoff,omitempty"`
	Pending          []*pb.InteractionRequest `json:"pending_interactions,omitempty"`
	PendingTruncated bool                     `json:"pending_interactions_truncated,omitempty"`
	Policy           *pb.RunInteractionPolicy `json:"interaction_policy,omitempty"`
	RecentEvents     []diagnosticEvent        `json:"recent_events"`
}

type diagnosticEvent struct {
	Seq     uint64 `json:"seq"`
	Kind    string `json:"kind"`
	Message string `json:"message,omitempty"`
	Tool    string `json:"tool,omitempty"`
}

func newDiagCmd(flags *globalFlags) *cobra.Command {
	return &cobra.Command{
		Use: "diag [run-id]", Short: "Show profile health or a redacted run diagnostic",
		Args: cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if len(args) == 0 {
				return diagnoseProfile(cmd, flags)
			}
			return inspectRun(cmd, flags, args[0])
		},
	}
}

func newRunInspectCmd(flags *globalFlags) *cobra.Command {
	return &cobra.Command{
		Use: "inspect <run-id>", Short: "Inspect run state, pending interactions, and applied policy",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return inspectRun(cmd, flags, args[0])
		},
	}
}

func inspectRun(cmd *cobra.Command, flags *globalFlags, id string) error {
	client, err := flags.daemonClient()
	if err != nil {
		return err
	}
	result, err := collectRunDiagnostic(cmd.Context(), client, id)
	if err != nil {
		return err
	}
	if flags.jsonOut {
		return json.NewEncoder(cmd.OutOrStdout()).Encode(result)
	}
	return writeRunDiagnostic(cmd, result, flags.language())
}

func collectRunDiagnostic(ctx context.Context, client agentdv1connect.DaemonServiceClient, id string) (*runDiagnostic, error) {
	resp, err := client.GetRun(ctx, connect.NewRequest(&pb.GetRunRequest{RunId: id}))
	if err != nil {
		return nil, fmt.Errorf("get run diagnostic: %w", err)
	}
	run := resp.Msg
	scrubber := core.NewRedactor()
	d := &runDiagnostic{
		RunID: diagnosticText(scrubber, run.GetRunId()), SessionID: diagnosticText(scrubber, run.GetSessionId()),
		RuntimeID: diagnosticText(scrubber, run.GetRuntimeId()), StreamID: diagnosticText(scrubber, run.GetStreamId()),
		State: run.GetState().String(), CleanupState: run.GetCleanupState().String(), Origin: run.GetOrigin().String(),
		LatestSeq: run.GetLatestSeq(), RecentEvents: []diagnosticEvent{},
	}
	if failure := run.GetFailure(); failure != nil {
		d.FailureCode = failure.GetCode().String()
		d.FailureMessage = diagnosticText(scrubber, failure.GetMessage())
		d.FailureRequestID = diagnosticText(scrubber, failure.GetDetails()["request_id"])
	}
	d.PendingTruncated = run.GetPendingInteractionsTruncated()
	for _, req := range run.GetPendingInteractions() {
		d.Pending = append(d.Pending, &pb.InteractionRequest{
			RequestId: diagnosticText(scrubber, req.GetRequestId()), Kind: diagnosticText(scrubber, req.GetKind()),
			ExpiresAt: req.GetExpiresAt(), TimeoutSeconds: req.GetTimeoutSeconds(), TimeoutAction: diagnosticText(scrubber, req.GetTimeoutAction()),
		})
	}
	if policy := run.GetInteractionPolicy(); policy != nil {
		d.Policy = &pb.RunInteractionPolicy{ApprovalMode: diagnosticText(scrubber, policy.GetApprovalMode()),
			UserQuestionsMode:     diagnosticText(scrubber, policy.GetUserQuestionsMode()),
			UserConfigurationMode: diagnosticText(scrubber, policy.GetUserConfigurationMode())}
	}
	if ws := run.GetWorkspaceSummary(); ws != nil {
		d.WorkspaceMode, d.WorkspacePolicy, d.ManagedWorktree = ws.GetMode().String(), ws.GetCleanupPolicy().String(), ws.GetManagedWorktree()
	}
	if h := run.GetRecoveryHandoff(); h != nil {
		d.RecoveryHandoff = &pb.RecoveryHandoff{
			Classification: h.GetClassification(), PreviousState: h.GetPreviousState(),
			HasNativeSessionHandle: h.GetHasNativeSessionHandle(), WorkspaceExists: h.GetWorkspaceExists(),
			WorkspaceDirty: h.GetWorkspaceDirty(), FilesChanged: h.GetFilesChanged(),
			ToolCallsStarted: h.GetToolCallsStarted(), ToolCallsCompleted: h.GetToolCallsCompleted(),
			PendingInteraction: h.GetPendingInteraction(), LastSeq: h.GetLastSeq(),
		}
	}
	if d.LatestSeq == 0 {
		return d, nil
	}
	// Read startup capability declarations and a bounded tail of the same stream.
	if err := d.readDiagnosticWindow(ctx, client, run, 0, min(64, d.LatestSeq), scrubber, false); err != nil {
		return nil, err
	}
	var after uint64
	if d.LatestSeq > 128 {
		after = d.LatestSeq - 128
	}
	if err := d.readDiagnosticWindow(ctx, client, run, after, d.LatestSeq, scrubber, true); err != nil {
		return nil, err
	}
	return d, nil
}

func (d *runDiagnostic) readDiagnosticWindow(ctx context.Context, client agentdv1connect.DaemonServiceClient, run *pb.GetRunResponse, after, until uint64, r *core.Redactor, recent bool) error {
	stream, err := client.SubscribeEvents(ctx, connect.NewRequest(&pb.SubscribeEventsRequest{RunId: run.GetRunId(), StreamId: run.GetStreamId(), AfterSeq: after}))
	if err != nil {
		return fmt.Errorf("read run diagnostic events: %w", err)
	}
	defer stream.Close()
	for stream.Receive() {
		rec := stream.Msg().GetRecord()
		if rec.GetSeq() > until || rec.GetRunId() != run.GetRunId() {
			break
		}
		if ctrl := rec.GetControlEvent(); ctrl != nil {
			if cap := ctrl.GetCapabilities(); cap != nil {
				d.Capabilities = &pb.RuntimeCapabilities{
					SupportsResume: cap.GetSupportsResume(), SupportsSteer: cap.GetSupportsSteer(),
					SupportsWithdraw: cap.GetSupportsWithdraw(), DurableNativeQueue: cap.GetDurableNativeQueue(), SupportsCompact: cap.GetSupportsCompact(),
					SupportsUserQuestions: cap.GetSupportsUserQuestions(), SupportsMcpHttp: cap.GetSupportsMcpHttp(),
					SupportsMcpStdio: cap.GetSupportsMcpStdio(), AttributionTier: cap.GetAttributionTier(),
					SupportsFork: cap.GetSupportsFork(), SupportsSessionList: cap.GetSupportsSessionList(),
					SupportsImageInput:      cap.GetSupportsImageInput(),
					SupportsMcpAllowedTools: cap.GetSupportsMcpAllowedTools(), SupportsUserConfigExclude: cap.GetSupportsUserConfigExclude(),
					SupportedApprovalModes: diagnosticApprovalModes(r, cap),
				}
			}
			if recent {
				event := diagnosticEvent{Seq: rec.GetSeq(), Kind: ctrl.GetKind().String()}
				if ctrl.GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_WARNING {
					event.Message = diagnosticText(r, ctrl.GetMessage())
				}
				d.addDiagnosticEvent(event)
			}
		} else if tool := rec.GetSemanticEvent(); recent && tool.GetIsError() && tool.GetToolCallId() != "" {
			d.addDiagnosticEvent(diagnosticEvent{Seq: rec.GetSeq(), Kind: "TOOL_FAILURE", Tool: diagnosticText(r, tool.GetToolName())})
		}
		if rec.GetSeq() == until {
			break
		}
	}
	return stream.Err()
}

func (d *runDiagnostic) addDiagnosticEvent(event diagnosticEvent) {
	const limit = 24
	if len(d.RecentEvents) == limit {
		copy(d.RecentEvents, d.RecentEvents[1:])
		d.RecentEvents = d.RecentEvents[:limit-1]
	}
	d.RecentEvents = append(d.RecentEvents, event)
}

func diagnosticText(r *core.Redactor, value string) string {
	clean, _ := r.Scrub(value)
	clean = strings.Map(func(ch rune) rune {
		if unicode.IsControl(ch) {
			return ' '
		}
		return ch
	}, clean)
	chars := []rune(clean)
	return string(chars[:min(512, len(chars))])
}

func writeRunDiagnostic(cmd *cobra.Command, d *runDiagnostic, lang language) error {
	out := cmd.OutOrStdout()
	if _, err := fmt.Fprintf(out, lang.text("Run %s (%s)\nState %s / cleanup %s / WAL seq %d\n", "任务 %s（%s）\n状态 %s / 清理 %s / WAL 序号 %d\n"), d.RunID, d.RuntimeID, d.State, d.CleanupState, d.LatestSeq); err != nil {
		return err
	}
	if d.FailureCode != "" {
		fmt.Fprintf(out, lang.text("Failure %s  %s\n", "失败 %s  %s\n"), d.FailureCode, d.FailureMessage)
		if d.FailureRequestID != "" {
			fmt.Fprintf(out, "  request_id=%s\n", d.FailureRequestID)
		}
	}
	if d.WorkspaceMode != "" {
		fmt.Fprintf(out, "Workspace %s  cleanup policy %s\n", d.WorkspaceMode, d.WorkspacePolicy)
	}
	if c := d.Capabilities; c != nil {
		fmt.Fprintf(out, "Capabilities  resume=%t compact=%t steer=%t host_interaction=%t http_mcp=%t stdio_mcp=%t\n", c.GetSupportsResume(), c.GetSupportsCompact(), c.GetSupportsSteer(), c.GetSupportsUserQuestions(), c.GetSupportsMcpHttp(), c.GetSupportsMcpStdio())
	}
	if h := d.RecoveryHandoff; h != nil {
		fmt.Fprintf(out, "Recovery %s  native_handle=%t workspace_exists=%t pending_interaction=%t\n", h.GetClassification(), h.GetHasNativeSessionHandle(), h.GetWorkspaceExists(), h.GetPendingInteraction())
	}
	if d.Policy != nil {
		fmt.Fprintf(out, lang.text("Policy  approval=%s user_questions=%s user_configuration=%s\n", "策略  审批=%s 用户提问=%s 用户配置=%s\n"),
			diagnosticMode(d.Policy.GetApprovalMode()), diagnosticMode(d.Policy.GetUserQuestionsMode()), diagnosticMode(d.Policy.GetUserConfigurationMode()))
	}
	for _, pending := range d.Pending {
		expires := ""
		if pending.GetExpiresAt().IsValid() {
			expires = pending.GetExpiresAt().AsTime().Format("2006-01-02T15:04:05Z07:00")
		}
		fmt.Fprintf(out, lang.text("Pending  %s  %s  %s\n", "未决  %s  %s  %s\n"), pending.GetRequestId(), pending.GetKind(), expires)
	}
	if d.PendingTruncated {
		fmt.Fprintln(out, lang.text("More interactions are pending.", "还有未显示的未决交互。"))
	}
	for _, event := range d.RecentEvents {
		if _, err := fmt.Fprintf(out, "#%d  %s  %s%s\n", event.Seq, event.Kind, event.Tool, event.Message); err != nil {
			return err
		}
	}
	return nil
}

func diagnosticMode(mode string) string {
	if mode == "" {
		return "default"
	}
	return mode
}

func diagnosticApprovalModes(r *core.Redactor, cap *pb.RuntimeCapabilities) []string {
	var result []string
	for _, mode := range cap.GetSupportedApprovalModes() {
		result = append(result, diagnosticText(r, mode))
	}
	return result
}
