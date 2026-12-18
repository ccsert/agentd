package cli

import (
	"fmt"
	"strings"

	"agentd.dev/agentd/internal/config"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
	"github.com/spf13/cobra"
)

func newStatusCmd(flags *globalFlags) *cobra.Command {
	return &cobra.Command{
		Use:   "status [run_id]",
		Short: "Show the local daemon or run status",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			client, err := flags.daemonClient()
			if err != nil {
				return err
			}
			if len(args) == 1 {
				resp, err := client.GetRun(cmd.Context(), connect.NewRequest(&agentdv1.GetRunRequest{RunId: args[0]}))
				if err != nil {
					return fmt.Errorf("get run status: %w", err)
				}
				if flags.jsonOut {
					return writeProtoLine(cmd.OutOrStdout(), resp.Msg)
				}
				return writeRunStatus(cmd, flags.outputUI(cmd), resp.Msg)
			}
			resp, err := client.GetStatus(cmd.Context(), connect.NewRequest(&agentdv1.GetStatusRequest{}))
			if err != nil {
				return fmt.Errorf("get daemon status: %w", err)
			}
			if flags.jsonOut {
				return writeProtoLine(cmd.OutOrStdout(), resp.Msg)
			}

			ui := flags.outputUI(cmd)
			t := uiTable{ui: ui}
			machine := resp.Msg.GetMachine()
			control := "disconnected"
			if resp.Msg.GetConnectedToControlPlane() {
				control = "connected"
			}
			connection := ui.status(control)
			if endpoint := resp.Msg.GetControlPlaneEndpoint(); endpoint != "" {
				connection += " (" + textCell(endpoint) + ")"
			}
			t.field(ui.text("Machine", "机器"), ui.paint(dim, textCell(machine.GetMachineId())))
			t.field(ui.text("Profile", "配置档"), textCell(machine.GetProfileName()))
			t.field(ui.text("Version", "版本"), textCell(machine.GetAgentdVersion()))
			t.field(ui.text("Control plane", "控制面"), connection)
			if machine.GetHeartbeatOnly() {
				t.field(ui.text("Connection mode", "连接模式"), "heartbeat_only")
			}
			if level := liveHeartbeatProbeLevel(resp.Msg); level != "" {
				t.field(ui.text("Heartbeat probe level", "心跳探测级别"), level)
			}
			t.field(ui.text("Active runs", "活跃任务"), fmt.Sprintf("%d", resp.Msg.GetActiveRunCount()))
			var installed bool
			for _, rt := range machine.GetRuntimes() {
				if rt.GetInstalled() {
					installed = true
					t.field(ui.text("Runtime", "运行时"), textCell(rt.GetRuntimeId()+" "+rt.GetVersion()))
				}
			}
			if !installed {
				t.field(ui.text("Installed runtimes", "已安装运行时"), ui.text("none", "无"))
			}
			return t.writeTo(cmd.OutOrStdout())
		},
	}
}

// Only an explicitly present zero means heartbeat probing is disabled.
func liveHeartbeatProbeLevel(status *agentdv1.GetStatusResponse) string {
	if status.HeartbeatProbeLevel == nil {
		return ""
	}
	switch status.GetHeartbeatProbeLevel() {
	case agentdv1.ProbeLevel_PROBE_LEVEL_UNSPECIFIED:
		return config.HeartbeatProbeLevelNone
	case agentdv1.ProbeLevel_PROBE_LEVEL_LOCAL:
		return config.HeartbeatProbeLevelLocal
	case agentdv1.ProbeLevel_PROBE_LEVEL_ACCOUNT:
		return config.HeartbeatProbeLevelAccount
	case agentdv1.ProbeLevel_PROBE_LEVEL_MODELS:
		return config.HeartbeatProbeLevelModels
	default:
		return ""
	}
}

func writeRunStatus(cmd *cobra.Command, ui terminalUI, run *agentdv1.GetRunResponse) error {
	t := uiTable{ui: ui}
	t.field(ui.text("Run", "任务"), ui.paint(dim, textCell(run.GetRunId())))
	t.field(ui.text("Runtime", "运行时"), textCell(run.GetRuntimeId()))
	t.field(ui.text("State", "状态"), ui.status(run.GetState().String()))
	if u := run.GetUsage(); u != nil {
		tokens := fmt.Sprintf(ui.text("in %d · out %d · cache read %d / write %d",
			"输入 %d · 输出 %d · 缓存读取 %d / 写入 %d"),
			u.GetInputTokens(), u.GetOutputTokens(), u.GetCacheReadTokens(), u.GetCacheWriteTokens())
		t.field(ui.text("Token usage", "Token 用量"), tokens)
		if ctx := ui.contextOccupancy(u, " / "); ctx != "" {
			t.field(ui.text("Context window", "上下文占用"), ctx)
		}
	}
	if dir := run.GetResolvedWorkdir(); dir != "" {
		t.field(ui.text("Resolved workdir", "实际工作目录"), textCell(dir))
	}
	workspace := run.GetWorkspaceSummary()
	policy := workspace.GetCleanupPolicy()
	if workspace.GetMode() == agentdv1.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE || workspace.GetManagedWorktree() {
		t.field(ui.text("Managed worktree", "托管工作树"), ui.boolean(workspace.GetManagedWorktree()))
	}
	if policy != agentdv1.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_UNSPECIFIED {
		t.field(ui.text("Cleanup policy", "清理策略"), strings.ToLower(strings.TrimPrefix(policy.String(), "WORKTREE_CLEANUP_POLICY_")))
	}
	if diff := workspace.GetDiffStats(); diff != nil {
		stats := fmt.Sprintf(ui.text("%d files, +%d/-%d, dirty=%s", "%d 个文件，+%d/-%d，存在未提交更改：%s"),
			diff.GetFilesChanged(), diff.GetAdditions(), diff.GetDeletions(), ui.dirty(diff.GetDirty()))
		t.field(ui.text("Diff stats", "变更统计"), stats)
	}
	if skills := run.GetAppliedSkills(); len(skills) > 0 {
		names := make([]string, 0, len(skills))
		for _, skill := range skills {
			names = append(names, skill.GetName())
		}
		t.field(ui.text("Applied skills", "已应用技能"), fmt.Sprintf("%d (%s)", len(skills), textCell(strings.Join(names, ", "))))
	}
	if result := run.GetStructuredOutput(); result.GetValidated() {
		status := ui.status("valid")
		if !result.GetValid() {
			status = ui.status("invalid")
			if detail := result.GetValidationError(); detail != "" {
				status += " (" + textCell(detail) + ")"
			}
		}
		t.field(ui.text("Structured output", "结构化输出"), status)
	}
	if handoff := run.GetRecoveryHandoff(); handoff != nil {
		class := strings.ToLower(strings.TrimPrefix(handoff.GetClassification().String(), "RECOVERY_CLASSIFICATION_"))
		t.field(ui.text("Recovery handoff", "恢复交接"), class)
		if recommendation := handoff.GetRecommendation(); recommendation != "" {
			t.field(ui.text("Recommendation", "建议"), textCell(recommendation))
		}
	}
	return t.writeTo(cmd.OutOrStdout())
}
