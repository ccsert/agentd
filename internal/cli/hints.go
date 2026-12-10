package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"
	"syscall"

	"github.com/spf13/cobra"
)

// RootCommand owns error presentation after Cobra selects and executes a command.
type RootCommand struct {
	*cobra.Command
	flags *globalFlags
}

func (r *RootCommand) Execute() error {
	_, err := r.ExecuteC()
	return err
}

func (r *RootCommand) ExecuteContext(ctx context.Context) error {
	_, err := r.ExecuteContextC(ctx)
	return err
}

func (r *RootCommand) ExecuteC() (*cobra.Command, error) {
	return r.report(r.Command.ExecuteC())
}

func (r *RootCommand) ExecuteContextC(ctx context.Context) (*cobra.Command, error) {
	return r.report(r.Command.ExecuteContextC(ctx))
}

func (r *RootCommand) report(cmd *cobra.Command, err error) (*cobra.Command, error) {
	if err == nil {
		return cmd, nil
	}
	_ = r.flags.writeError(cmd.ErrOrStderr(), r.flags.ui(cmd.ErrOrStderr()), err)
	if !r.flags.jsonOut && (cmd == r.Command || !cmd.SilenceUsage) {
		_, _ = fmt.Fprint(cmd.ErrOrStderr(), "\n", cmd.UsageString())
	}
	return cmd, err
}

type errorHint struct {
	en, zh   string
	commands []string
}

var (
	http401 = regexp.MustCompile(`\b401\b`)
	http402 = regexp.MustCompile(`\b402\b`)
)

func (f *globalFlags) hint(err error) errorHint {
	message := strings.ToLower(err.Error())
	switch {
	case f.configPath != "" && (errors.Is(err, os.ErrNotExist) || strings.Contains(message, "no such file")) &&
		(strings.Contains(message, "config file") || strings.Contains(err.Error(), f.configPath)):
		return errorHint{"Check the file path or omit --config to load the profile defaults.", "检查文件路径，或省略 --config 以加载当前配置档的默认配置。", nil}
	case strings.Contains(message, "profile lock is held"), strings.Contains(message, "daemon is already running"), strings.Contains(message, "daemon.lock"):
		return errorHint{"Inspect the running daemon or choose a separate profile.", "查看正在运行的守护进程，或选择独立配置档。", []string{"agentd daemon status", "--profile <name>"}}
	case strings.Contains(message, "workspace write lease"):
		return errorHint{"Find the run holding the lease, close it if idle, or use an isolated worktree.", "查找占用写租约的任务，待其空闲后关闭，或使用独立工作树。", []string{"agentd runs", "agentd cancel <run_id> --complete-if-idle", "--local-worktree"}}
	case strings.Contains(message, "invalid content-type") && strings.Contains(message, "text/html"):
		return errorHint{"The target returned HTML. Verify the control-plane Connect/gRPC RPC endpoint and port.", "目标返回了 HTML。请核对控制面的 Connect/gRPC RPC 地址和端口。", nil}
	case strings.Contains(message, "non-loopback") && strings.Contains(message, "local_auth"):
		return errorHint{"Require local authentication or bind to a loopback address or the profile socket.", "启用本地认证，或绑定回环地址或配置档套接字。", []string{"--local-auth=true", "--listen 127.0.0.1:<port>", "--listen auto"}}
	case strings.Contains(message, "unresolved") && strings.Contains(message, "placeholder"):
		return errorHint{"Check that agentd-hook-secret-vault is enabled and the secret allows the selected runtime and host.", "确认已启用 agentd-hook-secret-vault，并检查密钥是否允许所选运行时和上游主机。", []string{"agentd secret policy <name>"}}
	case errors.Is(err, syscall.ECONNREFUSED), strings.Contains(message, "connection refused"), strings.Contains(message, "actively refused"),
		strings.Contains(message, "daemon.token"), strings.Contains(message, "read profile daemon token"),
		strings.Contains(message, "dial unix") && strings.Contains(message, "no such file"),
		strings.Contains(message, "dial") && strings.Contains(message, "pipe") && strings.Contains(message, "cannot find"):
		return errorHint{"Start the local daemon and check its profile and endpoint.", "启动本地守护进程并检查配置档与监听地址。", []string{"agentd daemon run --local", "agentd daemon status"}}
	case strings.Contains(message, "auth_expired"), http401.MatchString(message):
		return errorHint{"Check the runtime account or the upstream provider credential.", "检查运行时账号或上游供应商凭据。", []string{"agentd runtime list --level account", "--provider-api-key-env <ENV>", "--provider-api-key-secret <name>"}}
	case strings.Contains(message, "budget_exceeded"), http402.MatchString(message):
		return errorHint{"Check the upstream model gateway quota and budget.", "检查上游模型网关的配额和预算。", nil}
	case strings.Contains(message, "runtime_not_installed"):
		return errorHint{"Check which runtimes are installed and available to this profile.", "检查当前配置档可用的运行时及其安装情况。", []string{"agentd doctor", "agentd runtime list"}}
	default:
		return errorHint{}
	}
}

func (f *globalFlags) writeError(out io.Writer, ui terminalUI, err error) error {
	prefix := ui.text("Error:", "错误:")
	if ui.color {
		prefix = ui.paint(red, "✖ "+prefix)
	}
	hint := f.hint(err)
	var result strings.Builder
	fmt.Fprintln(&result, prefix, plainTerminalText(err.Error()))
	if hint.en != "" {
		label := ui.text("Hint:", "提示:")
		if ui.color {
			label = ui.paint(yellow, "💡 "+label)
		}
		fmt.Fprintln(&result, label, ui.text(hint.en, hint.zh))
		for _, command := range hint.commands {
			fmt.Fprintln(&result, " ", ui.paint(bold, command))
		}
	}
	_, writeErr := io.WriteString(out, result.String())
	return writeErr
}
