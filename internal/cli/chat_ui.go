package cli

import (
	"fmt"
	"io"
	"os"
	"strings"
	"sync"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

const chatShortcuts = "/steer  /abort  /detach  /help  /quit"

func writeChatBanner(out io.Writer, ui terminalUI, spec *agentdv1.RunSpec, started *agentdv1.StartRunResponse) error {
	t := uiTable{ui: ui}
	t.row(ui.paint(bold, ui.text("agentd chat", "agentd 交互会话")))
	t.field(ui.text("Runtime", "运行时"), textCell(spec.GetRuntimeId()))
	if model := spec.GetModel(); model != "" {
		t.field(ui.text("Model", "模型"), textCell(model))
	}
	workspace := spec.GetWorkspace()
	workdir := textCell(workspace.GetLocalPath())
	if workdir == "" {
		workdir = ui.text("daemon default", "守护进程默认路径")
	}
	mode := ui.text("profile default", "配置档默认模式")
	if workspace.GetMode() != agentdv1.WorkspaceMode_WORKSPACE_MODE_UNSPECIFIED {
		mode = strings.ToLower(strings.TrimPrefix(workspace.GetMode().String(), "WORKSPACE_MODE_"))
		switch workspace.GetMode() {
		case agentdv1.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR:
			mode = ui.text(mode, "本地目录")
		case agentdv1.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE:
			mode = ui.text(mode, "Git 工作树")
		case agentdv1.WorkspaceMode_WORKSPACE_MODE_DOCKER:
			mode = ui.text(mode, "Docker 容器")
		}
	}
	t.field(ui.text("Workdir", "工作目录"), workdir)
	t.field(ui.text("Workspace mode", "工作区模式"), mode)
	t.field("run_id", ui.paint(dim, textCell(started.GetRunId())))
	t.row(ui.paint(dim, chatShortcuts))
	return t.writeTo(out)
}

func writeChatHelp(out io.Writer, ui terminalUI) error {
	t := uiTable{ui: ui}
	t.header(ui.text("Chat commands", "聊天命令"), ui.text("Action", "说明"))
	for _, row := range [][3]string{
		{"/steer <text>", "Send input to the active turn", "向当前轮次发送输入"},
		{"/interrupt <text>", "Interrupt the active turn and send input", "打断当前轮次并发送输入"},
		{"/abort [reason]", "Abort the active turn", "中止当前轮次"},
		{"/answer <request_id> approve|deny [text]", "Respond to an interaction request", "回复交互请求"},
		{"/detach", "Leave the run active in the daemon", "退出聊天并保留后台任务"},
		{"/help", "Show chat commands", "显示聊天命令"},
		{"/quit, /exit", "Exit chat (retain the run with --keep-alive)", "退出聊天（使用 --keep-alive 时保留任务）"},
	} {
		t.row(ui.paint(bold, row[0]), ui.text(row[1], row[2]))
	}
	return t.writeTo(out)
}

func writeChatReceipt(out io.Writer, ui terminalUI, result *agentdv1.CommandResult, inputID string) error {
	if !ui.interactive && ui.language != chinese {
		return writeHumanReceipt(out, result, inputID)
	}
	if result == nil {
		return fmt.Errorf("%s", ui.text("daemon returned no command receipt", "守护进程未返回命令回执"))
	}
	label := ui.paint(red, ui.text("Rejected", "未接受"))
	if result.GetAccepted() {
		label = ui.paint(green, ui.text("Accepted", "已接受"))
	}
	line := label + "  " + ui.status(deliveryStatus(result))
	if inputID != "" {
		line += "  " + ui.paint(dim, "input_id="+textCell(inputID))
	}
	if failure := result.GetFailure(); failure != nil {
		line += "  " + ui.status(failure.GetCode().String()) + " " + textCell(failure.GetMessage())
	}
	_, err := fmt.Fprintln(out, line)
	return err
}

// The canonical terminal still handles input editing and echo. Keep the prompt
// on its own line when an asynchronous record arrives, then redraw at a turn
// boundary if the user is still waiting to enter a line.
type chatConsole struct {
	mu      sync.Mutex
	prompt  io.Writer
	label   string
	waiting bool
	visible bool
}

func newChatConsole(in io.Reader, terminal io.Writer, ui terminalUI) *chatConsole {
	c := &chatConsole{}
	if ui.interactive && isTerminal(in) {
		c.prompt, c.label = terminal, ui.paint(cyan, "› ")
	}
	return c
}

func sameTerminal(left, right io.Writer) bool {
	a, okA := left.(*os.File)
	b, okB := right.(*os.File)
	if !okA || !okB {
		return false
	}
	ai, err := a.Stat()
	if err != nil {
		return false
	}
	bi, err := b.Stat()
	return err == nil && os.SameFile(ai, bi)
}

func (c *chatConsole) beginInput() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.waiting = true
	return c.showPrompt()
}

func (c *chatConsole) endInput() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.waiting, c.visible = false, false
}

func (c *chatConsole) showPrompt() error {
	if c.prompt == nil || !c.waiting || c.visible {
		return nil
	}
	_, err := io.WriteString(c.prompt, c.label)
	c.visible = err == nil
	return err
}

func (c *chatConsole) redraw() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.showPrompt()
}

type chatOutput struct {
	out          io.Writer
	console      *chatConsole
	sharesPrompt bool
}

func (w chatOutput) Write(p []byte) (int, error) {
	c := w.console
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.visible && w.sharesPrompt {
		if _, err := io.WriteString(c.prompt, "\n"); err != nil {
			return 0, err
		}
		c.visible = false
	}
	return w.out.Write(p)
}
