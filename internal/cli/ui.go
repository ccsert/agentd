package cli

import (
	"io"
	"os"
	"regexp"
	"strconv"
	"strings"

	"github.com/mattn/go-isatty"
	"github.com/spf13/cobra"
)

type uiStyle string

const (
	bold   uiStyle = "1"
	dim    uiStyle = "2"
	green  uiStyle = "32"
	cyan   uiStyle = "36"
	yellow uiStyle = "33"
	red    uiStyle = "31"
)

type terminalUI struct {
	language
	color       bool
	interactive bool
}

func isTerminal(stream any) bool {
	f, ok := stream.(*os.File)
	return ok && (isatty.IsTerminal(f.Fd()) || isatty.IsCygwinTerminal(f.Fd()))
}

func colorMode(mode string, explicit bool, getenv func(string) string) string {
	if explicit {
		return mode
	}
	if getenv("NO_COLOR") != "" {
		return "never"
	}
	if force := getenv("CLICOLOR_FORCE"); force != "" && force != "0" {
		return "always"
	}
	return "auto"
}

func terminalColor(mode string, tty, jsonOut bool, getenv func(string) string) bool {
	if jsonOut || mode == "never" {
		return false
	}
	if mode == "always" {
		return true
	}
	return tty && getenv("NO_COLOR") == "" && getenv("TERM") != "dumb"
}

func (f *globalFlags) ui(w io.Writer) terminalUI {
	tty := isTerminal(w)
	mode := colorMode(f.color, f.colorSet, os.Getenv)
	return terminalUI{f.language(), terminalColor(mode, tty, f.jsonOut, os.Getenv), !f.jsonOut && tty}
}

func (f *globalFlags) outputUI(cmd *cobra.Command) terminalUI {
	return f.ui(cmd.OutOrStdout())
}

func (ui terminalUI) paint(style uiStyle, text string) string {
	if !ui.color || style == "" || text == "" {
		return text
	}
	return "\x1b[" + string(style) + "m" + text + "\x1b[0m"
}

// Remove CSI, OSC, and other escape sequences from text supplied by a runtime,
// RPC peer or local configuration before adding CLI-owned terminal styling.
var ansiSequence = regexp.MustCompile("\x1b(?:\\[[0-?]*[ -/]*[@-~]|\\][^\x07\x1b]*(?:\x07|\x1b\\\\)|[PX^_][^\x1b]*\x1b\\\\|[ -/]*[0-~])|\x1b")

func plainTerminalText(s string) string { return ansiSequence.ReplaceAllString(s, "") }

func (ui terminalUI) status(value string) string {
	value = textCell(value)
	key := strings.ToLower(strings.TrimPrefix(strings.TrimPrefix(value, "RUN_STATE_"), "FAILURE_CODE_"))
	var style uiStyle
	var mark string
	switch key {
	case "succeeded", "running", "connected", "authenticated", "installed", "true", "valid", "pass", "ok", "active", "retained":
		style, mark = green, "✓"
	case "starting", "queued", "claimed", "streaming", "started":
		style, mark = cyan, "◉"
	case "waiting_interaction", "awaiting_interaction", "waiting_approval", "not_probed", "dirty", "warn", "draining", "stopping", "orphan", "unknown":
		style, mark = yellow, "▲"
	case "failed", "cancelled", "unknown_reconciling", "auth_expired", "budget_exceeded", "unauthenticated", "probe_failed", "disconnected", "unreachable", "invalid", "fail", "runtime_not_installed":
		style, mark = red, "✖"
	case "false", "unspecified", "cleaned", "archived", "not_installed", "stopped":
		style = dim
	}
	if zh := statusChinese[key]; zh != "" {
		value = ui.text(value, zh)
	}
	if ui.color && mark != "" {
		value = mark + " " + value
	}
	return ui.paint(style, value)
}

var statusChinese = map[string]string{
	"succeeded": "已成功", "running": "运行中", "connected": "已连接", "authenticated": "已认证",
	"installed": "已安装", "true": "是", "valid": "有效", "ok": "正常", "pass": "通过",
	"active": "活跃", "retained": "已保留", "starting": "启动中", "queued": "排队中", "claimed": "已认领", "streaming": "传输中", "started": "已开始",
	"waiting_interaction": "等待交互", "awaiting_interaction": "等待交互", "waiting_approval": "等待审批",
	"not_probed": "未探测", "dirty": "有未提交更改", "warn": "警告", "draining": "排空中", "stopping": "停止中",
	"failed": "失败", "cancelled": "已取消", "unknown_reconciling": "状态待核对", "auth_expired": "认证已过期",
	"budget_exceeded": "超出预算", "unauthenticated": "未认证", "probe_failed": "探测失败", "disconnected": "未连接",
	"unreachable": "不可达", "invalid": "无效", "fail": "失败", "runtime_not_installed": "运行时未安装",
	"false": "否", "unspecified": "未指定", "cleaned": "已清理", "archived": "已归档",
	"pending": "待处理", "preparing": "准备中", "cancelling": "正在取消", "not_installed": "未安装",
	"unknown": "未知", "stopped": "已停止", "orphan": "孤儿制品", "enqueued": "已排队",
}

func (ui terminalUI) health(reachable bool) string {
	if reachable {
		return ui.status("true")
	}
	if ui.color {
		return ui.status("unreachable")
	}
	return ui.status("false")
}

func (ui terminalUI) connection(connected bool) string {
	if ui.color {
		if connected {
			return ui.status("connected")
		}
		return ui.status("disconnected")
	}
	if connected {
		return ui.status("true")
	}
	return ui.status("false")
}

func (ui terminalUI) dirty(dirty bool) string {
	if dirty && ui.color {
		return ui.paint(yellow, "▲ "+ui.text("true", "是"))
	}
	if dirty {
		return ui.status("true")
	}
	return ui.status("false")
}

func (ui terminalUI) boolean(value bool) string { return ui.status(strconv.FormatBool(value)) }
