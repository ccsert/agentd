package cli

import (
	"fmt"
	"strings"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

func configureHelp(root *cobra.Command, flags *globalFlags) {
	groups := []struct {
		id, en, zh, commands string
	}{
		{"daemon", "Daemon & Enrollment", "守护进程与接入", "daemon init connect disconnect profile"},
		{"runs", "Runs & Interactive Chat", "任务与交互会话", "run chat watch runs status steer abort cancel compact withdraw answer fork sessions share events"},
		{"workspace", "Workspace & Storage", "工作区与存储", "diff merge-check merge-apply siblings workspace-push workspace-cleanup workspace-restore storage gc"},
		{"runtime", "Runtimes, Plugins & Secrets", "运行时、插件与密钥", "runtime plugin secret capabilities"},
		{"diagnostics", "Diagnostics", "诊断与版本", "diag doctor version"},
	}
	for _, group := range groups {
		root.AddGroup(&cobra.Group{ID: group.id, Title: group.en + ":"})
		for _, cmd := range root.Commands() {
			if strings.Contains(" "+group.commands+" ", " "+cmd.Name()+" ") {
				cmd.GroupID = group.id
			}
		}
	}
	defaultUsage := root.UsageFunc()
	defaultTemplate := root.UsageTemplate()
	root.SetUsageFunc(func(cmd *cobra.Command) error {
		cmd.InitDefaultHelpFlag()
		if flags.language() == english {
			return defaultUsage(cmd)
		}
		replacer := strings.NewReplacer(
			"Usage:", "用法:", "Aliases:", "别名:", "Examples:", "示例:",
			"Available Commands:", "可用命令:", "Additional Commands:", "其他命令:",
			"Global Flags:", "全局标志:", "Flags:", "标志:", "Additional help topics:", "其他帮助主题:",
			"Use \"{{.CommandPath}} [command] --help\" for more information about a command.",
			"使用 \"{{.CommandPath}} [命令] --help\" 查看命令详情。", "[command]", "[命令]",
		)
		var restore []func()
		for i, g := range root.Groups() {
			title := g.Title
			restore = append(restore, func() { g.Title = title })
			g.Title = groups[i].zh + ":"
		}
		for _, child := range cmd.Commands() {
			short := child.Short
			restore = append(restore, func() { child.Short = short })
			child.Short = commandDescription(child, chinese)
		}
		localizeFlag := func(f *pflag.Flag) {
			usage := f.Usage
			if zh, ok := flagDescriptions[usage]; ok {
				restore = append(restore, func() { f.Usage = usage })
				f.Usage = zh
			} else if f.Name == "help" {
				restore = append(restore, func() { f.Usage = usage })
				f.Usage = "显示 " + cmd.Name() + " 的帮助"
			}
		}
		cmd.LocalFlags().VisitAll(localizeFlag)
		cmd.InheritedFlags().VisitAll(localizeFlag)
		defer func() {
			for i := len(restore) - 1; i >= 0; i-- {
				restore[i]()
			}
		}()
		cmd.SetUsageTemplate(replacer.Replace(defaultTemplate))
		defer cmd.SetUsageTemplate("")
		return defaultUsage(cmd)
	})
	root.SetHelpFunc(func(cmd *cobra.Command, _ []string) {
		l := flags.language()
		description := cmd.Long
		if description == "" {
			description = commandDescription(cmd, l)
		} else if l == chinese {
			description = l.text(description, longDescriptions[cmd.CommandPath()])
			if description == "" {
				description = commandDescription(cmd, l)
			}
		}
		if description != "" {
			_, _ = fmt.Fprint(cmd.OutOrStdout(), description, "\n\n")
		}
		_, _ = fmt.Fprint(cmd.OutOrStdout(), cmd.UsageString())
	})
}

func commandDescription(cmd *cobra.Command, l language) string {
	if l == chinese {
		if description, ok := commandDescriptions[strings.TrimPrefix(cmd.CommandPath(), "agentd ")]; ok {
			return description
		}
		if cmd.Name() == "help" {
			return "查看命令帮助"
		}
	}
	return cmd.Short
}

var longDescriptions = map[string]string{
	"agentd":         "agentd 将本地或共享的编码 Agent CLI（Codex、Claude Code、OpenCode、ACP 运行时和多语言 gRPC 插件）接入控制面或本地 SDK。",
	"agentd connect": "使用 --enroll-token 通过 EnrollMachine RPC 入网，或使用 --machine-token 绑定预发放的机器令牌。使用 --install-service 可安装后台服务。",
}

var commandDescriptions = map[string]string{
	"init":                  "初始化本机或控制面配置档",
	"diag":                  "查看配置档诊断或指定任务的脱敏诊断",
	"run inspect":           "查看任务状态、未决交互和生效策略",
	"agentd":                "通用 AI Agent 执行微内核、守护进程与命令行工具",
	"daemon":                "运行或管理 agentd 后台服务",
	"daemon run":            "前台运行守护进程，提供本地 API 和可选的控制面隧道",
	"daemon install":        "为当前用户安装操作系统后台服务",
	"daemon uninstall":      "卸载当前配置档的后台服务",
	"daemon status":         "查看后台服务和守护进程状态",
	"daemon logs":           "查看或实时跟踪守护进程日志",
	"connect":               "将当前配置档接入远程控制面",
	"disconnect":            "断开控制面连接并删除本地令牌",
	"profile":               "查看配置档与隔离路径",
	"profile show":          "输出解析后的配置档",
	"run":                   "启动本地任务并跟踪首轮执行",
	"chat":                  "启动本地多轮交互会话",
	"watch":                 "回放并跟踪任务或事件流",
	"runs":                  "列出运行中和历史任务",
	"runs list":             "列出运行中和历史任务",
	"status":                "查看守护进程或指定任务的状态",
	"steer":                 "向本地任务发送输入",
	"abort":                 "中止本地任务的当前轮次",
	"cancel":                "停止本地任务并结束会话",
	"compact":               "压缩本地任务的上下文",
	"effort":                "设置空闲会话的推理档位并回读确认",
	"withdraw":              "撤回本地任务的排队输入",
	"answer":                "回复本地任务的交互请求",
	"fork":                  "从已有任务派生原生会话",
	"sessions":              "列出运行时的原生会话",
	"share":                 "修改本地任务的协作模式",
	"events":                "实时跟踪守护进程事件",
	"diff":                  "查看任务的工作区变更",
	"merge-check":           "检查工作区能否无冲突合并",
	"merge-apply":           "应用已检查的工作区合并",
	"siblings":              "列出同一工作区组的任务",
	"workspace-push":        "将已完成任务的提交推送至指定授权分支并核对远端 SHA",
	"workspace-cleanup":     "清理已结束任务的托管工作树",
	"workspace-restore":     "恢复工作区快照",
	"storage":               "查看托管制品并传输工作区快照",
	"storage list":          "列出托管制品和磁盘用量",
	"storage snapshots":     "列出工作区快照",
	"storage snapshot":      "创建或导出工作区快照",
	"storage import":        "导入工作区快照归档",
	"storage export":        "导出已存储的工作区快照",
	"gc":                    "回收过期任务、工作树和缓存",
	"runtime":               "发现并探测内置、清单和插件运行时",
	"runtime list":          "列出已注册运行时及探测结果",
	"runtime inventory":     "查询原生技能、命令、MCP 服务和工具清单",
	"plugin":                "管理本地插件",
	"plugin list":           "列出本地插件和清单",
	"plugin verify":         "校验本地插件文件、元数据及选项",
	"plugin inspect":        "查看本地插件详情",
	"plugin install":        "安装本地插件二进制或归档",
	"plugin rollback":       "恢复上一版插件",
	"plugin enable":         "在当前配置档启用插件",
	"plugin disable":        "在当前配置档停用插件",
	"plugin remove":         "移除当前插件安装",
	"plugin options":        "管理配置档的插件选项",
	"plugin options list":   "列出选项定义与生效状态",
	"plugin options set":    "设置插件选项，密钥通过标准输入提供",
	"plugin options unset":  "删除插件选项覆盖值",
	"plugin reload":         "重载守护进程插件并等待旧实例退出",
	"secret":                "管理本地配置档的 Vault 密钥",
	"secret set":            "在当前配置档的 Vault 中保存新密钥",
	"secret rotate":         "替换现有密钥的值",
	"secret list":           "列出密钥元数据",
	"secret inspect":        "查看密钥元数据与授权范围",
	"secret reveal":         "将密钥值输出到标准输出",
	"secret rm":             "从 Vault 删除密钥",
	"secret tokenize":       "将文本中的密钥替换为具名占位符",
	"secret export-magpie":  "导出 Magpie 密钥规则",
	"capabilities":          "查看守护进程当前生效的能力和策略",
	"doctor":                "检查配置档、工具、运行时与守护进程连接",
	"version":               "显示 agentd 版本信息",
	"completion":            "生成 Shell 补全脚本",
	"completion bash":       "生成 Bash 补全脚本",
	"completion zsh":        "生成 Zsh 补全脚本",
	"completion fish":       "生成 Fish 补全脚本",
	"completion powershell": "生成 PowerShell 补全脚本",
}

var flagDescriptions = map[string]string{
	"profile scenario: local | control-plane":           "配置档场景：local | control-plane",
	"control-plane HTTP(S) endpoint for initialization": "初始化使用的控制面 HTTP(S) 地址",
	"isolated profile name":                             "隔离的配置档名称",
	"optional config.yaml override path":                "指定 config.yaml 配置文件路径",
	"daemon endpoint (host:port, HTTP(S), unix://, npipe://, or auto, defaults to AGENTD_ENDPOINT or profile)": "守护进程地址（host:port、HTTP(S)、unix://、npipe:// 或 auto；默认使用 AGENTD_ENDPOINT 或配置档）",
	"daemon Bearer token (defaults to AGENTD_LOCAL_TOKEN, AGENTD_RUN_TOKEN, or the local profile token)":       "守护进程 Bearer 令牌（默认使用 AGENTD_LOCAL_TOKEN、AGENTD_RUN_TOKEN 或配置档令牌）",
	"output machine-readable JSON":                                                   "输出机器可读的 JSON",
	"display language: auto | zh | en (AGENTD_LANG)":                                 "显示语言：auto | zh | en（AGENTD_LANG）",
	"terminal color: auto | always | never":                                          "终端颜色：auto | always | never",
	"disable outbound control-plane tunnel and serve local API only":                 "关闭控制面出站隧道，仅提供本地 API",
	"listen endpoint (host:port, unix://, npipe://, or auto for the profile socket)": "监听地址（host:port、unix://、npipe:// 或配置档套接字 auto）",
	"require the profile's local Bearer token":                                       "要求提供当前配置档的本地 Bearer 令牌",
	"number of recent lines to print (0 starts at the end)":                          "显示最近的行数（0 表示从末尾开始）",
	"follow new log lines":                                                           "实时跟踪新日志",
	"probe depth: local | account | models":                                          "探测深度：local | account | models",
	"probe runtime account and handshake health":                                     "探测运行时账号及握手状态",
	"one-time enrollment token issued by the control plane":                          "由控制面签发的一次性入网令牌",
	"pre-issued long-lived control-plane machine Bearer token":                       "预发放的长期机器 Bearer 令牌",
	"bind --machine-token offline without verifying it with the control plane":       "离线绑定 --machine-token，跳过控制面校验",
	"human-friendly machine display name sent during enrollment":                     "入网时提交的机器显示名称",
	"trust tier override: personal | shared_isolated":                                "信任级别：personal | shared_isolated",
	"local sync mode override: off | metadata_usage | full_redacted":                 "本地同步模式：off | metadata_usage | full_redacted",
	"remote dispatch mode override: disabled | isolated_only | allow_all":            "远程派发模式：disabled | isolated_only | allow_all",
	"machine label key=value (repeatable)":                                           "机器标签 key=value，可重复指定",
	"also install the agentd OS background service for this profile":                 "同时为该配置档安装后台服务",
	"keep control_plane_endpoint in config.yaml and only delete the stored token":    "保留 config.yaml 中的 control_plane_endpoint，仅删除本地令牌",
	"runtime ID":                          "运行时 ID",
	"initial prompt":                      "首条提示词",
	"model ID":                            "模型 ID",
	"reasoning effort":                    "推理强度",
	"system instructions":                 "系统指令",
	"native session handle to resume":     "要续接的原生会话标识",
	"local workspace directory":           "本地工作区目录",
	"actor ID for input attribution":      "输入归属的操作者 ID",
	"interaction mode: unattended | host": "交互模式：unattended | host",
	"leave the run active in the daemon after exiting chat": "退出聊天后在守护进程中保留任务",
	"run ID":                           "任务 ID",
	"stream ID":                        "事件流 ID",
	"start after this sequence number": "从指定序号之后开始",
	"follow live records after replay": "回放后继续跟踪实时记录",
	"reveal locally stored secret values in the output":                                 "在输出中还原本地 Vault 保存的密钥值",
	"create a Git worktree from --workdir":                                              "从 --workdir 创建 Git 工作树",
	"allow a shadow Git worktree for a non-Git directory":                               "允许为非 Git 目录创建 Shadow Git 工作树",
	"local sync mode: off | metadata_usage | full_redacted (defaults to daemon policy)": "本地同步模式：off | metadata_usage | full_redacted（默认遵循守护进程策略）",
	"model provider base URL":                                                           "模型供应商的基础 URL",
	"model API: openai_chat | openai_responses | anthropic_messages":                    "模型 API：openai_chat | openai_responses | anthropic_messages",
	"read the model API key from a local environment variable":                          "从本地环境变量读取模型 API 密钥",
	"resolve the model API key from a vault alias":                                      "从 Vault 别名解析模型 API 密钥",
	"follow events for the initial turn":                                                "跟踪首轮事件",
	"gracefully close the run when the initial watched turn finishes":                   "跟踪的首轮结束后正常关闭任务",
	"input text": "输入文本",
	"delivery mode: now | after_turn | when_idle | interrupt":        "投递模式：now | after_turn | when_idle | interrupt",
	"close an idle session cleanly preserving its last turn outcome": "结束空闲会话并保留上一轮结果",
	"filter by workspace group":                                      "按工作区组筛选",
	"filter by working directory":                                    "按工作目录筛选",
	"resume from a previous page's cursor":                           "使用上一页的游标继续",
	"maximum runs per page":                                          "每页最多返回的任务数",
	"maximum sessions per page":                                      "每页最多返回的会话数",
	"include daemon plugin generations":                              "显示守护进程中的插件实例",
	"include the unified diff":                                       "附带统一格式的补丁",
	"target base ref":                                                "目标基础引用",
	"apply a clean merge to the original local path":                 "无冲突时将合并应用到原本的本地路径",
	"preview garbage collection":                                     "预览垃圾回收结果",
	"prune eligible worktrees":                                       "清理符合条件的工作树",
	"filter by tag":                                                  "按标签筛选",
	"filter by run ID":                                               "按任务 ID 筛选",
	"include cleaned artifacts":                                      "包含已清理的制品",
	"limit results (0 uses the daemon default)":                      "限制结果数量（0 使用守护进程默认值）",
	"show output in json format":                                     "输出机器可读的 JSON",
	"Docker workspace container image":                               "Docker 工作区容器镜像",
	"Docker workspace network mode: none | bridge":                   "Docker 工作区网络模式：none 或 bridge",
	"Git worktree base ref":                                          "Git 工作树的基础引用",
	"Git worktree checkout branch":                                   "Git 工作树的检出分支",
	"MCP server name=https://host/path, name=stdio:command,arg, or @file.json (repeatable)": "MCP 服务器，格式为 name=https://host/path、name=stdio:command,arg 或 @file.json，可重复指定",
	"actor ID for answer attribution":                                  "应答归属的操作者 ID",
	"agent visibility: off | siblings_readonly | siblings_collaborate": "Agent 可见性：off、siblings_readonly 或 siblings_collaborate",
	"alias for --repo-url":                                             "--repo-url 的别名",
	"alias for --workdir":                                              "--workdir 的别名",
	"allow a host (repeatable)":                                        "允许的主机，可重复指定",
	"allow a runtime ID (repeatable)":                                  "允许运行时 ID，可重复指定",
	"allow removal of a dirty managed worktree":                        "允许移除存在未提交更改的托管工作树",
	"also delete the managed branch":                                   "同时删除托管分支",
	"also remove archived plugin versions":                             "同时删除归档的插件版本",
	"approve the request":                                              "批准请求",
	"artifact kind: worktree | shadow_repo | skill_projection | runtime_config | staging | snapshot": "制品类型：worktree、shadow_repo、skill_projection、runtime_config、staging 或 snapshot",
	"artifact status: active | retained | archived | cleaned | orphan":                               "制品状态：active、retained、archived、cleaned 或 orphan",
	"attach a file reference (repeatable)":                                                           "附加文件引用，可重复指定",
	"branch name for the restored workspace":                                                         "恢复后工作区的分支名",
	"collaboration mode: local_only | shared":                                                        "协作模式：local_only 或 shared",
	"collaboration mode: local_only | shared (defaults to daemon policy)":                            "协作模式：local_only 或 shared（默认遵循守护进程策略）",
	"command ID (default: generated UUIDv7)":                                                         "命令 ID（默认生成 UUIDv7）",
	"create a Git worktree with detached HEAD":                                                       "创建分离 HEAD 的 Git 工作树",
	"deny the request": "拒绝请求",
	"destination file (default: metadata JSON on stdout)":                              "目标文件（默认将元数据 JSON 写入标准输出）",
	"destination or existing path for a Git worktree":                                  "创建或复用 Git 工作树的路径",
	"destination workspace directory on the daemon host":                               "守护进程主机上的目标工作区目录",
	"disable collaboration (local_only)":                                               "禁用协作（local_only）",
	"enable collaboration (shared)":                                                    "启用协作（shared）",
	"enable the plugin for the current profile":                                        "在当前配置档启用插件",
	"environment variable name (default: derived from secret name)":                    "环境变量名（默认从密钥名推导）",
	"expected SHA-256 of the downloaded archive":                                       "下载归档的预期 SHA-256",
	"expected SHA-256 of the plugin binary":                                            "插件二进制的预期 SHA-256",
	"export a verified snapshot archive to this local file":                            "将已校验的快照归档导出到此本地文件",
	"external workspace driver name":                                                   "外置工作区驱动名称",
	"external workspace option key=value (repeatable)":                                 "外置工作区选项 key=value，可重复指定",
	"fail the run if output schema validation fails":                                   "输出未通过模式校验时将任务标记为失败",
	"filter by authorized runtime ID":                                                  "按授权的运行时 ID 筛选",
	"filter by origin: local | control_plane":                                          "按来源筛选：local 或 control_plane",
	"filter by run state (repeat or comma-separate, e.g. running,succeeded)":           "按任务状态筛选，可重复指定或使用逗号分隔，如 running,succeeded",
	"filter by session ID":                                                             "按会话 ID 筛选",
	"follow events (by default, when a prompt or attachment is provided)":              "跟踪事件（提供提示词或附件时默认启用）",
	"force-kill the runtime process group":                                             "强制终止运行时进程组",
	"free-text answer":                                                                 "自由文本应答",
	"host interaction timeout in seconds (0 uses daemon policy)":                       "宿主交互超时秒数（0 遵循守护进程策略）",
	"idle timeout in seconds (0 uses daemon policy)":                                   "空闲超时秒数（0 遵循守护进程策略）",
	"include secret values in the destination file (requires --out)":                   "在目标文件中包含密钥值（需要 --out）",
	"initial input ID":                                                                 "首条输入 ID",
	"input ID (default: generated UUIDv7)":                                             "输入 ID（默认生成 UUIDv7）",
	"local sync mode: off | metadata_usage | full_redacted":                            "本地同步模式：off、metadata_usage 或 full_redacted",
	"local workspace directory override":                                               "覆盖本地工作区目录",
	"logical URI for the snapshot":                                                     "快照逻辑 URI",
	"logical run ID":                                                                   "逻辑任务 ID",
	"logical session ID":                                                               "逻辑会话 ID",
	"maximum number of sibling runs":                                                   "最多返回的同组任务数",
	"maximum patch size in bytes (0 uses the daemon default)":                          "补丁大小上限，单位为字节（0 使用守护进程默认值）",
	"maximum time to drain old generations (whole seconds)":                            "旧插件实例等待排空的最长时间（整数秒）",
	"merged tree SHA from merge-check (required)":                                      "merge-check 返回的合并树 SHA（必填）",
	"minimum run age (0 uses the daemon default)":                                      "任务的最短保留时间（0 使用守护进程默认值）",
	"model ID override":                                                                "覆盖模型 ID",
	"model provider ID (defaults to custom with --provider-base-url)":                  "模型供应商 ID（使用 --provider-base-url 时默认为 custom）",
	"model provider header Key=Value (repeatable)":                                     "模型供应商请求头 Key=Value，可重复指定",
	"option key for stdin input":                                                       "从标准输入读取值的选项键",
	"optional instructions for context compaction":                                     "可选的上下文压缩指令",
	"output schema as inline JSON or @file":                                            "输出模式，使用内联 JSON 或 @file",
	"path to the package manifest":                                                     "软件包清单文件路径",
	"presigned snapshot download URL":                                                  "预签名快照下载 URL",
	"presigned snapshot upload URL":                                                    "预签名快照上传 URL",
	"read the exact secret bytes from a regular file":                                  "从普通文件读取原始密钥字节",
	"read the option value from stdin":                                                 "从标准输入读取选项值",
	"read the secret value from stdin":                                                 "从标准输入读取密钥值",
	"reason for aborting the turn":                                                     "中止轮次的原因",
	"reason for stopping the run":                                                      "停止任务的原因",
	"reasoning effort override":                                                        "覆盖推理强度",
	"reference run ID (defaults to AGENTD_RUN_ID)":                                     "参考任务 ID（默认使用 AGENTD_RUN_ID）",
	"remote skill as name[@version]=url#sha256 (repeatable)":                           "远程技能，格式为 name[@version]=url#sha256，可重复指定",
	"remove the managed branch when cleaning up the worktree":                          "清理工作树时删除托管分支",
	"read credential reference for a Git worktree":                                     "Git 工作树的只读凭据引用",
	"profile credential reference for publishing":                                      "当前配置档的推送凭据引用",
	"full commit SHA observed at Run completion":                                       "任务完成时的完整提交 SHA",
	"exact remote branch under refs/heads/":                                            "refs/heads/ 下的完整远端分支名",
	"repository URL for a Git worktree":                                                "用于 Git 工作树的仓库 URL",
	"request a vault secret by name (repeatable)":                                      "按名称申请 Vault 密钥，可重复指定",
	"restore this workspace snapshot before starting":                                  "启动前恢复指定工作区快照",
	"restore with detached HEAD":                                                       "以分离 HEAD 的方式恢复",
	"retry key (default: generated UUIDv7)":                                            "重试幂等键（默认生成 UUIDv7）",
	"return immediately after starting the fork":                                       "启动派生任务后立即返回",
	"run ID associated with the snapshot":                                              "快照关联的任务 ID",
	"secret description":                                                               "密钥描述",
	"secret tag (repeatable)":                                                          "密钥标签，可重复指定",
	"select an option (repeatable)":                                                    "选择一个选项，可重复指定",
	"shared shadow Git base snapshot ID":                                               "共享的 Shadow Git 基础快照 ID",
	"skill directory, Markdown file, or profile skill name (repeatable)":               "技能目录、Markdown 文件或配置档内的技能名，可重复指定",
	"snapshot ID to assign":                                                            "要分配的快照 ID",
	"snapshot retention duration (defaults to daemon policy)":                          "快照保留时长（默认遵循守护进程策略）",
	"snapshot storage driver":                                                          "快照存储驱动",
	"snapshot the workspace before cleanup":                                            "清理前为工作区创建快照",
	"store recognized credentials and replace them with placeholders":                  "保存识别出的凭据，并用占位符替换",
	"store recognized secrets and replace them with placeholders before sending input": "发送输入前保存识别出的密钥，并用占位符替换",
	"system instructions override":                                                     "覆盖系统指令",
	"text file (default: stdin)":                                                       "文本文件（默认使用标准输入）",
	"tool activity idle timeout in seconds (0 uses daemon policy)":                     "工具活动空闲超时秒数（0 遵循守护进程策略）",
	"transfer header Key=Value (repeatable)":                                           "传输请求头 Key=Value，可重复指定",
	"upload chunk size in bytes (up to 4 MiB)":                                         "上传分块大小，单位为字节（最多 4 MiB）",
	"use an existing Git worktree at --worktree-path or --workdir (defaults to the current directory)": "复用 --worktree-path 或 --workdir 指定的现有 Git 工作树（默认当前目录）",
	"working directory inside the Docker container":                                                    "Docker 容器内的工作目录",
	"workspace driver to restore with":                                                                 "用于恢复的工作区驱动",
	"workspace group (defaults to AGENTD_WORKSPACE_GROUP)":                                             "工作区组（默认使用 AGENTD_WORKSPACE_GROUP）",
	"workspace group for this run":                                                                     "本次任务的工作区组",
	"workspace snapshot storage driver":                                                                "工作区快照存储驱动",
	"worktree cleanup policy: keep (default) | on_success | always":                                    "工作树清理策略：keep（默认）、on_success 或 always",
	"write the stored bytes exactly":                                                                   "原样输出已保存的字节",
}
