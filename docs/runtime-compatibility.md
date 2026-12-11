# Runtime 兼容性矩阵

> **最近更新**：`agentd v0.19.0`
>
> 上游 AI 编程 CLI（Codex、Claude Code、Pi、OpenCode、Cursor 及各类 ACP 客户端）的协议、事件格式、认证机制与模型路由持续演进。本文档严格区分 **已通过真实 CLI 验证** 与 **仅通过模拟协议测试** 的组合，帮助编排方在接入前准确评估风险与边界。

---

## 一、状态分级标准

| 状态标识 | 含义 | 适用说明 |
| --- | --- | --- |
| **`Verified`** | 已通过真实 CLI + 真实模型推理端到端验证 | 在指定 OS 与 CLI 版本下完成真实会话、工具/工作区、隔离模型网关与失败分类验收 |
| **`Simulated`** | 已通过模拟协议进程与 `-race` 自动化单测 | 驱动解析、握手、竞态、进程组回收与错误归类均通过 Go 自动化测试，但该 OS / CLI 组合尚未完成真实二进制端到端验证 |
| **`Experimental`** | 已实现基础适配，但上游协议或边界仍在变动 | 可能因上游 CLI 版本差异出现事件字段或能力协商漂移，生产接入前需自测固定版本 |
| **`Unsupported`** | 上游 CLI 原生不支持或被安全边界显式拒绝 | `agentd` 启动前主动返回 `FAILURE_CODE_UNSUPPORTED_OPTION`（并在 `RuntimeCapabilities.refused_options` 声明），绝不静默忽略 |

---

## 二、内置 13 个 Runtime 与跨平台验证矩阵

| Runtime ID | 协议族 | 可执行命令 | macOS | Linux | Windows | 已实测 CLI 版本与验收范围 |
| --- | --- | --- | --- | --- | --- | --- |
| **`codex`** | `codex` | `codex app-server` | **`Verified`** | `Simulated` | `Simulated` | `codex-cli 0.174.0-alpha.17`：宿主机原生登录、Bifrost `/openai/v1/responses`、Worktree 改码与 `diff_stats`、Host 交互审批、严格 `output_schema`、Skill 回执 |
| **`claude`** | `claude` | `claude -p --output-format stream-json` | **`Verified`** | `Simulated` | `Simulated` | `Claude Code 2.1.331`：Bifrost `/anthropic/v1/messages`、真实工具调用（`Read`）、严格 `output_schema`、`401` 有界快速失败、`402` 预算耗尽分类 |
| **`pi`** | `pi` | `pi --mode rpc` | **`Verified`** | `Simulated` | `Simulated` | `Pi 0.84.1`：Bifrost `/openai/v1/chat/completions`、两轮 `when_idle` 保活与优雅收口、环境变量引用零明文密钥、`401`/`402`/`429` 分类 |
| **`opencode`** | `acp` | `opencode acp` | **`Verified`** | `Simulated` | `Simulated` | `OpenCode 1.17.18`：Bifrost `/openai/v1/chat/completions`、ACP 推理、`{env:...}` 零明文配置引用 |
| **`cursor`** | `cursor` | `cursor-agent -p --output-format stream-json` | `Simulated` | `Simulated` | `Simulated` | 假进程协议单测覆盖流式输出、`--resume`、无损 `NativeFrame` 与 `procgroup` 回收 |
| **`antigravity`** | `acp` | `agy acp` | `Simulated` | `Simulated` | `Simulated` | 共用 ACP 协议族测试套件；真实能力以运行期 ACP `initialize` 握手回传为准 |
| **`gemini`** | `acp` | `gemini --acp` | `Simulated` | `Simulated` | `Simulated` | 共用 ACP 协议族测试套件；依赖上游 `--acp` 标志与握手能力声明 |
| **`qwen`** | `acp` | `qwen --acp` | `Simulated` | `Simulated` | `Simulated` | 共用 ACP 协议族测试套件；依赖上游 `--acp` 标志与握手能力声明 |
| **`kimi`** | `acp` | `kimi acp` | `Simulated` | `Simulated` | `Simulated` | 共用 ACP 协议族测试套件 |
| **`grok`** | `acp` | `grok agent stdio` | `Simulated` | `Simulated` | `Simulated` | 共用 ACP 协议族测试套件 |
| **`dsh`** | `acp` | `dsh --profile acp` | `Simulated` | `Simulated` | `Simulated` | macOS 真实只读验证 `0.2.2-rc.1` 的版本、ACP 握手和配置目录；模拟验证多轮、续接、取消与 MCP。 |
| **`devin`** | `acp` | `devin acp` | `Simulated` | `Simulated` | `Simulated` | 共用 ACP 协议族测试套件 |
| **`codebuddy`** | `acp` | `codebuddy acp` | `Simulated` | `Simulated` | `Simulated` | 共用 ACP 协议族测试套件 |

> **自定义扩展**：
> - `~/.agentd/runtimes.d/*.yaml`（声明式 ACP 清单）：加载器与协议族为 `Simulated`，实际兼容性取决于目标第三方 ACP CLI。
> - `~/.agentd/plugins/agentd-driver-*`（`hashicorp/go-plugin` gRPC 插件）：插件装载、健康检查、SHA-256 白名单 fail-closed 与排空热重载为 `Simulated`（含多语言示例），具体能力由插件 `Manifest` 自报。

---

## 原生发现与执行协议

- OpenCode 使用 `models --pure`、`providers list --pure` 与已解析配置。Gemini 使用 JSON 模型目录和配置，Kimi 使用 `provider list`，Antigravity 使用 `models`、`usage` 和本机选项，Grok 使用 `models` 并保留 ACP 模型元数据。
- OpenCode 的原生运行命令、Gemini 和 Kimi 的 headless 流、Grok 的单轮流输出适合单次运行。Antigravity 的原生 NDJSON 可以送入多轮消息，但本轮没有确认进程内的按轮取消和每会话 MCP。已有 ACP 连接为这些运行时提供持续会话、会话能力协商和取消入口。
- DeepSeek Harness 原生 headless JSON 会在单个任务结束后退出。ACP Profile 支持连续轮次、会话续接与独立取消，并在握手中声明 HTTP MCP。`--profile acp --dump-config` 为探测提供配置中的模型路由与默认项。模型 ID 保留 ACP 要求的 `["provider","model"]` 值。
- 目录可独立于账号存在。仅当 CLI 报告登录或可用凭据证据时上报 `AUTHENTICATED`，并保留上游明确的未登录结果。握手成功且缺少证据时为 `UNKNOWN`。

## 三、核心原语能力矩阵（基于源码诚实声明）

下表对应各内置驱动通过 `Probe` 与 `OpenSession` 实际声明的能力。标记为 `Unsupported` 的选项在调用时会明确返回 `FAILURE_CODE_UNSUPPORTED_OPTION`。

| 能力项 | `codex` | `claude` | `pi` | `opencode` (ACP) | 其他 ACP 预设 | `cursor` |
| --- | --- | --- | --- | --- | --- | --- |
| **会话续接 (`Resume`)** | `Verified` | `Verified` | `Verified` | 视 ACP 握手 | 视 ACP 握手 | `Simulated` |
| **中途插话 (`Steer` / `NOW`)** | `Verified` | `Simulated` | `Simulated` | 视 ACP 握手 | 视 ACP 握手 | `Unsupported` |
| **撤回排队输入 (`Withdraw`)** | `Simulated` | `Simulated` | `Unsupported` | `Unsupported` | `Unsupported` | `Unsupported` |
| **会话分叉 (`Fork`)** | `Simulated` | `Simulated` | `Unsupported` | 视 ACP 握手 | 视 ACP 握手 | `Unsupported` |
| **原生会话列表 (`ListSessions`)** | `Simulated` | `Unsupported` | `Unsupported` | 视 ACP 握手 | 视 ACP 握手 | `Unsupported` |
| **上下文压缩 (`Compact`)** | `Simulated` | `Simulated` | `Simulated` | `Unsupported` | `Unsupported` | `Unsupported` |
| **多模态图片输入 (`ImageInput`)** | `Simulated` | `Simulated` | `Simulated` | 视 ACP 握手 | 视 ACP 握手 | `Unsupported` |
| **Host 交互 / 审批 (`user_questions_mode=host`)** | `Verified` | `Simulated` | `Unsupported` | 视 ACP 协议 | 视 ACP 协议 | `Unsupported` |
| **MCP 注入 (HTTP / stdio)** | `Simulated` (HTTP+stdio) | `Simulated` (HTTP+stdio，不含每服务 `allowed_tools`) | `Unsupported` | 视 ACP 握手 | 视 ACP 握手 | `Unsupported` |
| **账号 / 认证探测 (`PROBE_LEVEL_ACCOUNT`)** | `Simulated`（含可选 `QuotaWindows`） | `Simulated` | `Simulated` | `Simulated` | `Simulated` | `Unsupported`（返回 `NOT_PROBED`） |
| **模型列表探测 (`PROBE_LEVEL_MODELS`)** | `Simulated` | `Simulated` | `Simulated` | `Simulated` | `Simulated` | `Unsupported` |
| **子代理归因层级 (`AttributionTier`)** | `nested` | `attributed` | `opaque` | `nested` | `opaque` / `nested`（Grok） | `opaque` |
| **排除宿主用户配置 (`user_configuration_mode=exclude`)** | `Unsupported` | `Simulated` | `Unsupported` | `Unsupported` | `Unsupported` | `Unsupported` |

---

## 编排方指南：运行时上下文与 Token 上限 {#runtime-context-and-token-limits}

- **运行前**，本机 SDK 调用 `DaemonService.ProbeRuntimes`，将 `level` 设为 `PROBE_LEVEL_MODELS`。远端控制面从 `ControlPlaneService.Heartbeat` 的 `HeartbeatRequest.runtimes` 接收探测快照，节点 Profile 要配置 `heartbeat_probe_level: models`。读取 `RuntimeDescriptor.default_model`、`models[].context_window` 和 `quota_windows`，并用 `probed_at`、`auth_state` 和 `probe_error` 判断结果时效和可用性。账号额度是独立窗口，适合用作调度信号。
- **运行中**，本机从 `SubscribeEvents`、远端从 `PushEvents` 的 `USAGE_REPORTED` 记录读取 `ControlEvent.usage`。当 `context_used_tokens` 和 `context_window_tokens` 均大于零时，用两者计算占用率。按原生会话和模型跟踪最新报告值，计数可能随压缩或模型切换下降。某个值缺失时只显示已知值，累计输入、输出和缓存用量用于独立统计。
- **运行结束后**，本机 `GetRunResponse.usage` 与远端 `CompleteRunRequest.usage` 提供可用的终态汇总。需要实时占用时订阅事件流。模型窗口为 `0` 或额度列表为空时，表示探测未获得对应数据。编排方可按实际供应商、模型及路由查询网关模型目录，为上下文上限和最大输出 Token 提供带来源的回退值。运行中的已用量只采用上游报告。

### macOS 只读探测结果

本表记录此轮 stdio 握手测试。执行态一栏描述驱动识别的协议字段。握手测试未发出推理提示。

| CLI | 运行前探测所见 | 执行态用量 |
| --- | --- | --- |
| Codex | `model/list` 返回模型和推理级别，上下文和输出上限缺失。 `account/read` 返回身份。 `account/rateLimits/read` 返回 `rateLimits` 和 `rateLimitsByLimitId`，实测窗口为 `codex/primary`。 [Codex App Server](https://learn.chatgpt.com/docs/app-server) | `thread/tokenUsage/updated` 可提供 `modelContextWindow` 与 `last.totalTokens`。 |
| Claude Code | `initialize` 返回模型目录和账号元数据，上限和额度窗口缺失。 | `result.modelUsage[模型 ID]` 可提供 `contextWindow` 和可选的 `contextUsedTokens`。原生结果里的 `maxOutputTokens` 可从原生记录读取。 |
| Pi | 隔离配置中的 `get_available_models` 返回 `contextWindow` 与 `maxTokens`。这些模型可用性取决于凭据和供应商配置。额度窗口缺失。 | 读取消息用量里的显式上下文字段，或尝试用 `get_session_stats.contextUsage.{tokens,contextWindow}` 更新占用快照。实测空会话返回 0/272000。 [Pi RPC](https://docs.pi.dev/latest/rpc-commands) |
| Grok（ACP） | `initialize._meta.modelState` 提供模型 ID 和名称，上限和额度窗口缺失。隔离目录的 `session/new` 返回错误。 | ACP 同类驱动在收到 `usage_update` 时读取 `used` / `size`，此次握手未验证 Grok 的执行态。 |
| OpenCode / Antigravity（ACP） | `initialize` 无模型上限。隔离目录里的 `session/new` 分别返回配置选项、模型目录，均未观测到模型上限。 | 支持 ACP `usage_update` 时可提供占用。 |
| Kimi / Gemini（ACP） | Kimi 初始化没有模型目录或模型上限，`session/new` 返回错误。Gemini 初始化未取得可解析响应。 | 依 CLI 版本的 ACP 用量支持而定。 |

这轮只有 Pi 在运行前模型目录中报告最大输出 Token。SDK 的 `ModelDescriptor` 暂无统一的最大输出 Token 字段。

---

## 四、统一模型代供（`ModelProviderConfig`）与治理实测矩阵

`ModelProviderConfig` 允许编排方在单次 Run 内下发网关端点、协议与短期凭据，同时**不覆盖宿主机个人登录态**。

| Runtime | 支持的 `ModelWireAPI` | 凭据传递机制 | 实测治理场景（macOS × Bifrost v2.8.0） |
| --- | --- | --- | --- |
| **`codex`** | `OPENAI_RESPONSES`、`OPENAI_CHAT` | 隔离 `CODEX_HOME` + 环境变量 `AGENTD_CODEX_API_KEY`（未指定 `base_url` 时保留宿主机 `~/.codex`） | `Verified`：`/openai/v1/responses` 真实推理、Worktree 改码、严格 JSON 验收 |
| **`claude`** | `ANTHROPIC_MESSAGES` | 子进程环境变量 `ANTHROPIC_BASE_URL` / `ANTHROPIC_API_KEY` / `ANTHROPIC_AUTH_TOKEN` | `Verified`：`401` 0.91s 内自动收敛为 `AUTH_EXPIRED`、`402` 归类 `BUDGET_EXCEEDED`、真实 `Read` 工具调用 |
| **`pi`** | `OPENAI_CHAT`、`OPENAI_RESPONSES`、`ANTHROPIC_MESSAGES` | 临时 `models.json` 引用 `${AGENTD_PI_API_KEY}` 及 `${AGENTD_PI_HEADER_*}`（零明文落盘） | `Verified`：实时采样确认磁盘无明文密钥、`401`→`AUTH_EXPIRED`、`402`→`BUDGET_EXCEEDED`、`429`→`RATE_LIMITED` |
| **`opencode`** | `OPENAI_CHAT`、`OPENAI_RESPONSES`、`ANTHROPIC_MESSAGES` | 临时 `opencode.json` 引用 `{env:AGENTD_OPENCODE_API_KEY}` 及 `{env:AGENTD_OPENCODE_HEADER_*}`（零明文落盘） | `Verified`：实时采样确认磁盘无明文密钥、ACP 真实推理通过 |
| **其他 ACP 预设** | `OPENAI_CHAT`、`ANTHROPIC_MESSAGES`（不支持自定义 headers / `OPENAI_RESPONSES`） | 子进程标准环境变量（`OPENAI_*` / `ANTHROPIC_*`） | `Simulated` |
| **`cursor`** | 依赖环境变量透传 | 子进程环境变量 | `Simulated` |

> 关于不同 CLI 对缓存 Token（`cache_read` / `cache_write`）及取消请求的统计口径差异，请参阅 [运维与隔离验证手册](operations.md)。

---

## 五、从 `Simulated` 晋升为 `Verified` 的验收门槛

任何 Runtime × OS 组合要将状态从 `Simulated` 升级为 `Verified`，必须完整通过以下 6 项实机验收并记录 CLI 版本号：

1. **探测准确**：`agentd runtime list --probe account` 返回正确版本号、能力集与预期 `RuntimeAuthState`。
2. **基础执行与多轮保活**：完成首轮真实推理、多轮追问（或空闲收口 `--complete-if-idle`）及完整 `RecordEnvelope` 回放。
3. **工作区隔离与观测**：在 `git_worktree` 模式下完成真实文件读取或修改，采集脱敏 `diff_stats` 且不污染原始目录。
4. **模型代供与零明文审计**：通过 `ModelProviderConfig` 对接真实网关时，验证临时目录无明文 `api_key` 或自定义敏感请求头落盘，且不破坏宿主机默认配置。
5. **治理失败分类**：实测无效/撤销凭据（`401` → `AUTH_EXPIRED`）、预算耗尽（`402` → `BUDGET_EXCEEDED`）与限流（`429` → `RATE_LIMITED`）均快速收敛且 `retryable` 语义正确。
6. **进程树回收**：中止或关闭 Run 后确认子进程及孙进程树完全回收（`CLEANUP_STATE_CONFIRMED`）。

---

## 相关文档

- [Runtime Driver 与扩展规范](driver-spec.md)
- [运维与隔离验证手册](operations.md)
- [演进路线图与 Non-Goals](ROADMAP.md)

## v0.19.0 热会话与审批

| 驱动 | 热会话 | `auto_safe` |
| --- | --- | --- |
| Codex app-server | 支持。Codex CLI 0.175.0 已在 macOS 隔离 Profile 实测同一进程与原生句柄跨两个 Run 复用，TTL 到期后重新启动。 | 仅对无逐工具限制的锁定服务自动放行无表单的 elicitation。其他请求按宿主或无人值守配置处理。 |
| Claude stream-json | 支持。由流式 `result` 划分 Run。 | 仅匹配 `can_use_tool.tool_name` 中明确归属锁定服务器的 `mcp__<server>__<tool>`。 |
| ACP | 支持。SDK 排尽 prompt 响应前的通知后结束本轮。 | 要求根会话的程序化工具名命中锁定服务器，且工具种类为 `read`、`search` 或 `fetch`。仅自动选择 `allow_once`。 |
| Pi、Cursor、外置驱动 | 继续冷启。 | Pi 和 Cursor 明确拒绝此模式。外置驱动按实际声明判断。 |

本机隔离 ACP 握手中，Antigravity `agy 1.5.27`、OpenCode `1.17.18` 与 DSH `0.2.2-rc.1` 均通过 `initialize` 和 `session/new`。Antigravity 公告 `compact`，执行 `/compact` 只观察到普通 `end_turn`。OpenCode 公告的命令中未见压缩，DSH 在采样窗口内未发送命令公告。ACP v1 的结构化压缩通知用于上报已发生的压缩。当前驱动保持 `supports_compact=false`。[ACP Prompt Turn](https://agentclientprotocol.com/protocol/v1/prompt-turn#session-compaction) [ACP Slash Commands](https://agentclientprotocol.com/protocol/v1/slash-commands)

## 支持层级与探测边界

**Tier-1** 为 Codex、Claude、Pi 和 OpenCode。**Tier-2** 为其余 ACP 运行时及 Cursor。层级表示维护和验证优先级，各平台实测状态仍以矩阵为准。

`ProbeRuntimes` 尽力提供本机安装、登录和上游原生模型目录的快照。统一限流、路由、日志与 `allowed_models` 由外部模型或 MCP 网关治理。
