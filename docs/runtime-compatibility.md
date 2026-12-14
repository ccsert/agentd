# Runtime 兼容性矩阵

适用于 `agentd 0.22.0-dev`。实机证据按 CLI 版本与测试范围记录。驱动实现来自当前源码与自动化测试。ACP 会话能力以对应进程的握手结果为准。

## 本机验证等级

| 等级 | 证据范围 |
| --- | --- |
| **Live E2E Verified** | 真实 CLI 已完成真实模型推理。矩阵另行注明推理所用版本。 |
| **Handshake & Read-Only Verified** | 真实 CLI 已完成握手、探测或会话回归。通过本地模拟模型响应验证的执行路径另行标注。 |
| **Unverified locally** | 本机未安装该 CLI。适配由驱动自动化测试覆盖，实际 CLI 行为待验证。 |

本机实测环境为 macOS。Linux 和 Windows 的驱动回归包含模拟协议测试，未在本表确认这些平台的实际 CLI 推理。

## 内置 Runtime

| Runtime ID | 上游实测 CLI 版本 | 协议形态与启动命令 | 驱动已实现能力 | 驱动边界或上游限制 | 验证等级 |
| --- | --- | --- | --- | --- | --- |
| `codex` | `0.175.0`，真实推理基线 `0.174.0-alpha.17` | Native CLI · `codex app-server` | 原生和受管会话使用各自一致的存储视图，支持重启后分页列表、恢复与分叉。宿主审批回读 `approvalsReviewer=user`，MCP elicitation 自动放行需核验注册来源。 | 上游 `0.175.0` 拒绝 `wire_api="chat"`，驱动仅接受 `OPENAI_RESPONSES` 模型代供。该版 app-server 没有同时禁用全部用户配置并保留同一会话存储视图的启动方式，驱动拒绝 `exclude`。 | **Live E2E Verified**（推理基线）。`0.175.0` 另通过原生与受管会话、审批路由及 provider 启动验证。 |
| `claude` | `2.1.332`，真实推理基线 `2.1.331` | Native CLI · `claude -p --output-format stream-json` | 支持逐服务 MCP 工具白名单与 `exclude`。首轮前核实 `permissions.ask` 的有效设置（`get_settings`）与 MCP 注册（`mcp_status`）。可探测仅配置 `ANTHROPIC_API_KEY` 的账号，并读取实际应用模型的上下文窗口。 | 白名单要求 `user_configuration_mode=exclude` 与无歧义的服务名、工具名。当前 agentd 驱动未实现 `ListSessions`。 | **Live E2E Verified**（推理基线）。`2.1.332` 另通过本地回环 MCP 白名单与只读探测验证。 |
| `pi` | `1.9.0`，真实推理基线 `0.84.1` | Native CLI · `pi --mode rpc` | 内置 `managed.ts` 扩展实现四种审批模式和宿主提问。支持 stdio、Streamable HTTP MCP，逐服务 `allowed_tools` 同时约束直调与 codemode。支持 `exclude`、原生 `--fork`、`ListSessions` 和离线 `auth check`。 | 驱动未实现逐条撤回。MCP 投影限于 stdio 和 Streamable HTTP。受管安全策略拒绝与显式 `include` 组合。`auth check` 的 `ready` 仅证明本地凭据可用。 | **Live E2E Verified**（推理基线）。`1.9.0` 通过本地模拟模型响应、真实 CLI 与 MCP 回环测试，零推理额度消耗。 |
| `opencode` | `2.5.1`，真实推理基线 `1.17.18` | ACP · `opencode acp` | ACP 多轮、排队撤回及握手协商。模型目录、连接状态与逐 Run provider 配置适配 V2，保留 V1 回退。 | 适用下述 ACP 驱动边界。`2.5.1` 通过 V2 provider 投影与无提示词会话建立验证。 | **Live E2E Verified**（推理基线）。`2.5.1` 另通过只读握手、探测和会话验证。 |
| `antigravity` | `1.5.27` / `1.5.28` | ACP · `agy acp` | 原生目录及额度探测。`ListSessions` 对上游结果强制按请求的 `cwd` 过滤。 | 适用 ACP 驱动边界。已观测握手未声明插话，预设不静态声明 `SupportsSteer`。 | **Handshake & Read-Only Verified** |
| `kimi` | `0.39.1` | ACP · `kimi acp` | 使用 `provider list` 发现模型和本地凭据配置，能力由 ACP 握手补足。 | 适用 ACP 驱动边界。已配置本地凭据时，服务端认证仍可能是 `UNKNOWN`。 | **Handshake & Read-Only Verified** |
| `grok` | `1.0.106` | ACP · `grok agent stdio` | 使用 `models` 发现目录并保留 ACP 模型元数据。 | 适用 ACP 驱动边界。本地凭据证据与服务端认证 `UNKNOWN` 分开报告。已观测握手未声明插话，预设不静态声明 `SupportsSteer`。 | **Handshake & Read-Only Verified** |
| `dsh` | `0.2.2-rc.1` | ACP · `dsh --profile acp` | 通过 `--profile acp --dump-config` 发现模型及默认路由，保留 ACP 的 `["provider","model"]` 模型 ID。 | 适用 ACP 驱动边界。配置中的模型、路由或凭据只提供本地证据，缺少明确认证结果时为 `UNKNOWN`。 | **Handshake & Read-Only Verified** |
| `gemini` | `0.71.1` | ACP · `gemini --acp` | 支持续接。握手声明 `session/load` 且缺少 ACP `session/list` 时，通过只读 `gemini --list-sessions` 获取可用于恢复的完整 UUID。 | 适用 ACP 驱动边界。列表按工作目录读取，无显式目录时使用守护进程的当前目录。列表回退使用空回放文件阻止摘要推理。 | **Handshake & Read-Only Verified** |
| `cursor` | 本机未安装 | Native CLI · `cursor-agent -p --output-format stream-json --stream-partial-output` | 当前 print 驱动支持 `--resume`、`--model`、文本和工具事件及进程树清理。 | 此 ID 使用 print 模式，采用每轮子进程。交互审批、MCP 注入、会话分叉和列表尚未对接。 | **Unverified locally** |
| `qwen` | 本机未安装 | ACP · `qwen --acp` | 内置 ACP 预设与通用 ACP 投影。 | 适用 ACP 驱动边界，实际能力待握手确认。 | **Unverified locally** |
| `devin` | 本机未安装 | ACP · `devin acp` | 内置 ACP 预设与通用 ACP 投影。 | 适用 ACP 驱动边界，实际能力待握手确认。 | **Unverified locally** |
| `codebuddy` | 本机未安装 | ACP · `codebuddy --acp` | 内置 ACP 预设与通用 ACP 投影。 | 适用 ACP 驱动边界，实际能力待握手确认。 | **Unverified locally** |

六个本机已安装的 ACP CLI 中，OpenCode 有真实推理验收记录。其余五个完成零推理额度的握手、探测或会话回归，完整推理验收待补。

## 独立进程协议

开发版包含 12 个 Go 协议族和 20 个内置 ID。DSH、Kimi、Qwen 各有两条路径。按产品去重共 17 个。可选清单和外部 SDK 不计入内置数。

| 入口 | 版本与协议 | 官方进程验证 | 未验证或未开放 |
| --- | --- | --- | --- |
| [`bottega`](bottega.md) | 0.3.0 · serve JSON Lines | 本机模拟 Messages 服务读回插话与恢复历史，验证用量、取消、清理 | 仅显式 auto、chat 应用和 Messages 配置。无 MCP 与分叉 |
| [`droid`](droid.md) | 1.33.0 · stream-jsonrpc | 本机模拟提供方验证新建、权限读回、冷恢复和第三轮中止 | 审批回调与工具事件仅协议模拟。无 MCP、分叉与插话 |
| [`muse`](muse.md) | 1.4.28 · MSP | 官方 echo 验证新建、恢复、首轮分叉、权限读回和进程清理 | 实测拒绝 MCP 准入。插话、取消与兼容服务的 MCP 准入仅协议模拟 |
| [`qoder`](qoder.md) | 1.1.111 · daemon v2 | 无账号握手、创建会话、初始化返回登录错误，未提交提示 | 登录后文本、恢复、工具审批与取消仅协议模拟。未接入旧 worker |

指定可执行路径 `AGENTD_TEST_BOTTEGA`、`AGENTD_TEST_DROID`、`AGENTD_TEST_MUSE` 和 `AGENTD_TEST_QODER`，运行 `make test-protocol-loopback`。任一用例缺失或跳过均失败。以上测试均不消耗线上模型额度。

对照 [OAR v0.153.0 运行时目录](https://github.com/botiverse/oar/blob/v0.153.0/docs/runtimes/README.md)，独立宿主 Pi Durable、社区 Cybion 和 Mister Morph 仍缺专用适配。其余六个社区入口仅提供清单。相同产品的接入方式、选项与验证范围分别见各行。

## 新增原生入口与 SDK 回环

以下是 0.22.0-dev 的开发验证。原有的 `dsh`、`kimi`、`qwen` 和 `cursor` 保持各自的启动方式。前三行使用真实 CLI 和本机模拟模型。第四行使用独立安装的 SDK。四者均未验证线上推理。

| 入口 | 实测版本与协议 | 已复现 | 限制 |
| --- | --- | --- | --- |
| [`dsh-native`](dsh.md) | 0.2.2-rc.1 · SDK stdio | 原生子任务、父子归属、用量、退出后恢复 | 只读预设。审批与提问通过协议测试。注入 MCP 需选 ACP |
| [`qwen-native`](qwen.md) | 0.28.0 · 双向 stream-json | 首次、恢复后各调用 HTTP 与 stdio 工具一次，四次审批与对应回执，第五轮取消 | 模型夹具指定完整工具名。未验证自主发现。拒绝锁定服务和工具白名单 |
| [`kimi-native`](kimi.md) | 2.10.0 · KAP 1.0 | 握手、确认模型和权限、文本、退出清理 | 需显式 `auto` 和 OpenAI Chat 配置。无恢复和 MCP。旧版 0.39.1 使用 ACP |
| `cursor-sdk`（可选清单） | @cursor/sdk 1.5.3 · ACP 桥接 | 真实 SDK 新建、跨进程恢复和清理。模拟提供方验证流、插话、取消、用量 | Node 另装，仅只读工具。无写操作和 MCP |

设置 `AGENTD_TEST_DSH_EXECUTABLE`、`AGENTD_TEST_KIMI_NATIVE`、`AGENTD_TEST_NATIVE_QWEN` 和 `AGENTD_TEST_CURSOR_SDK` 四个可执行文件路径后执行 `make test-sdk-loopback`。任一测试缺失、跳过或失败都会阻断本项验收。Cursor 适配器需在 examples/cursor-sdk 中先安装依赖。社区清单 Bub、Dim、fx、MiniMax Code、Mistral Vibe、oi 仅通过清单解析与启动参数测试，未计为实机通过。

## 驱动原语

| 能力 | Codex | Claude | Pi | ACP | Cursor print |
| --- | --- | --- | --- | --- | --- |
| 续接 | 支持 | 支持 | 支持 | 握手声明 `session/resume` 或 `session/load` | 支持 |
| `NOW` 插话 | 支持 | 支持 | 支持 | 需握手声明 steering | 未对接 |
| 撤回 | 支持排队输入 | 支持排队输入 | 未实现 | 支持撤回 agentd 队列中尚未发给 CLI 的输入 | 未实现 |
| 分叉 | `thread/fork` | `--fork-session` | `--fork` | 需握手声明 `session/fork` | 未对接 |
| 会话列表 | `thread/list` | 未实现 | 支持持久会话目录分页 | `session/list` 或 Gemini 原生命令回退 | 未对接 |
| 上下文压缩 | `thread/compact/start` | `/compact` | `compact` | 驱动未对接主动压缩 | 未对接 |
| 图片输入 | 支持 | 支持 | 支持 | 需握手声明 | 未对接 |
| 宿主交互 | 审批与提问 | 审批与提问 | 受管扩展审批与提问 | 权限回调及 form/URL elicitation，实际回调依上游会话 | 未对接 |
| MCP 注入 | stdio、Streamable HTTP，支持逐服务白名单 | stdio、Streamable HTTP，支持逐服务白名单 | stdio、Streamable HTTP，支持逐服务白名单 | stdio；HTTP 需握手声明；当前驱动无法强制逐服务白名单 | 未对接 |
| `user_configuration_mode=exclude` | 当前启动方式无法保证 | 支持 | 支持 | 当前驱动未实现 | 未对接 |
| 账号 / 模型探测 | 支持，可选额度窗口 | 支持 | 支持，认证为离线检查 | 有界握手及预设原生目录探测 | 账号状态 `NOT_PROBED`，模型目录未对接 |
| 子代理归因 | `nested` | `attributed` | `opaque` | OpenCode、Grok 为 `nested`，其余内置预设为 `opaque` | `opaque` |

ACP 执行使用同一套会话、多轮输入、取消及 MCP 投影。排队撤回不要求额外的上游 RPC。选择功能时以协商后的 `RuntimeCapabilities` 与 `refused_options` 为准。显式策略无法执行时返回 `FAILURE_CODE_UNSUPPORTED_OPTION`。ACP 探测将可验证的原生目录与握手元数据合并。若缺少明确的身份或服务端认证证据，本地凭据配置可以伴随 `UNKNOWN`。自定义 YAML ACP 清单与外置驱动的能力取决于实际 CLI 或插件。

## 编排方指南：运行时上下文与 Token 上限 {#runtime-context-and-token-limits}

- **运行前**，本机 SDK 调用 `DaemonService.ProbeRuntimes`，将 `level` 设为 `PROBE_LEVEL_MODELS`。远端控制面从 `ControlPlaneService.Heartbeat` 的 `HeartbeatRequest.runtimes` 接收探测快照，节点 Profile 要配置 `heartbeat_probe_level: models`。读取 `RuntimeDescriptor.default_model`、`models[].context_window` 和 `quota_windows`，并用 `probed_at`、`auth_state` 和 `probe_error` 判断结果时效和可用性。账号额度是独立窗口，适合用作调度信号。
- **运行中**，本机从 `SubscribeEvents`、远端从 `PushEvents` 的 `USAGE_REPORTED` 记录读取 `ControlEvent.usage`。当 `context_used_tokens` 和 `context_window_tokens` 均大于零时，用两者计算占用率。按原生会话和模型跟踪最新报告值，计数可能随压缩或模型切换下降。某个值缺失时只显示已知值，累计输入、输出和缓存用量用于独立统计。
- **运行结束后**，本机 `GetRunResponse.usage` 与远端 `CompleteRunRequest.usage` 提供可用的终态汇总。需要实时占用时订阅事件流。模型窗口为 `0` 或额度列表为空时，表示探测未获得对应数据。编排方可按实际供应商、模型及路由查询网关模型目录，为上下文上限和最大输出 Token 提供带来源的回退值。运行中的已用量只采用上游报告。

### 上下文窗口的来源

| 驱动 | 运行前 | 运行中 |
| --- | --- | --- |
| Codex | `model/list` 提供模型目录。`config/read` 的上下文窗口只归到实际选中的模型。 | `thread/tokenUsage/updated` 可提供 `modelContextWindow` 和 `last.totalTokens`。 |
| Claude | `get_settings` 确认实际模型，`get_context_usage` 可补其窗口。 | `result.modelUsage` 可提供 `contextWindow` 与 `contextUsedTokens`。 |
| Pi | `get_available_models` 可提供 `contextWindow` 与 `maxTokens`。 | 消息用量的显式字段，或 `get_session_stats.contextUsage`。 |
| ACP | 仅使用原生目录或握手中实际提供的窗口。 | 上游发送 `usage_update` 时使用 `used` 与 `size`。 |

2026-12-13 在 macOS arm64 复验了 Codex 0.177.1 的会话、分页、恢复、分叉与审批路由，Claude 2.1.332 的工具约束与宿主交互，以及 Pi 1.9.1 的托管执行、MCP、分叉和离线账号识别。以上组合使用本机 CLI、独立临时目录和回环模拟服务，未调用线上模型。Pi 的账号测试直接核对该可执行文件报告的版本。

[Codex 实机测试](../internal/runtimes/codex/native_test.go) · [Claude 实机测试](../internal/runtimes/claude/native_test.go) · [Pi 实机测试](../internal/runtimes/pi/live_test.go)

## 模型代供与治理

| Runtime | 驱动接受的模型代供协议 | 凭据传递与证据 |
| --- | --- | --- |
| Codex | `OPENAI_RESPONSES` | 持久受管或临时 `CODEX_HOME`，使用子进程环境中的 `AGENTD_MODEL_API_KEY`。真实推理基线验证了 Responses、Worktree 改码和严格 JSON。 |
| Claude | `ANTHROPIC_MESSAGES` | 子进程 `ANTHROPIC_BASE_URL`、`ANTHROPIC_API_KEY` 或 `ANTHROPIC_AUTH_TOKEN`。真实推理基线覆盖 `Read`、`401` → `AUTH_EXPIRED`、`402` → `BUDGET_EXCEEDED`。 |
| Pi | `OPENAI_CHAT`、`OPENAI_RESPONSES`、`ANTHROPIC_MESSAGES` | 临时 `models.json` 引用 `${AGENTD_PI_API_KEY}` 和 `${AGENTD_PI_HEADER_*}`。真实推理基线覆盖零明文落盘以及 `401`、`402`、`429` 分类。 |
| OpenCode | `OPENAI_CHAT`、`OPENAI_RESPONSES`、`ANTHROPIC_MESSAGES` | 临时配置引用 `{env:AGENTD_OPENCODE_API_KEY}` 和 `{env:AGENTD_OPENCODE_HEADER_*}`。真实推理基线覆盖 Chat Completions 及零明文落盘。 |
| 其他 ACP 预设 | `OPENAI_CHAT`、`ANTHROPIC_MESSAGES` 环境变量映射 | 由对应 CLI 消费 `OPENAI_*` 或 `ANTHROPIC_*`。通用适配器拒绝自定义 headers 与 `OPENAI_RESPONSES`。 |
| Cursor print | OpenAI 端点与凭据环境变量透传 | 驱动设置 `OPENAI_BASE_URL` 和 `OPENAI_API_KEY`。上游使用情况尚未实机验证。 |

## 热会话与审批

| 驱动 | 热会话 | `auto_safe` 自动放行条件 |
| --- | --- | --- |
| Codex | 支持。macOS 的 `0.175.0` 已验证同一进程和句柄跨 Run 复用，TTL 到期后重启。 | 注册来源已核验的锁定服务、无逐工具限制、显式空表单。URL、非空表单和来源不明的请求交宿主或无人值守策略。 |
| Claude | 支持。流式 `result` 划分 Run。 | 结构化 `can_use_tool.tool_name` 匹配锁定服务，且满足适用的逐工具限制。 |
| ACP | 支持。SDK 排尽 prompt 响应前的通知后结束本轮。 | 根会话的结构化工具名命中锁定服务，工具类别为 `read`、`search` 或 `fetch`，只选 `allow_once`。 |
| Pi | 冷启动。 | 受管扩展按 MCP 服务及工具身份检查锁定来源与允许列表。 |
| Cursor print | 冷启动。 | 驱动只接受 `auto` 或默认模式。 |

外置驱动按其能力声明处理。Tier-1 为 Codex、Claude、Pi、OpenCode，其余 ACP 预设和 Cursor 为 Tier-2。层级表示维护优先级。扩展实机验收时记录 CLI 版本、探测、真实推理和回放、工作区与进程树清理，并按适用配置覆盖代供与失败分类。

[Runtime Driver 与扩展规范](driver-spec.md) · [运维与隔离验证手册](operations.md) · [演进路线图与 Non-Goals](ROADMAP.md)

### 本机 CLI 回环复验

在装有 Codex、Claude 和 Pi 的开发机上运行 `make test-native-loopback`。可用 `AGENTD_TEST_NATIVE_CODEX`、`AGENTD_TEST_NATIVE_CLAUDE`、`AGENTD_TEST_PI_EXECUTABLE` 指定可执行文件绝对路径。测试使用隔离目录、本地模拟模型响应与 MCP 服务。缺少可执行文件、跳过指定用例或测试失败都会返回非零退出码。该入口单独运行，常规 `make verify` 仍可在没有这些 CLI 的机器上执行。

## 0.21.0 验证补充（2026-12-14）

下表使用 macOS arm64 上的真实 CLI、隔离目录、模拟模型及本地 HTTP MCP。版本号限定本次验证范围。上方 0.20.0 的历史记录仍保留。成功回执要求测试服务器收到正确参数，生成一次性值并由模型端收到。模型端的工具选择由测试脚本指定。

| CLI | 回环入口 | 实测结果 |
| --- | --- | --- |
| OpenCode 2.5.1 | make test-opencode-loopback | 首轮与新进程恢复。顶层可见 execute，测试先按命名空间搜索，随后按实际签名调用。五轮共十次查询通过。 |
| Codex 0.177.1 | make test-native-loopback | 托管模型使用 Responses 命名空间。锁定无工具过滤的测试服务经 auto_safe 校验后调用成功。显式 auto 对应原生 never，五轮都拒绝需审批的调用，服务端零次。不能以 Run 成功推断 MCP 已执行。 |
| Claude 2.1.332、Pi 1.9.1 | make test-native-loopback | 测试既有受限工具、受管扩展及 Pi 隔离认证路径。 |

OpenCode 2.3 及以上的 2.x 版本声明子会话更新能力，旧式转发仍可处理。子会话状态、晚到父边和取消用合成帧验证。此处没有验证真实模型能否自行选对工具、第三方网关行为、stdio 热更新或其他操作系统。显式审批模式不自动改变。对 Codex 的受管 MCP，只有满足锁定、作用域和来源校验的请求才适用现有自动放行逻辑。

## 0.22.0-dev 验证记录（2026-12-14）

在 macOS arm64 同机验证了两组 CLI，每组均通过 13 个独立的原生回环用例。使用真实 CLI 和合成模型、MCP 服务及临时目录。测试入口为 `make test-native-loopback test-opencode-loopback`，缺少程序或必需用例跳过时返回失败。

| 运行时 | 对照版本 | 当前版本 | 验证边界 |
|---|---|---|---|
| Codex | 0.175.0 | 0.177.1 | 技能、MCP 服务与工具分页，托管模型调用，恢复和按轮分叉。 |
| Claude Code | 2.1.331 | 2.1.332 | 原生命令包含技能，无法单分技能时保持 UNSUPPORTED。MCP 未连通时工具清单可为 PARTIAL。分叉按原生消息 UUID 定位。 |
| Pi | 1.9.0 | 1.9.1 | 读取技能与提示命令，关闭扩展时命令清单为 PARTIAL。在线档位由当前模型决定，验证 low 到 high 以及不允许的档位。 |
| OpenCode | 2.2.7 | 2.5.1 | 独立服务读取技能、命令和 MCP 服务。冷启动完整性无法确认时保持 PARTIAL。Code Mode 测试验证首轮和冷恢复。 |

Codex 0.177.1 与 OAR 0.153.0 的对照使用同一工作目录、模拟模型和四个输入标记。独立执行三次，双方每组各四次请求，历史均为 1000、1100、1010、1101。第三轮从首轮分叉，第四轮重开原会话。仅据此确认这个场景的历史边界一致。

Native runtime compatibility 工作流按固定版本组合在 Linux、macOS 执行。Windows 保留独立原生进程与协议测试。未在目标系统实际通过的组合不作为已验证版本。

Claude Code 2.1.332 也在同样的四步流程中对比 OAR 0.153.0，双方使用本地 Messages 模拟端点，三组共 24 次请求均符合上述标记。两项对照合计 48 次模型请求。这里仅比较输入历史、原生会话身份与轮次结果，不推断其他驱动的等价性。

全新 Profile 的本地 RPC 实验先创建独立的空白临时目录，检查结束后回收。Codex 的原生技能、服务、工具清单返回 AVAILABLE，Claude 返回原生命令，Pi 的命令与 OpenCode 的技能、命令、服务为 PARTIAL。Cursor 四项均为 UNSUPPORTED。清单数量会随安装和工作区变化。
