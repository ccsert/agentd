# Runtime 兼容性矩阵

> **最后核对版本**：`agentd v0.18.1`  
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

## 二、内置 12 个 Runtime 与跨平台验证矩阵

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
| **`devin`** | `acp` | `devin acp` | `Simulated` | `Simulated` | `Simulated` | 共用 ACP 协议族测试套件 |
| **`codebuddy`** | `acp` | `codebuddy acp` | `Simulated` | `Simulated` | `Simulated` | 共用 ACP 协议族测试套件 |

> **自定义扩展**：
> - `~/.agentd/runtimes.d/*.yaml`（声明式 ACP 清单）：加载器与协议族为 `Simulated`，实际兼容性取决于目标第三方 ACP CLI。
> - `~/.agentd/plugins/agentd-driver-*`（`hashicorp/go-plugin` gRPC 插件）：插件装载、健康检查、SHA-256 白名单 fail-closed 与排空热重载为 `Simulated`（含多语言示例），具体能力由插件 `Manifest` 自报。

---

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
