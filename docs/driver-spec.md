# agentd Runtime Driver 开放扩展与协议族规范

> 本文档定义 `agentd` 的三层 Runtime 接入体系：**12 个内置 Go 协议族（20 个内置 Runtime ID）** + **零代码声明式 ACP 清单** + **多语言 `hashicorp/go-plugin` 外置插件 SPI**（覆盖 Driver / Workspace / Lifecycle Hook 三类插件）。各 Runtime 与 OS 组合的实测状态请参阅 [Runtime 兼容性矩阵](runtime-compatibility.md)。

---

## 1. 统一 Driver 接口（内置与外置同语义）

无论是内置 Go Driver 还是进程外 gRPC 插件，均严格实现同一组语义原语：

1. **`Probe(ctx, req)`**：按 `LOCAL / ACCOUNT / MODELS` 分级探测安装态、版本号、认证状态、模型目录与诚实 `RuntimeCapabilities`。
2. **`OpenSession(ctx, req)`**：启动或 `resume` 一个隔离会话，返回 `SessionHandle`、本会话实际生效的 `SessionCapabilities`（握手后可能比安装级更精确）与 `stream_id`。
   - 对不支持的选项（如不支持的 `user_configuration` 或不可移动目录的 `resume`），必须在启动前返回 `FAILURE_CODE_UNSUPPORTED_OPTION`，**严禁静默忽略**。
3. **`Deliver(ctx, req)`**：按 `NOW / AFTER_TURN / WHEN_IDLE / INTERRUPT` 投递输入，携带 `input_id` 与 `command_id`，返回确定性投递回执。
4. **`Abort(ctx, req)` / `Withdraw(ctx, req)`**：中止当前 Turn 或撤回尚未进入执行的排队输入。
   - 驱动中止时若一并清空排队输入，实现可选 Go 接口 `spi.QueueReportingSession.AbortWithQueueReport(ctx, reason) (int, error)`，在队列锁内统计实际丢弃的尚未启动的轮次。即使原生中止随后报错，也要返回已丢弃的数量。内核仅扣减这部分预留。仅实现 `Abort` 的驱动保留原有排队语义。Codex 沿用清空待发队列的行为，ACP 和 Claude 保留待发输入。
5. **`AnswerInteraction(ctx, req)`**：响应 Agent 发出的用户提问或受控审批回调（无宿主交互通道时按配置 fail-closed 显式拒绝，避免进程永久挂死）。驱动必须先报告具有非空请求 ID 的 `INTERACTION_REQUESTED`。只有当前未决请求可以应答。`spi.OpenRequest.HostManagesInteractionDeadlines` 为真时由内核统一触发超时决定，驱动仍上报原生截止时间并拒绝过期批准。未指定该标志时，独立使用的驱动保留原超时回收行为。
   - 同一运行流中，每个不同的交互都应分配独立的宿主 `request_id`，同一未决交互的重发沿用原编号。原生协议复用编号时，驱动负责双向关联，宿主收到的解决记录与请求使用相同编号。外置插件也应遵守这一规则。
6. **`Events()`**：持续产出无损单流 `RecordEnvelope`，并在退出时给出明确终态与进程树清理状态。

---

## 2. 内置 12 个纯 Go 协议族（Clean-Room 独立实现）

| 协议族 ID | 协议方式 | 底层成熟库 | 覆盖 Runtime | 能力特征 |
|---|---|---|---|---|
| **`acp`** | Agent Client Protocol (JSON-RPC 2.0 over stdio) | **`acp-go-sdk`**（Apache-2.0） | **OpenCode (v1/v2)、Antigravity、Gemini CLI、Qwen Code、Kimi、Grok、DeepSeek Harness、Devin、CodeBuddy** + 任意第三方 ACP CLI | 统一握手与会话流；支持 `ACCOUNT`/`MODELS` 探测、撤回本地排队输入，并按握手支持 `session/fork`、`session/list` 和多模态输入。保留厂商扩展元字段 |
| **`codex`** | Codex `app-server` JSON-RPC v2 over stdio | 标准 JSON-RPC 2.0 封装（Clean-Room） | **Codex CLI** | `thread/start`、`thread/resume`、`thread/fork`、`thread/list`、`turn/start`（多模态）、`turn/steer`、`thread/compact/start`、`nested` 归因与账号/模型探测 |
| **`claude`** | Claude Code `--output-format stream-json --input-format stream-json` | NDJSON 双向控制流（Clean-Room） | **Claude Code** | `--resume` / `--fork-session`、多模态内容块、`control_request: initialize` 账号/模型/effort 探测、`attributed` 归因、`steer`/取消/压缩、权限回调 |
| **`pi`** | Pi Coding Agent `--mode rpc` JSON-RPC over stdio | 标准 JSON-RPC 封装（Clean-Room） | **Pi CLI** | `get_state`、`get_available_models` 与离线 `auth check` 探测，支持多模态输入、插话、取消、压缩、原生分叉与会话列举，保留无损 `NativeFrame` |
| **`cursor`** | Cursor Agent CLI `-p --output-format stream-json --stream-partial-output` | NDJSON 流式封装（Clean-Room） | **Cursor Agent CLI**（`cursor-agent`） | `--resume` 会话续接、`--model`、流式增量文本与工具调用投影、无损 `NativeFrame` 保留与 `procgroup` 进程树回收 |
| **`dsh`** | SDK stdio | JSON-RPC | [`dsh-native`](dsh.md) | 官方 SDK profile |
| **`qwen`** | SDK stream-json | NDJSON | [`qwen-native`](qwen.md) | 双向会话 |
| **`kimi`** | KAP | HTTP / WebSocket | [`kimi-native`](kimi.md) | 隔离的本机服务 |
| **`bottega`** | serve | JSON Lines | [Bottega](bottega.md) | 插话、恢复与取消 |
| **`droid`** | exec | stream-jsonrpc | [Factory Droid](droid.md) | 权限回读、恢复和中止 |
| **`muse`** | serve | MSP JSON-RPC | [Muse Code](muse.md) | 原生轮次分叉与恢复 |
| **`qoder`** | --sdk | daemon v2 | [Qoder](qoder.md) | 私有握手、原生会话和工具审批 |

### 进程复用红线（Security-First）
- **首版强制一 Session 一独立子进程**（绝不盲目开启 ACP shared process），直至某 Runtime 被实测证明不存在进程级 `HOME` / `cwd` / MCP 交叉污染。

---

## 3. 零代码开放扩展：声明式 ACP 清单（`~/.agentd/runtimes.d/*.yaml`）

任何新兴编程 Agent 只要支持标准 ACP（`xxx acp`），用户无需修改 Go 代码或重新编译 `agentd`，只需在配置目录新增一个 YAML 文件即可自动被 `agentd runtime list` 发现并注册到控制面：

```yaml
apiVersion: agentd.dev/v1
kind: RuntimeManifest
metadata:
  id: my-custom-acp-agent
  displayName: My Custom ACP Agent
spec:
  protocolFamily: acp
  executable: my-agent
  args: ["acp"]
  versionArgs: ["--version"]
  envAllowlist:
    - MY_AGENT_API_KEY
    - HTTPS_PROXY
  capabilitiesOverride:
    supportsResume: true
    supportsSteer: false
    attributionTier: opaque
```

`agentd` 启动或热重载配置时自动校验清单（禁止 shell 注入、校验可执行文件合法性），与内置 Runtime 同等参与 `Probe`、标签上报与调度。

---

## 4. 多语言外置插件 SPI（`hashicorp/go-plugin` over gRPC）

当需要接入**不提供 stdio CLI、仅提供 Node/Python/专有 SDK** 的运行时（例如 Cursor `@cursor/sdk`、社区 OAR Bridge `agentd-driver-oar` 或企业内部自研 Agent 引擎）时，`agentd` 通过成熟的 **`hashicorp/go-plugin`（gRPC 模式）** 动态加载外置插件：

1. **插件发现**：扫描 `~/.agentd/plugins/agentd-driver-*`（或配置显式声明的路径 + SHA-256 校验白名单，防止误执行未授权二进制）。
2. **协议契约**：插件只需实现 [`proto/agentd/v1/driver_plugin.proto`](../proto/agentd/v1/driver_plugin.proto) 中的 `DriverPluginService`（以及标准 `grpc.health.v1.Health`），并输出 `go-plugin` 握手行（`AGENTD_DRIVER_PLUGIN=agentd-v1-driver-spi`）。自 `v0.9.0` 起支持可选 `CompactPluginSession` 与 `ListPluginSessions`，未实现该 RPC 的旧插件自动优雅降级。
3. **任意语言编写**：Go、TypeScript/Node（`@grpc/grpc-js`）、Python（`grpcio`）、Rust（`tonic`）均可直接编写插件，完全不需要污染 `agentd` 纯 Go 单二进制核心。
4. **故障隔离**：插件崩溃仅影响该插件托管的会话，`agentd` 主进程通过健康检查感知崩溃、触发受控终态落盘与对账，绝不拖垮整个守护进程。

---

## 5. 外置工作区 / 沙箱插件 SPI（`WorkspacePluginService`）

上层系统如需接入自定义执行沙箱（例如 K8s Pod、DevContainer、Firecracker MicroVM 或远程构建机），无需修改 `agentd` 内核，只需提供符合 [`proto/agentd/v1/workspace_plugin.proto`](../proto/agentd/v1/workspace_plugin.proto) 的外置插件：

1. **发现与安全校验**：扫描 `~/.agentd/plugins/agentd-workspace-*`，复用 `plugin_sha256_allowlist` 强校验与 `hashicorp/go-plugin` gRPC 握手（`AGENTD_WORKSPACE_PLUGIN=agentd-v1-workspace-spi`）。
2. **多驱动动态路由**：外置工作区统一使用 `WORKSPACE_MODE_PLUGIN`，通过 `WorkspaceSpec.plugin_driver` 精准路由至注册驱动名，并经 `WorkspaceSpec.plugin_options` 透传键值对选项。
3. **完整生命周期**：支持 `PreparePluginWorkspace`（必选）、`InspectPluginWorkspace`（可选，终态回填分支/提交摘要）与 `CleanupPluginWorkspace`（可选，在 `AfterRunCompleted` 钩子执行完毕后自动回收资源）。

---

## 6. 生命周期扩展钩子（`HookPluginService` 与声明式 ProtoJSON Hook）

为方便上层系统在不 fork `agentd` 的前提下做准入控制、动态注入、自动审批与终态归档，`agentd` 提供两类等价映射到 `spi.LifecycleHook` 的粗粒度扩展方式：

1. **常驻多语言 gRPC 钩子插件**：扫描 `~/.agentd/plugins/agentd-hook-*`（握手 `AGENTD_HOOK_PLUGIN=agentd-v1-hook-spi`，复用 `plugin_sha256_allowlist`），实现 [`proto/agentd/v1/hook_plugin.proto`](../proto/agentd/v1/hook_plugin.proto) 的 `HookPluginService`。
2. **轻量声明式 ProtoJSON stdio 钩子**：在 `~/.agentd/hooks.d/*.yaml` 声明可执行文件路径、参数数组（严禁经 `sh -c` 拼接）、触发切点、超时与失败策略；内核通过 `exec.CommandContext` + `internal/procgroup` 启动子进程，向 `stdin` 写入 ProtoJSON 请求并从 `stdout` 读取有界 ProtoJSON 响应。
3. **5 大切点与护栏**：
   - `BeforeStartRun`（默认 `FAIL_CLOSED`）：准入校验与受控 `RunSpecPatch`，改写结果强制复验 `PolicyGuardrails`，新增凭据自动注册进 `Redactor`。
     - 对生效的锁定 HTTP MCP 服务，可按 `allow_ephemeral_bearer_token` 在返回的补丁中填写 `{"mcpBearerTokens":{"tools":"<本次运行的令牌>"}}`。仅填写原始值，服务名与请求保持一致。不要经 `extra_mcp_servers` 覆盖同名服务。凭据不会出现在下一个 Hook 的请求中。
   - `AfterWorkspacePrepare`（默认 `FAIL_CLOSED`）：工作区就绪后预热与动态环境注入；若拒绝且工作区实现 `WorkspaceCleaner`，自动回滚清理。
   - `BeforeDeliverInput`（默认 `FAIL_CLOSED`）：后续投递前审核或改写。
   - `EvaluateInteraction`（默认 `FAIL_OPEN`）：在受控后台协程中评估 `InteractionRequest`，支持返回 `AUTO_ANSWER` 自动审批或 `PASS_THROUGH` 交给人/控制面，绝不阻塞主记录流。
   - `AfterRunCompleted`（默认 `FAIL_OPEN`）：终态落盘后、工作区清理前执行归档与元数据补全。

---

## 7. 并发 Worktree（本地 / 影子 Git）与宿主同组感知通道

为支持单人多路并行与多人多 Agent 协同而不破坏宿主目录或越权泄漏：

1. **本地与影子 Git Worktree（`internal/workspaces/gitworktree`）**：
   - 本地 Git 目录直建 linked worktree（安全 `-b` 建分支，不移动宿主已有分支），屏蔽仓库不可信 hooks/filters 并限制远端克隆协议；
   - 非 Git 目录仅在 `allow_shadow_git = true` 时于 Profile 私有目录构建影子仓库并快照基线提交，原目录永不生成 `.git`；
   - 统一通过 `spi.WorkspaceDiffer` 与 `spi.WorkspaceMerger` 提供含未提交改动的 diff 视图与 `git merge-tree` 三方冲突检测，回写原目录前强制执行持久化恢复日志、原权限保留与乐观锁基线一致性校验；所有三类外置插件统一强校验 `api_version = "1"`。
2. **宿主 MCP Broker 与 Scoped Run Token 双通道（`internal/mcpbroker`）**：
   - 仅在 Run 显式开启 `agent_visibility` 且通过 `PolicyGuardrails.max_agent_visibility` 审批后激活；
   - 对支持 HTTP MCP 的 Runtime 以 `optional = true` 注入 per-run loopback MCP Broker，对非 MCP Runtime 注入同组最小权限短期 `AGENTD_RUN_TOKEN`，所有跨 Run 返回内容强制经 `Redactor` 脱敏。

## 8. `v0.12.0` 外置插件安装、选项隔离与按插件排空规范
1. **离线包安装与版本回滚（`plugins/registry.json` + `plugins/.store/`）**：
   - `agentd plugin install` 仅支持显式本地二进制或离线 `.tar.gz`/`.zip` 包（解压强制校验防 ZipSlip、拒绝符号链接与路径穿越），按版本归档至 `<plugins_dir>/.store/<name>/<version>-<shortsha>/` 后原子替换激活二进制，并保留上一版本指针供 `agentd plugin rollback` 复核 SHA-256 后原子回滚。
   - **安装与启用/白名单严格分离**：安装或升级操作绝不自动改写 `config.yaml` 中的 `plugin_sha256_allowlist`；未指定 `--enable` 时，新安装插件在当前 Profile 中默认标记为 `disabled`，需管理员核对摘要并显式启用。
2. **Profile 级状态缓存与类型化选项隔离（`profiles/<profile>/plugins-state.json` + `credentials.Store`）**：
   - 非敏感选项经 `PluginOptionSchema` 校验后写入 Profile 隔离的 `plugins-state.json`；敏感选项（`secret: true`）独占写入 `credentials.Store`（键名 `plugin:<name>:<key>`），永不落明文 JSON 或日志。
   - 启动或重载外置插件时，宿主仅向对应子进程注入经过键名白名单校验的 `AGENTD_PLUGIN_OPT_<UPPER_KEY>` 环境变量，并将敏感选项值注册进内核 `Redactor` 以防止日志与事件流意外回显。
   - 组合根每次成功加载或重载后，将插件版本、能力列表、选项模式与最近错误写入 `plugins-state.json` 缓存，保证离线 `agentd plugin list/inspect` 全程零子进程副作用即可展示完整状态。
3. **按插件引用计数排空与安全热切换（Stage-then-Swap）**：
   - 组合根（`internal/app`）为每个外置插件代际维护活跃引用计数（驱动活跃会话、工作区活跃准备/清理、钩子在途调用），严禁在 `internal/core` 中引入插件实现耦合。
   - 触发 `ReloadPlugins` 时先独立拉起并校验新代际；新代际校验通过后原子替换注册表入口，旧代际进入 `DRAINING` 状态直至活跃计数归零或排空超时后受控回收；守护进程关闭时所有排空协程由 `sync.WaitGroup` 与取消上下文统一收尾。

## 9. `v0.13.0` 可复用密钥库、具名占位符与 `agentd-hook-secret-vault` 官方插件规范
1. **Profile 级可复用密钥库（`internal/vault`）**：
   - 元数据索引存放于 `<data_dir>/vault-index.json`（`0600`，含别名、描述、环境变量名、占位符 `{{agentd:secret:<name>}}`、允许的 Runtime/Host 白名单、标签、版本号与加盐 HMAC 指纹）；密钥原文独占存放于 `<data_dir>/credentials/vault/<name>.secret`（`0600` 原子写盘，保留多行 PEM 原样字节）。
   - 环境变量名强制匹配 `^[A-Z][A-Z0-9_]{0,127}$` 并拒绝危险系统变量（如 `PATH`、`HOME`、`LD_PRELOAD`、`DYLD_*`、`AGENTD_*` 等）。
2. **官方外置插件 `agentd-hook-secret-vault`（`cmd/agentd-hook-secret-vault`）**：
   - 作为一等外置 `HookPluginService` 插件独立编译，经 `v0.12.0` 插件安装/白名单/选项/热重载流程装配，默认 `FAIL_CLOSED`。
   - 声明 `PluginOptionSchema`（`profile`、`data_dir`、`strict_mode`、`rewrite_prompt_mode`、`auto_inject_tags`、`magpie_export_path`）。
   - 仅通过进程边界（`extra_env` / `extra_run_credentials`）向已授权 Run 注入密钥，同时通过 `named_redactions` 向内核注册具名占位符映射并在 `prompt_override` 中标注环境变量名（模型上下文永远只见占位符与变量名，不提供明文读取工具）。
3. **本地客户端入库、显式还原与 Magpie 联动**：
   - `agentd run/steer --auto-vault-secrets` 可在本地提交前自动检测已知密钥或常见明文凭据并入库转为 `{{agentd:secret:<name>}}`；
   - `agentd watch --reveal-secrets` 仅在本地终端显式开启时将占位符还原展示；
   - `agentd secret export-magpie` 导出同一套占位符与域名规则清单供本机 Magpie LLM 网关复用。

## 10. `v0.14.0` 编排可控 Worktree、模型供应商与标准 Skill 投影规范
1. **编排可控 Git Worktree**：
   - Profile 支持配置 `default_workspace_mode`（`git_worktree` 或 `local_dir`），编排方也可按 Run 显式选择模式。
   - `gitworktree` 支持 `worktree_path`（受 `allowed_workspace_roots` 校验）、`reuse_existing_worktree`（直接复用编排方已建好的 worktree 且标记 `ManagedWT=false` 绝不误删，同时保留 `diff`/`merge-check`/`merge-apply` 能力）、`detach_head`（无分支污染）以及 `cleanup_policy`（`KEEP`/`ON_SUCCESS`/`ALWAYS`）+ `CleanupRunWorkspace` 按需精确清理。
2. **结构化模型供应商注入（`ModelProviderConfig`）**：
   - 各内置驱动在每 Run 独立隔离配置或子进程环境中注入协议参数（`codex` 通过 `-c` 进程内覆写，不改写宿主机 `config.toml`；`claude` 注入 `ANTHROPIC_BASE_URL/API_KEY`；`pi` 在临时 `PI_CODING_AGENT_DIR/models.json` 中使用 `${AGENTD_PI_API_KEY}` / `${AGENTD_PI_HEADER_<N>}` 引用子进程环境；`acp`/OpenCode 在临时 `opencode.json` 与 `OPENCODE_CONFIG_CONTENT` 中使用 `{env:AGENTD_OPENCODE_API_KEY}` / `{env:AGENTD_OPENCODE_HEADER_<N>}` 引用子进程环境并做 JSON/花括号安全转义）。临时配置在会话 `Close` 时清理。Codex 的受管会话使用 `AGENTD_MODEL_API_KEY` 与环境变量引用的请求头。无持久会话目录时，Codex 临时 `config.toml` 仍使用环境变量传递 API Key，自定义请求头写入权限为 `0600` 的临时配置。
   - `ModelProviderConfig.api_key` 支持 `{{agentd:secret:<alias>}}` 占位符，由 `agentd-hook-secret-vault` 在 `BeforeStartRun` 阶段按授权解析并注册具名脱敏。
3. **标准 Skill 包目录外投影（`SkillSpec`）**：
   - 合并后的 `SkillSpec` 统一投影至工作区之外的每 Run 临时目录（校验无符号链接与路径穿越，零 `.git` 脏文件，保留源目录脚本 `0700` 可执行位），会话结束自动清理；支持原生 `--skill` 的驱动（如 `pi`）直接传递路径，其余驱动通过结构化 `SystemInstructions` 索引暴露 `SKILL.md` 路径与摘要。

## 11. `v0.15.0` Profile 私有临时根、存储 SPI 与工作区快照扩展规范
1. **Profile 私有临时根目录（`scratch_dir`）与崩溃清扫**：
   - 所有短命临时目录（Skill 投影 `tmp/skills/`、驱动隔离配置 `tmp/runtime-cfg/`、Diff 索引与安装暂存 `tmp/staging/`）统一收口至 Profile 私有 `scratch_dir`（默认 `<data_dir>/tmp`，可配置到 tmpfs / NFS / 容器卷），不再散落系统全局 `/tmp`（Unix Socket 目录除外，保留短路径规避 103 字节限制）。
   - 守护进程启动对账时自动清扫上次崩溃残留的 `runtime-cfg`、`skills` 与 `staging` 目录，严防临时凭据文件长期滞留磁盘。
2. **极薄存储扩展点（`spi.ArtifactStore` + `localfs`）**：
   - `internal/spi` 新增纯接口 `ArtifactStore`（`Name`/`Put`/`Get`/`Delete`/`List`）与动态注册表 `ArtifactStoreRegistry`，严禁在核心层硬编码具体存储实现或引入云厂商 SDK。
   - 内核仅内置零依赖 `internal/storage/localfs`（原子落盘 + SHA-256 校验 + 路径越界防护），默认落盘 `<data_dir>/artifacts`，挂载 NFS / SMB / K8s PVC / 容器卷后直接复用；平台/编排层对接 S3 / OSS / MinIO 通过一次性预签名 URL 推拉或流式 Export/Import RPC 注入，边缘机零长期云密钥落盘，未来亦可平滑扩展外部存储插件。
3. **可选工作区快照能力（`spi.WorkspaceSnapshottable`）**：
   - `WorkspaceProvider` 可选实现 `ExportSnapshot` / `RestoreSnapshot`；`gitworktree` 基于临时 `GIT_INDEX_FILE` + `git bundle` 生成轻量化 `.tar.gz` 快照（打包提交历史与未提交/未跟踪改动，自动遵守 `.gitignore`，支持普通与 Shadow Git Worktree），清理前一键存档、随时跨目录或跨机无损回退。

---

## 12. `v0.16.0`–`v0.19.0` 驱动语义对齐、上游错误分类与实时就绪探测规范

1. **多轮保活与 fail-closed 选项校验（`v0.16.0`）**：
   - `pi` 拆分轮次结束与会话关闭（支持多轮 `WHEN_IDLE` 与 `Compact`），并将持久化 `SessionStoreDir` 与临时 `PI_CODING_AGENT_DIR` 解耦；
   - `codex` 通过 `-c` 进程内覆写应用 `ModelProviderConfig` 并共享 Profile `SessionStoreDir`；
   - `claude` 将 MCP 临时配置收口至 `ScratchDir`，对不可落实的 MCP `allowed_tools` 明确 fail-closed 拒绝；
   - `acp` 与 `cursor` 对不可落实的 `model` / `wire_api` / `headers` 显式拒绝，并使 `runtimes.d/*.yaml` 的 `envAllowlist` 与 `capabilitiesOverride.supportsResume` 生效。
   - ACP 优先使用 `configOptions` 的模型选择器，兼容 Agent 在会话响应中返回的旧版 `models` / `session/set_model`。若模型选项将请求值归一化为基础模型和思考等级，只有返回的两个值都能完整对应请求时才判定成功。
   - Antigravity 保持 `runtime_id=antigravity` 并继续走 ACP。本机 `agy 1.5.27` 的 Headless NDJSON 已验证同进程多轮和按会话 ID 恢复。该版本的 `--settings` 拒绝逐会话 `mcpServers`，流式结果未上报上下文用量及窗口，也未提供可转发的宿主审批请求。冷启动样本与 ACP 有重叠。
   - ACP 会话握手、创建与选项设置共用 30 秒启动预算。原生 `session/resume` / `session/load` 共用其中最多 15 秒，调用方更早的截止时间优先。首选的 `resume` 返回方法不存在或明确提示改用 `session/load` 时，在同一个恢复预算内尝试已声明的 `load`。上游明确拒绝句柄时返回 `RESUME_REJECTED`，预算耗尽时返回 `TIMEOUT`，认证、传输错误和外层取消保留各自的失败分类。
2. **通用上游 HTTP 失败分类与诚实用量语义（`v0.17.0`–`v0.18.1`）**：
   - 全部内置驱动统一通过 `spi.ClassifyUpstreamFailure` 归一化上游网关错误（支持 `HTTP 401/402/403/429/5xx`、裸状态前缀 `401: {...}` 与 `extra_fields.{error_type,request_id,status_code,retry_after}`），准确映射 `AUTH_EXPIRED`、`BUDGET_EXCEEDED`、`POLICY_REJECTED`、`RATE_LIMITED`，绝不硬编码特定网关或厂商名；
   - `claude` 驱动在连续两次不可重试 `401 / authentication_error` 且无流式进展时自动快速失败并回收子进程，同时保留对 `429`/`503` 重试恢复的兼容；
   - `UsageMetrics` 诚实标注 `source`、`scope`、`complete`、`model_id`、`provider_id`、`reasoning_tokens` 与上下文窗口占用。
3. **细粒度认证就绪探测与并行心跳刷新（`v0.18.0`）**：
   - 全部内置协议族与外置插件上报 `RuntimeAuthState`（`AUTHENTICATED` / `UNAUTHENTICATED` / `NOT_PROBED` / `UNKNOWN` / `PROBE_FAILED`）、`probed_at` 与脱敏 `probe_error`（Codex 兼容解析可选 `quota_windows`，Cursor 诚实上报 `NOT_PROBED`）；
   - `spi.RuntimeRegistry.ProbeAll` 限制并发，在驱动开始时分配独立探测预算。心跳异步刷新并对短暂失败去抖。ACP 内置预设优先采用可验证的原生模型及认证探测结果，再使用握手元数据补足；执行使用同一套 ACP 会话、多轮、取消和 MCP 入口。
4. **Codex 探测预算与心跳去抖（`v0.19.0`）**：
   - 启动握手与账号查询分别最多等待 12、10 秒。`account/read` 出错后可用 `codex login status` 确认本机登录。模型列表（含分页）、配额和配置读取的上限分别为 6、3、2 秒。模型探测优先读取目录和默认选择，为进程清理预留时间。调用方的剩余时间不足以完成可选的额度查询时跳过该请求，保留账号查询已返回的额度，后续普通心跳再刷新。
   - 同时最多探测 3 个 Runtime。每个驱动取到执行槽后，主动探测限时 40 秒，心跳探测限时 15 秒（含清理预留），调用方更早的截止时间优先。首次目录异常时可暂存上次结果并标记为过期，明确的认证结果与合法空目录立即生效。详见[目录状态与探测约束](model-catalog.md)。

## 13. 审批能力与临时文件

Codex、Claude、Pi 和 ACP 驱动支持 `auto`、`ask`、`unattended`、`auto_safe`。agentd 的 Cursor 驱动以显式命令 `cursor-agent` 启动 print 模式，仅接受 `auto` 或默认模式。

- Codex 在原生和受管会话各自的 `CODEX_HOME` / `CODEX_SQLITE_HOME` 视图内执行、探测或列举相应会话。宿主审批校验 `approvalsReviewer=user`。Codex 配置负责执行逐服务 `allowed_tools`。自动放行 MCP elicitation 要求服务来自已核验的注册、服务锁定、无逐工具限制，且请求携带显式空表单。代供协议限于 `OPENAI_RESPONSES`。`0.175.0` 拒绝 `wire_api="chat"`，也缺少同时关闭全部用户配置并保留原会话存储视图的启动方式，驱动据此拒绝 `exclude`。在支持原生 Schema 的轮次，`turn/start` 直接透传 `outputSchema`；退出收尾时先关闭 `stdin` 再触发进程组终止，并在 `SIGKILL` 后短暂等待确认退出，避免误报 `CLEANUP_STATE_TIMEOUT`。Codex 与 DSH 均保留原生子模型元数据。
- Codex 将 `item/tool/requestUserInput` 中每个 `isSecret=true` 的问题映射为 `kind=secret`。未声明或显式为 `false` 的问题仍为 `question`。同组各题沿用原请求 ID、顺序、选项和自由输入规则。含保密题的原生帧仅保留脱敏占位，宿主从逐题控制事件读取提示。开启宿主交互时，空答案表示拒绝该题，逐题收齐后才回复原生请求。关闭宿主交互时整组拒绝。
- Claude 的逐服务 `allowed_tools` 要求 `exclude` 与唯一且无歧义的命名。首轮前回读 `get_settings` 确认有效的 `permissions.ask`，并通过 `mcp_status` 核对注册来源和原始工具名。审批依据结构化工具名。账号探测识别仅 `ANTHROPIC_API_KEY` 的配置，模型探测将 `get_context_usage` 的结果归到 `get_settings` 确认的实际模型。当前驱动未实现 `ListSessions`。
- Pi 以受管配置和内嵌 `managed.ts` 提供审批、宿主提问、`exclude`、stdio 与 Streamable HTTP MCP。逐服务 `allowed_tools` 同时检查直调与 codemode。`ListSessions` 分页读取原生持久会话，分叉调用 `--fork`。离线 `auth check` 的 `ready` 只确认本地凭据可用。
- ACP 权限回调按结构化工具名识别来源，支持撤回尚在 agentd 队列中的输入。原生能力依赖握手及预设适配。OpenCode 2.5.1 使用 `--standalone models`、`debug config` 和 `auth list --format json` 做原生发现，代供写入 V2 `providers` 配置并保留 V1 路径。连接记录提供本地凭据证据。通用驱动无法强制逐服务 `allowed_tools`，当前也未实现逐 Run `exclude`。对 `antigravity` 按 `cwd` 过滤会话列表，`gemini` 在缺少 ACP 列表 RPC 时以 `gemini --list-sessions` 发现可交给 `session/load` 的 UUID。

实机 CLI 版本与验收范围见[兼容性矩阵](runtime-compatibility.md)。

Claude 优先使用子进程环境中可写的绝对临时路径。路径缺失或无法创建文件时，使用 Profile scratch 根下的会话私有目录，并在进程组退出后清理。

### 会话目录的写租约与回收

支持按会话复用工作目录的提供方可实现可选的 `spi.WorkspaceSessionWriteKeyer`，用会话标识和工作区规格在 Prepare 前返回与准备结果一致的独占键。已实现 `WorkspaceWriteKeyer` 的提供方不受影响。等待者未获得写租约时不得准备或清理其他运行的目录。会话临时目录仅允许私有实际目录，不接管同名文件或符号链接，启动清理保留此类目录。托管终态清理由 `WorkspaceRunCleaner` 执行，并按明确配置和台账归属决定是否允许删除。

## 14. 托管仓库授权

`RepoCredentialResolver` 同时接收引用、规范化仓库地址、用途和目标引用。Profile 仓库凭据和 `run_cred:` 的短期 JSON 均须明确提供 `remote_url`、`purposes` 和 RFC 3339 的 `expires_at`，过期时刻起拒绝使用。用途仅允许 `read`、`write`。读操作用于克隆、拉取和查询。写操作必须另有 `write_refs`，只允许逐项列出的完整 `refs/heads/...`。禁止标签、通配符、删除、强推和隐式扩大权限。临时 Run 引用仅用于准备阶段读取。推送要求显式 Profile 引用，允许在同一授权内核对该分支的实际 SHA。

仓库标识保留协议、SSH 账号、路径大小写和 .git 后缀，统一主机大小写、默认端口与末尾斜线。拒绝含糊路径、HTTP 用户信息、查询、片段和非回环明文 HTTP。无绑定的旧凭据不自动授予任何仓库。解析器和工作区提供方均需核对，执行网络操作前再次检查期限。凭据只用于对应的 Git 子进程，禁止读取宿主登录信息、跟随认证重定向或改用其他仓库身份。

`WorkspacePusher` 是可选工作区能力。仅处理来自同一远端的托管 Git 工作树，核对归属、任务结束时的提交与当前 HEAD，使用完整提交 SHA 和单一目标引用执行普通快进推送。发送成功但未能确认目标 SHA 时报告未确认，不自动重试。

### 托管目录归属

提供方在准备完成时才给出写冲突键的，内核必须先取得租约再接管该目录。取得失败不得按新请求的清理策略删除已有托管目录。手动清理和推送都要在持有相同工作区写租约时复核托管台账中的任务、会话、提供方和路径归属。路径交给后续任务后，不再接受旧任务的删除请求。已经移除的目录不应触发重复删除。

会话目录在新任务的运行时和元数据就绪后交接。复用失败时保留原任务的台账与文件。创建后立即取消的无主目录仍需登记，以便按保留策略回收。

## 15. 运行时扩展与验证

OpenCode ACP 在支持的版本上协商子会话更新，处理已知父子关系和状态，兼容旧式转发。Claude 多层代理按父调用关联。ACP 工具启动、末帧补参、取消和重复投递按协议事件语义验收。
MCP 注册、运行时可见、服务器调用和结果投递分别验证。通用执行工具的名称无法单独证明 MCP 成功。Skill 文件投影不保证原生发现。

## 16. 原生清单与分叉锚点

可选 spi.RuntimeInventoryReader 使用调用方上下文和工作目录，独立查询 Skills、命令、MCP 服务与工具。按类别报告支持状态，部分结果不得伪装成完整清单。仅输出工具及服务标识和版本。禁用探测路径中的推理。原生会话的分叉能力只在适配了原生边界参数的驱动上声明。锚点取自成功解析的根事件，不能从助手文本推测。

## 17. 在线调整

可选 spi.EffortSession 通过 SetReasoningEffort(ctx, level) 修改空闲会话的档位。驱动负责串行设置和独立读取，无法确认时拒绝，禁止通过重开另一会话模拟切换。由守护进程处理命令重放与超时。

## 18. 原生会话入口

qwen-native 使用双向 stream-json SDK，dsh-native 使用 DSH SDK stdio，kimi-native 面向 KAP。原生入口不得静默改用另一个执行协议，显式要求的选项无法兑现时应返回不支持。Cursor 的可选 SDK 服务由宿主另行安装，使用声明式 ACP 清单，按会话隔离，仅向模型提供只读工具。因 SDK 未提供逐次操作的宿主授权回调，拒绝 MCP 与写入工具。不自动安装 CLI 或修改用户配置。

清单可通过 `spec.capabilitiesOverride.disableMcp: true` 禁止注入 MCP。该开关同时收窄安装探测和握手结果，必需服务在启动前拒绝，可选服务跳过。

## 19. 新增独立进程协议

bottega 使用 serve JSON Lines，muse 使用 MSP，droid 使用 stream-jsonrpc，qoder 使用 SDK daemon v2。每个入口在独立进程组中执行，单独核对会话身份、协议和权限。无法支持的选项在启动前拒绝。无模型回执的握手不能标为推理成功。

Qwen、Qoder 和 Droid 共享有界行传输与进程组清理，每个驱动独立解析其控制帧，私有握手不得进入用户事件。

## 20. OpenCode 的显式宿主审批

当 `approval_mode=ask`，OpenCode 通过 RunSpec 注入的 HTTP MCP 工具调用需在工具执行前等待宿主单次决定。查找工具目录不产生调用授权。拒绝或取消时不得向服务端提交该次工具调用。会话恢复后仍需逐次确认。保留上游拒绝规则，不修改用户持久配置。保持其他审批模式及普通 ACP 驱动的已有行为。

显式 ask 将工具型 HTTP 服务接入单会话的本地 MCP 桥。通过上游 SDK 发现工具，以实际 tools/call 的工具名和参数请求宿主授权，桥无法建立时拒绝必选服务，跳过可选服务。原生文件操作、stdio、CLI 自带工具仍依赖 ACP 原生权限回调。

上游可同时声明 prompts、resources、completions 等能力。单次审批桥只公布并转发工具，不暴露这些额外接口。常驻预热桥仍要求上游仅含工具。

## 目录准入与探测隔离

内置本地目录与 Git 工作树源目录在规范化路径后校验。动态权限只作用于本机启动请求的工作目录或本地仓库源，不扩展到插件、目录 Skill、快照还原或远程派单。目录拒绝带独立错误码。LOCAL 探测使用独立的有界并发槽，不与账户和模型争用。每个探测任务遵守调用上下文，插件替换使缓存失效。

Codex 从 model/list 的 serviceTiers 中读取 priority，旧版本兼容 additionalSpeedTiers 的 fast。只在显式请求时向 turn/start 发送 serviceTier，后续轮次保持该请求。旧目录未声明时保持未知，不根据模型名推测。

### ACP 人工拒绝

宿主明确拒绝且没有指定选项时，优先选择运行时声明的 reject_once。没有单次拒绝选项时返回取消，不能替用户选择永久拒绝。请求超时、断线或轮次被取消时仍返回取消。

内核在派发超时答复时通过调用上下文标注 spi.InteractionTimedOut。仅内置驱动读取该标志，不改变宿主协议字段、请求期限或已记录的结果。

## 21. 可选只读上下文占用补齐（`spi.ContextUsageReader`）

部分运行时在事件流中不会上报上下文占用（如缺少 `usage_update`）。驱动可按需实现可选接口 `spi.ContextUsageReader`，由 `spi.RuntimeRegistry.ReadContextUsage` 在 `GetRun` 阶段统一按需调用，内核不引入运行时名称分支，也不修改既有协议或事件流：

- **既有有效值优先**：仅当 `UsageMetrics.context_used_tokens` 或 `context_window_tokens` 缺失（为 0）时尝试补齐；已有字段原样保留，且不覆盖累计计费、模型或完成态标记。若原本无 `UsageMetrics`，补齐结果标记 `source = RUNTIME_REPORTED`、`complete = false`、`scope = UNSPECIFIED`。
- **严格只读与安全校验**：仅在本地只读打开驱动自有的持久化会话缓存，限制根目录与规范会话标识（如 UUID），拒绝符号链接、非普通文件、超限大小、版本不符、工作目录不匹配或非法数值；缺失、不可读或校验失败均静默忽略，不影响 `GetRun`。
- **历史运行边界**：`GetRun` 不做跨 Run 全表扫描；仅使用当前 Run 自身的起止时间窗（`started_at` 至 `completed_at`，无 `completed_at` 的终态回退至 `runs.updated_at`）比对文件修改时间。非终态 Run 仅在仍为本进程活跃运行时读取，缺少有效起止时间或孤立/待对账 Run 一律跳过，避免把续聊或外部 CLI 产生的新统计回填到历史 Run。

## 22. 空闲会话按轮换模（`spi.ModelInputSession`）

可选接口 `spi.ModelInputSession` 定义：

```go
DeliverModelInput(ctx context.Context, commandID string, sender *agentdv1.ActorRef, input *agentdv1.DeliverInputCommand, turnModel *agentdv1.TurnModelOptions) (*agentdv1.CommandResult, error)
```

- 仅在本地空闲、无排队轮次且无待处理交互的会话上由内核调用（`input.mode == DELIVERY_MODE_WHEN_IDLE`），驱动负责在不关闭旧 Run、不重启 CLI 进程的前提下按显式 `turnModel`（`model` 与可选 `reasoning_effort`、`service_tier`）投递该轮输入。
- 若驱动或当前会话明确无法兑现该换模请求，必须在发送任何用户消息前返回 `DELIVERY_STATUS_REJECTED_UNSUPPORTED`；严禁静默忽略换模字段并投递给旧模型。
- 一旦已尝试向底层运行时发送请求后发生错误，不得返回 `DELIVERY_STATUS_REJECTED_UNSUPPORTED`。
- 驱动不得依赖自行上报事件来修改 `RunInteractionPolicy.turn_model`；内核负责将经校验的 `turn_model` 附着在对应 `USER_INPUT` WAL 记录（包括驱动 echo）上，并在命令回执事务中原子持久化 `RunInteractionPolicy.turn_model`（同时保留所有非模型字段）。

### 保留队列的中断

可选 spi.TurnInterruptSession 接收当前已落盘根轮次的 turn_id。驱动在原生请求前再次匹配，过期请求不操作新轮次。Codex、ACP、Qwen 使用该接口。ACP 在每轮开始时生成进程内唯一的轮次 ID，并标注在根 TURN_STARTED 和 TURN_ENDED 上。未实现此接口的驱动仅在无排队轮次时沿用 Abort。旧 AbortRun 的清队列策略保持不变。

### 首次打开前的进程准备

可选 spi.ProcessPreparer 只在私有空目录启动并完成初始化握手。驱动不得创建原生会话或投递输入。spi.PreparedProcess 由内核交给一个匹配的 OpenSession 或关闭回收。只有在未创建会话且没有投递输入时才可返回 spi.ErrWarmUnavailable 退回普通启动。打开时使用实际授权的工作目录、模型、审批与交互策略，禁止复用载有其他运行状态的进程。不能通过会话参数传递目录的驱动不启用此优化。对依赖进程启动目录的项目级配置使用普通启动。

DSH 若仍有未同步的旧版 settings.yaml，迁移必须等到正式启动。启动文件、凭据文件或可执行文件的元信息变更时丢弃准备进程。新消息先于初始化完成时最多合并等待 2 秒，超时取消空进程并走普通启动。一旦进入真实会话创建，保留原错误，禁止推测性重发。

本机 DSH 准备进程在建会话时会等待两个内置服务查询模型目录。仅对已确认使用原始默认配置的目录服务，用 DSH 自带的临时启动覆盖将每次目录请求上限设为 600 毫秒。目录参数只写入固定的服务标识和目录超时值。配置已有自定义项、目标不唯一或无法校验时保留原设置。覆盖文件与进程一起回收，不修改用户配置、推理超时、凭据或指定模型。仍须通过正常选模确认，不接受隐式替代。

### DSH 兼容启动与正文预览

若 settings.yaml 只有已由当前配置覆盖的模型提供方，允许使用仅本进程生效的 DSH 启动补丁关闭重复导入。只读探测禁止触发旧文档迁移。不能确认等价时不预热，正式启动沿用原生导入。只有旧文档的提供方尚未设置时，从旧文档读取模型目录，绝不覆盖当前已配置或已禁用的提供方。目录限时仅用于默认服务。

可选 spi.AssistantPreviewSource 返回当前可见正文、递增版本和下一次变化时关闭的通道。内置 DSH 使用命令行补丁加载观察插件，监听公开的 agent/assistant-stream。只接受当前会话的正文增量，忽略工具、推理及子会话。首段立即提供，后续由宿主合并读取。丢弃的尝试、正式输出和回合结束都会清除临时数据。无法加载插件时保持标准输出路径，不重发提示词。

### 本机会话的工作区权限

Codex 驱动仅在显式要求工作区写入时，为新建、恢复及分叉的线程设置 workspace-write。要求启动响应确认工作目录、工作区写入策略和审批方式，然后才交付第一条消息。预热阶段不授予写权限。auto 继续允许宿主接收问题，不授予主目录或其他会话的写入权限。未选择此项时沿用原生配置。

工作树提供方只在显式恢复受管工作树时核验同一会话、源目录和 Git 注册信息。恢复沿用原始基线和保留策略。受保护的手动移除在工作树锁内复查归属、分支、基线及包含忽略文件的工作区状态，不强制删除、不删除分支、不清扫其他注册记录。对于新建的本机托管 Git 工作树，`ApplyWorkspaceMerge` 在核验共享基线、源分支与 HEAD 未移动、工作区和索引干净、目录授权以及 `expected_merged_tree_sha` 后，可直接回写普通文件（保留权限与回滚日志，不暂存、不提交、不移动引用）。

本机 prior_context 作为同一条用户输入的参考前缀，仅在打开驱动时合成。原生会话可以保存合成后的实际输入。语义记录沿用用户原始正文与 input_id，不将历史伪装成新的操作或系统指令。

### 驱动持有的待发送队列
可选 spi.InputQueueSession.WithInputQueue 在与实际出队相同的锁或串行执行器内提供有序快照并提交至多一次变更。回调只作内存校验，不做外部调用。文字替换必须同步更新真实请求体，保留输入、发送者和命令身份。多模态条目不可替换文字，移动时保留全部原始数据。已出队的输入不可更改。驱动不拥有的上游原生队列不实现该接口。

### 容器内隔离执行扩展 SPI（`spi.SandboxExecutor` / `spi.SandboxProvisioner`）
- **驱动侧声明**：支持在隔离容器内执行的内置驱动通过 `SupportsSandboxExecution() bool` 显式声明能力，并在 `req.Sandbox != nil` 时将 `StartProcess` 委托给 `spi.SandboxExecutor`、通过 `ResolveStaging` 映射 `/run/agentd/{cfg,skills,session,tmp}`；未适配驱动由内核在启动前 fail-closed 返回 `FAILURE_CODE_UNSUPPORTED_OPTION`。
- **工作区侧实现**：容器沙箱提供方（如 `internal/workspaces/docker`）在 `PreparedWorkspace.Sandbox` 返回 `spi.SandboxExecutor`，并可实现可选接口 `spi.SandboxProvisioner`（镜像预拉、有界 standby 槽位、按 Digest 缓存的容器内 `ProbeImageRuntimes`、启动期 `ReapOrphans` 与 `SandboxMetrics`）以及 `spi.SandboxIdleReclaimer`（定时回收过期 standby / 空闲 `PER_SESSION` 容器并在关闭时 `CloseSandboxes`）。详见[容器内隔离执行规格](sandbox-execution.md)。
