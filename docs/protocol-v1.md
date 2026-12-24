# agentd 协议与多语言 SDK 规格说明书（`agentd.v1`）

> **唯一事实源**：[`proto/agentd/v1/`](../proto/agentd/v1)  
> **工具链**：Buf v2（`buf lint` + `buf breaking`）+ `protovalidate`  
> **生成目标**：Go (`connect-go`)、Java (`grpc-java`)、TypeScript (`connect-es` / `protobuf-es`)

---

## 1. 协议分层：五组清晰分离的 gRPC / Connect 服务（共 78 个 RPC）

`agentd.v1` 将通信契约拆分为五组职责正交的服务，均由同一套 Protobuf 消息模型支撑（完整逐方法参考见自动生成的 [Protobuf RPC 契约参考](protocol-reference.md)）：

| 服务 | 文件 | RPC 数 | 方向与传输 | 消费方 |
|---|---|---|---|---|
| **`DaemonService`** | [`daemon.proto`](../proto/agentd/v1/daemon.proto)（含 [`local_host.proto`](../proto/agentd/v1/local_host.proto) 消息） | 44 | 本机客户端 → `agentd`（UDS / Named Pipe / Loopback HTTP+Bearer） | `agentd` CLI、本地脚本、桌面 IDE/应用、`sdk/go/local` |
| **`ControlPlaneService`** | [`control_plane.proto`](../proto/agentd/v1/control_plane.proto) | 13 | `agentd` → 控制面（主动出站 HTTP/2 Connect/gRPC，支持 HTTP/1.1 长轮询兜底） | 外部研发平台、Java/Spring Boot 平台、`sdk/go/cpkit` |
| **`DriverPluginService`** | [`driver_plugin.proto`](../proto/agentd/v1/driver_plugin.proto) | 11 | `agentd` → 外置驱动插件（`hashicorp/go-plugin` 本地 gRPC） | 社区/第三方非内置 Driver（Go/TS/Python/Rust） |
| **`HookPluginService`** | [`hook_plugin.proto`](../proto/agentd/v1/hook_plugin.proto) | 6 | `agentd` → 外置生命周期钩子插件（`hashicorp/go-plugin` 本地 gRPC） | 企业合规/审批/密钥库 Hook（如 `agentd-hook-secret-vault`） |
| **`WorkspacePluginService`** | [`workspace_plugin.proto`](../proto/agentd/v1/workspace_plugin.proto) | 4 | `agentd` → 外置工作区插件（`hashicorp/go-plugin` 本地 gRPC） | 容器/MicroVM/远程构建沙箱扩展 |

### 多协议零代理互通
- Go 服务端与客户端采用 **`connect-go`**，同一个 HTTP handler 同时原生处理 **Connect（HTTP/1.1 + HTTP/2 JSON/Binary）**、**标准 gRPC（HTTP/2）** 与 **gRPC-Web**。
- Java / Spring Boot 控制面直接使用标准 **`grpc-java`** 即可无代理双向流对接 `agentd`。
- TypeScript / Web / Node 客户端使用 **`@connectrpc/connect`** + **`@bufbuild/protobuf`**，可直连后端或本地 Loopback。

---

## 2. 统一单流模型：`RecordEnvelope`

严格采用「**控制帧与原生帧共用同一单调序号，投影不损原始证据**」原则（参考 OAR Apache-2.0 Record Stream 规范）：

```text
RecordEnvelope {
  stream_id          : string       // 单次底层 Runtime 进程打开的唯一流 ID
  seq                : uint64       // 流内严格从 1 开始单调递增，幂等键 = (stream_id, seq)
  observed_at        : Timestamp    // agentd 观测时间（UTC）
  session_id         : string       // 逻辑会话 ID
  run_id             : string       // 逻辑运行 ID
  turn_id            : string       // 逻辑轮次 ID（如已进入 Turn）
  native_session_id  : string       // 底层 CLI 原生会话句柄（可选）
  agent_path         : []string     // 空数组 = 根 Agent；["call_123", ...] = 子代理归因路径
  span_id            : string       // 工具调用 / 子步骤关联 ID（可选）
  redacted           : bool         // 是否已触发密钥脱敏改写
  payload            : oneof {
    control_event    : ControlEvent // 生命周期、输入投递回执、能力声明、用量、终态、错误
    semantic_event   : SemanticEvent// 标准化投影：思考/文本增量、工具调用/结果、子代理边、审批请求
    native_frame     : NativeFrame  // 原始脱敏后的原生线协议帧（JSON/Bytes），供审计与高保真回放
  }
}
```

### 关键不变量
1. **幂等写入**：控制面按 `(stream_id, seq)` 主键/唯一索引执行 `INSERT ... ON CONFLICT DO NOTHING`，并返回已连续落盘的最大 `acked_seq`。
2. **Resume != Replay**：底层 CLI 原生 `resume` 只保证模型上下文续接，不保证重放历史事件；完整历史回放永远由 `agentd` WAL 与控制面持久化流负责，重开进程开启新 `stream_id` 并通过 `parent_stream_id` 串联。内核的凭据脱敏仅针对出网与落盘事件流，不影响原机底层 CLI 的原生会话上下文。
3. **用户输入必落流**：所有启动 `prompt`、后续 `DeliverInput` 内容与交互应答必须经脱敏后作为标准 `RecordEnvelope`（`SEMANTIC_EVENT_KIND_USER_INPUT` / `CONTROL_EVENT_KIND_INTERACTION_RESOLVED`）原子写入本地 WAL，确保多端镜像与平台侧续聊具备完整无缺的对话历史。
4. **归因诚实性**：Runtime 无法可靠区分父子代理时，能力快照声明 `ATTRIBUTION_TIER_OPAQUE`，绝不靠正则猜文本伪造 `agent_path`。
5. **流式载荷限长**：在写入 WAL 和发布订阅前，内核先完整脱敏，再对超限的 `NativeFrame.raw_json` 和 `SemanticEvent.{arguments_json,result_json,text}` 按字段生成有界预览。JSON 预览是包含 `truncated`、`original_bytes` 和 `preview` 的有效对象，长度以脱敏后的字节数计。原生帧发生截断时 `NativeFrame.truncated` 为 `true`。控制事件和结构化终态摘要保持原有处理规则。

6. **续读位置**：`SubscribeEvents` 的 `after_seq` 表示该流最后一条已处理的记录，只返回严格大于它的序号。直连请求仅传 `run_id` 时使用该任务的当前流，仅传 `stream_id` 时按流回放。同时提供两者时须先核对流的归属，组合不存在则在发送任何记录前返回 `NOT_FOUND`。带 Run 作用域的调用继续按其协作授权和令牌有效期校验。
7. **唯一任务终态**：驱动通过 SPI 上报的 `RUN_TERMINAL` 在写入 WAL 前归类为 `RUNTIME_ENDED`（枚举值 12）。该事件保留驱动报告的状态、用量和错误。子智能体结束不终止根任务。内核在排空事件、核对清理结果后，随任务最终状态原子提交唯一的 `RUN_TERMINAL`。订阅遇到旧 WAL 中位于流末尾之前的 `RUN_TERMINAL` 时，将其作为 `RUNTIME_ENDED` 返回，保留原始序号和存量数据。

---

## 2.5 混合直连同步、能力双轨注入与跨端协同扩展（`v0.5.0` 增量契约）

所有新增契约严格向后兼容 `agentd.v1`（仅追加新枚举、新消息与新 RPC，不改动既有字段号与语义）：

### A. Run 归属、协同授权与本地上报模式（`common.proto`）
- **`RunOrigin`**：`RUN_ORIGIN_LOCAL`（本机直连发起，`lease_epoch = 0`，不受控制面 Lease Fencing 干扰）| `RUN_ORIGIN_CONTROL_PLANE`（控制面派发，`lease_epoch > 0`）。
- **`CollaborationMode`**：`COLLABORATION_MODE_LOCAL_ONLY`（本地 Run 默认：平台侧只读，拒绝远端控制指令）| `COLLABORATION_MODE_SHARED`（本地显式开启：允许经平台鉴权的协作者经 `ControlPlaneService` 发送 `DeliverInput`/`AnswerInteraction`/`Abort` 或按 `native_session_handle` 续接会话）。
- **`LocalSyncMode`**：`LOCAL_SYNC_MODE_OFF` | `LOCAL_SYNC_MODE_METADATA_USAGE` | `LOCAL_SYNC_MODE_FULL_REDACTED`（平台侧交互式查看全文与续聊的前置条件）。
- **`CapabilityBundle` 与 `PolicyGuardrails`**：强类型载荷（禁止 `map[string]any`），涵盖 `bundle_version`、`mcp_servers`（支持 `locked` 防覆盖标志）、`instruction_layers`（按 `priority` 有序拼接）、`policy`（允许的 runtime/模型/工作区模式、远端隔离约束、同步模式边界）与 `env_defaults`。

### B. `ControlPlaneService` 增量 RPC（`control_plane.proto`）
| RPC | 方向与语义 | 关键不变量 |
|---|---|---|
| `SyncLocalRun` | `agentd` → 平台 | 异步同步 `RUN_ORIGIN_LOCAL` 的元数据、状态、`collaboration_mode`、用量、终态及续接锚点（`session_id` / `native_session_handle` / `workspace_summary`）；无 Lease Fencing 杀断语义 |
| `PushLocalEvents` | `agentd` → 平台 | 仅在 `LOCAL_SYNC_MODE_FULL_REDACTED` 下按 `(stream_id, seq)` 批量续传脱敏 WAL 记录并推进独立观测游标 |
| `SyncCapabilityBundle` | `agentd` → 平台 | 按 `current_version` 增量拉取平台下发的 `CapabilityBundle` 与 `PolicyGuardrails`；`HeartbeatResponse` / `AttachResponse` 携带最新 `capability_bundle_version` 触发及时刷新 |

不同本地 Run 的 `SyncLocalRun` 可以并发，同一 Run 同一时间只发送一份快照。拒绝或传输错误保留未确认修订并单独退避。迟到的拒绝不会延迟新修订，重连后继续处理积压任务。

本地 WAL 从控制面首次接受 `SyncLocalRun` 后开始上传。首次确认可恢复已明确记录为 `not_found` 的流。控制面下发允许共享及全量脱敏同步的新能力包时，仍活跃且明确记录为 `permission_denied` 的流可从已确认游标恢复。

SQLite 迁移 `0009_local_stream_rejection_recovery.sql` 增加拒绝原因列。历史拒绝的原因保留为空，原拒绝标记与游标继续有效。元数据确认和通用能力包刷新都保留这类拒绝标记。原因未知且仍有未确认事件的本地全量同步流可从本机回放，受 GC 保护。重新上传此类历史流需要对该流的明确授权。

> 平台对 `COLLABORATION_MODE_SHARED` 本地会话下发的控制指令仍复用 `CommandEnvelope`（携带 `sender: ActorRef`）；若目标本地会话处于 `COLLABORATION_MODE_LOCAL_ONLY`，`agentd` 必须直接拒绝并返回 `FAILURE_CODE_COLLABORATION_DISABLED`。

### C. `DaemonService` 增量 RPC（`daemon.proto`）
| RPC | 方向与语义 |
|---|---|
| `ListRuns` | 分页查询本机全部活跃与历史 Run（同时覆盖本地与平台派发 Run，支持按 `origin`、`state`、`session_id` 过滤，强制带 `limit` 与游标） |
| `WatchDaemonEvents` | 服务端流，实时广播守护进程级事件（Run 创建/终态、能力包生效版本变更、协同开关变更、控制面隧道连接状态变更） |
| `SetRunCollaboration` | 本机显式切换指定本地 Run 的 `CollaborationMode`（`LOCAL_ONLY` ↔ `SHARED`），触发异步同步通知平台 |
| `GetEffectiveCapabilities` | 返回当前 Profile 合并后的有效能力与策略快照（敏感凭据脱敏），供本地编排壳渲染与校验 |

---

## 2.6 运行时扩张与 OAR 互操作原语扩展（`v0.7.0` 增量契约）

继续严格向后兼容 `agentd.v1`（仅追加字段、枚举值与新 RPC，不改动既有字段号）：

- **新增协议族**：`ProtocolFamily` 追加 `PROTOCOL_FAMILY_PI = 5`（Clean-Room 原生 `pi --mode rpc` 协议族），并在内置 ACP 预设追加 `gemini`（`gemini --acp`）。
- **原生上下文压缩（`Compact`）**：
  - `CommandEnvelope` 追加 `CompactCommand compact = 15`（可选 `instructions`）；
  - `DaemonService` 追加 `CompactRun(CompactRunRequest) returns (CompactRunResponse)`；
  - 底层驱动通过可选扩展接口 `spi.CompactingSession` 诚实实现，不支持压缩的 Runtime 明确返回 `DELIVERY_STATUS_REJECTED_UNSUPPORTED`。
- **结构化多模态与文件上下文输入（`InputPart`）**：
  - `RunSpec` 追加 `repeated InputPart input_parts = 21`，`DeliverInputCommand` 追加 `repeated InputPart parts = 4`（支持 `text` / `image` / `file_ref`，与纯文本 `prompt`/`content` 完全兼容并经 `Redactor` 脱敏）。
- **条件化 MCP 注入（`McpServerSpec`）**：
  - 0.22.0-dev 增量：平台在锁定的 HTTP 服务上设置 `allow_ephemeral_bearer_token = true`，必须给定名称和端点，不得预置 `bearer_token`。同一 Runtime 下该服务名需唯一。发起方不得自行声明此选项。
  - 对已选中的此类服务，受信 `BeforeStartRun` 通过 `RunSpecPatch.mcp_bearer_tokens` 按名称提供本次运行的原始令牌。每个目标只接收一次，拒绝空值、未匹配名称、同名服务覆盖和缺失凭据。未被选中的可选服务不要求令牌。未开启时保持原有静态凭据行为。
  - 新协议先升级守护进程、再启用策略，旧版本可能忽略新增字段。注入不修改能力包，不复用进程。凭据的签发、有效期及撤销由外部服务管理。
  - 追加 `bool optional = 10` 与 `repeated string target_runtimes = 11`：当 `target_runtimes` 非空时仅匹配指定 Runtime；当 `optional = true` 且目标 Runtime 不支持对应 MCP 传输时跳过注入而非阻断运行，避免默认能力包误杀轻量插件。
- **Git 工作区终态元数据采集**：通过可选 `spi.WorkspaceInspector` 在 Run 终态自动填充 `WorkspaceSummary.checkout_branch` / `head_sha` 与 `CompleteRunRequest.workspace_branch` / `workspace_head_sha`。

---

## 2.7 会话分叉、底层会话发现、多模态全驱动覆盖与 Cursor 协议族（`v0.8.0` 增量契约）

继续严格向后兼容 `agentd.v1`（仅追加字段、枚举值与新 RPC）：

- **新增协议族与能力声明**：
  - `ProtocolFamily` 追加 `PROTOCOL_FAMILY_CURSOR = 6`（Clean-Room 原生 `cursor-agent -p --output-format stream-json` 协议族），内置 ACP 预设追加 `qwen`（`qwen --acp`）；
  - `RuntimeCapabilities` 追加 `supports_fork = 11`、`supports_session_list = 12`、`supports_image_input = 13`。
- **会话分叉（`ForkRun` / `RunSpec.fork_session`）**：
  - `RunSpec` 追加 `bool fork_session = 22`（当与 `native_session_handle` 同时提供时，从源会话分叉出独立新会话而非覆写源会话；不支持分叉的 Runtime 启动前诚实返回 `FAILURE_CODE_UNSUPPORTED_OPTION`）；
  - `DaemonService` 追加 `ForkRun(ForkRunRequest) returns (ForkRunResponse)`，基于已有 `source_run_id` 自动继承源运行时/模型/工作区锚点与 `native_session_handle`，派生独立 `session_id` 与 `run_id`。
- **底层历史会话发现（`ListRuntimeSessions`）**：
  - `DaemonService` 追加 `ListRuntimeSessions(ListRuntimeSessionsRequest) returns (ListRuntimeSessionsResponse)`（强制分页 `limit` + `cursor`），返回结构化 `RuntimeSessionInfo`；
  - 驱动通过可选扩展接口 `spi.SessionLister` 实现（如 Codex `thread/list`、ACP `session/list`）。
- **全协议族多模态输入落地**：`acp`、`claude`、`codex`、`pi` 均支持结构化 `InputPart`（`text` / `image` / `file_ref`），对不支持图片输入的 Runtime 诚实降级或拒绝。

`ListRuns` 按 `started_at`、`run_id` 降序排列，游标记录上一页最后一条 Run 的两个排序字段。同一请求中的多个 `states` 取并集。旧数据按租约判断来源（有租约为平台派发），默认协同模式为 `LOCAL_ONLY`，同步模式为 `OFF`。

---

## 2.8 生命周期扩展钩子、外置工作区插件与驱动插件能力齐平（`v0.9.0` 增量契约）

继续严格向后兼容 `agentd.v1`（仅追加枚举值、字段与新插件服务文件）：

- **外置生命周期钩子 SPI（[`proto/agentd/v1/hook_plugin.proto`](../proto/agentd/v1/hook_plugin.proto)）**：
  - 新增 `HookPluginService`（基于 `hashicorp/go-plugin` gRPC，`~/.agentd/plugins/agentd-hook-*`）与轻量声明式 ProtoJSON stdio 钩子（`~/.agentd/hooks.d/*.yaml`，零 `sh -c` 拼接），均统一映射至内核 `spi.LifecycleHook`；
  - 覆盖 5 个粗粒度切点：`BeforeStartRun`（准入与受控 `RunSpecPatch`）、`AfterWorkspacePrepare`（工作区预热与动态环境注入）、`BeforeDeliverInput`（投递前审核/改写）、`EvaluateInteraction`（自动审批或透传人工/控制面）、`AfterRunCompleted`（工作区清理前终态归档与元数据补全）；
  - 安全底线：`Redactor` 脱敏永远先于外置钩子执行，钩子改写后的 `RunSpec` 必须重新经过 `PolicyGuardrails` 复验且新增凭据自动注册进 `Redactor`，绝不挂在逐帧 `RecordEnvelope` 热路径上；新增 `FAILURE_CODE_HOOK_REJECTED = 16`。
- **外置工作区 / 沙箱插件 SPI（[`proto/agentd/v1/workspace_plugin.proto`](../proto/agentd/v1/workspace_plugin.proto)）**：
  - `WorkspaceMode` 追加 `WORKSPACE_MODE_PLUGIN = 4`，`WorkspaceSpec` 追加 `string plugin_driver = 11` 与 `map<string, string> plugin_options = 12`，`WorkspaceSummary` 追加 `string driver = 7`；
  - 新增 `WorkspacePluginService`（`~/.agentd/plugins/agentd-workspace-*`），支持 `PreparePluginWorkspace`、`InspectPluginWorkspace`、`CleanupPluginWorkspace`，并通过可选 `spi.WorkspaceCleaner` 在 `AfterRunCompleted` 钩子完成后执行资源回收。
- **外置驱动插件能力齐平（[`proto/agentd/v1/driver_plugin.proto`](../proto/agentd/v1/driver_plugin.proto)）**：
  - `GetPluginManifestResponse` 追加 `bool supports_compact = 5` 与 `bool supports_session_list = 6`；
  - `DriverPluginService` 追加可选 RPC `CompactPluginSession` 与 `ListPluginSessions`，对未实现该 RPC 的存量插件优雅返回 `DELIVERY_STATUS_REJECTED_UNSUPPORTED` / `FAILURE_CODE_UNSUPPORTED_OPTION`。

---

## 2.9 本地/影子 Worktree 并行、三方合并检测与作用域同伴感知（`v0.10.0` 增量契约）

继续严格向后兼容 `agentd.v1`（所有能力均为可选字段或增量 RPC，供上层编排器与客户端按需启用）：

- **本地 Git 直建 Worktree 与非 Git 目录 Shadow Git Worktree**：
  - `WorkspaceSpec` 追加 `bool allow_shadow_git = 13` 与 `string shadow_base_id = 14`：当 `mode = WORKSPACE_MODE_GIT_WORKTREE` 且仅提供 `local_path`（无 `repo_url`）时，若 `local_path` 已是 Git 仓库则直接创建 linked worktree；若是非 Git 目录且显式声明 `allow_shadow_git = true`，则在 Profile 私有目录建立目录外影子 Git 仓库（绝不在原目录创建 `.git`），按 `(local_path, shadow_base_id)` 共享同一 `base` 快照提交并派生 worktree；
  - `WorkspaceSummary` 追加 `bool shadow_git = 8` 与 `string base_sha = 9`（保持路径不泄漏）；
  - `DaemonService` 追加 `GetRunDiff(GetRunDiffRequest)`（支持未提交改动快照与有界补丁）与 `CheckMergeWorkspaces(CheckMergeWorkspacesRequest)`（基于 `git merge-tree --write-tree` 内存三方合并预检，支持冲突文件详情与乐观锁保护下的显式 `apply_to_local_path` 回写）。
- **作用域同伴感知与最小权限双通道（Host MCP Broker + Scoped Run Token）**：
  - 新增 `enum AgentVisibility`（`OFF` / `SIBLINGS_READONLY` / `SIBLINGS_COLLABORATE`）；
  - `RunSpec` 与 `RunSummary` 追加不透明 `string workspace_group` 与 `AgentVisibility agent_visibility`（默认 `OFF`）；`PolicyGuardrails` 追加 `AgentVisibility max_agent_visibility = 10`；`ListRunsRequest` 追加 `string workspace_group = 6`；
  - `DaemonService` 追加 `ListSiblingRuns(ListSiblingRunsRequest)`；
  - 当 Run 显式启用 `agent_visibility >= SIBLINGS_READONLY`（且 `workspace_group` 非空）时，守护进程自动为其挂载基于 `internal/mcpbroker` 的可选 HTTP Host MCP Server（暴露 `agentd_self_context`、`agentd_list_siblings`、`agentd_sibling_diff`、`agentd_read_sibling_tail` 及受控 `agentd_message_sibling`），并同步注入仅限同组权限的短期 **Scoped Run Token**（供不支持 HTTP MCP 的 Runtime 通过只读 CLI 感知同伴，绝不暴露 Profile 主 Token，Run 结束即吊销）。

---

## 2.10 Pre-1.0 安全加固、持久化原子性与契约收敛（`v0.11.0` 增量契约）

继续严格向后兼容 `agentd.v1`，面向 `v1.0.0` GA 冻结前收口全部 P0/P1 安全、可靠性与契约缺口：

- **默认安全监听与最小权限闭环**：
  - Profile 默认启用 `local_auth = true`；无鉴权状态下严格拒绝非回环 TCP 监听，且签发 Scoped Run Token 前强制确认主鉴权已启用；
  - `remote_dispatch_mode` 空值统一收敛至 `isolated_only`。未选择仓库、宿主目录或其他工作区后端的远程 Run 在 `scratch/ephemeral/<run_id>` 使用逐 Run 私有空目录（`WORKSPACE_MODE_EPHEMERAL`），退出时回收；显式宿主目录仍受隔离策略约束。
  - 只有显式选择 `WORKSPACE_MODE_EPHEMERAL` 并开启 `reuse_existing_worktree` 时才允许同会话复用目录。需要非空会话标识。保留目录与逐次空目录隔离，默认 KEEP，ON_SUCCESS 仅在成功后清理，ALWAYS 在终态清理。写租约、等待上限、手动清理及托管回收均须保护其他在用的或已交给后续运行的目录。复用只涉及工作目录，不改变运行身份、审批、会话进程复用或工具权限。

  - 本地事件流遇到永久拒绝，或 Run 已终态且服务端找不到目标时，将拒绝写入本地 SQLite，保留 WAL 与已确认游标。
  - Run 进入终态前立即吊销 Scoped Run Token 并终止关联订阅，且在目标锁内复验令牌有效性。
- **本机 Git 工作树写回**。仅 ApplyWorkspaceMerge 可写回新建的本机托管工作树。目标固定为创建时的源仓库根目录，要求各路共享起点、源分支和 HEAD 未移动、工作区与索引干净且仍有授权。以预检树 SHA 校验后写入普通文件，保留权限与回滚日志，不暂存、不提交、不移动引用。外部复用、远端克隆、恢复快照及未记录来源的旧工作树不能写回。
- **合并写盘分离与幂等重放契约**：
  - `DaemonService` 新增独立 `ApplyWorkspaceMerge(ApplyWorkspaceMergeRequest) returns (ApplyWorkspaceMergeResponse)`，要求显式携带 `expected_merged_tree_sha`，可选携带 `idempotency_key`（将只读预检 `CheckMergeWorkspaces` 与写盘应用彻底分离）；
  - `StartRunRequest` 与 `ForkRunRequest` 追加可选 `idempotency_key`，统一创建重试语义；
  - `WatchDaemonEventsRequest` 追加 `after_seq = 1`，`DaemonEvent` 追加单调 `seq = 6` 与 `resync_required = 7`。从零开始时仅订阅后续事件，有效的非零游标会补发缓冲区内的事件。游标不在当前守护进程保留范围时，发送重新同步标记并结束订阅；
  - `ListSiblingRunsRequest` 追加 `cursor = 4`，`ListSiblingRunsResponse` 追加 `next_cursor = 3` 与 `truncated = 4`；
  - `AckCommandRequest` 追加 `lease_epoch = 3`，`AckCommandResponse` 追加 `fenced = 2` 与 `duplicate = 3`；
  - `DaemonService` 新增 `RunGC(RunGCRequest) returns (RunGCResponse)` 用于受控清理过期终态记录与孤儿受管工作树。
- **脱敏、排空、影子回写与插件安全加固**：
  - 全出口统一执行 `Redactor` 脱敏（含命令错误/回执、WAL `ActorRef` 全字段与 `GetRunDiff` 先脱敏后截断，历史无动态红线表的 Run 对 Scoped 调用拒绝原样补丁）；
  - `Kernel.Shutdown(ctx)` 解除启动期准入长锁阻塞，支持可取消排空并将超时错误上报退出码；
  - `Subscribe` 慢消费者溢出自动触发 WAL 游标补读，杜绝永久漏帧；
  - 影子工作区回写落地持久化恢复日志、保留原文件权限位（绝不放宽 `0600`）并在移动备份后二次校验基线；本地 Git worktree 改用 `-b` 安全建分支并屏蔽不可信仓库 hooks/filters；
  - 三类 `go-plugin` 加载器统一校验 `api_version = "1"`，对已声明能力返回 `UNIMPLEMENTED` 显式报错。

### 2.9 `v0.12.0` 插件全生命周期运维、选项模式与安全排空重载增量扩展
- **插件元数据与类型化选项模式（`common.proto` + 三类 `*_plugin.proto`）**：
  - 新增 `PluginKind`、`PluginOptionType`（`STRING` / `BOOL` / `INT` / `ENUM`）、`PluginLifecycleState`（`LOADED` / `DRAINING` / `DISABLED` / `UNLISTED` / `FAILED`）、`PluginOptionSchema`、`PluginOptionState` 与 `PluginRuntimeStatus`。
  - `GetPluginManifestResponse`（field `7`）、`GetWorkspacePluginManifestResponse`（field `7`）与 `GetHookPluginManifestResponse`（field `8`）向后兼容追加 `repeated PluginOptionSchema option_schemas`。旧插件未声明该字段时自动视为空列表。
  - 当 `PluginOptionState.secret == true` 时，`value` 字段**必须始终为空字符串**，仅通过 `is_set` 与 `source`（如 `"secret-store"`）报告配置状态，严禁经 RPC、CLI 或磁盘 JSON 回显明文敏感值。
- **插件状态查询与按插件排空热切换（`daemon.proto`）**：
  - `DaemonService` 新增 `ListPlugins(ListPluginsRequest) returns (ListPluginsResponse)` 与 `ReloadPlugins(ReloadPluginsRequest) returns (ReloadPluginsResponse)`，`DaemonEventKind` 追加 `DAEMON_EVENT_KIND_PLUGIN_RELOADED = 7`。
  - 安全边界：`ListPlugins` 与 `ReloadPlugins` 仅接受完整的本机主 Bearer Token（`daemon.token`），**严禁**加入 Scoped Run Token 放行列表。
  - 排空语义：`ReloadPlugins` 采用 Stage-then-Swap：先校验 SHA-256 白名单并启动/握手新代际实例；新实例失败时保留旧代际继续服务；切换成功后新 Run 立即路由至新代际，旧代际进入 `DRAINING` 并在活跃会话/工作区/钩子调用归零（或达到 `drain_timeout_seconds`）后再关闭，绝不自动重放已有会话。

### 2.10 `v0.13.0` 具名占位符脱敏与 Secret Vault Hook 增量扩展
- **Hook 补丁增量扩展（`hook_plugin.proto`）**：
  - `RunSpecPatch` 向后兼容追加 `string prompt_override = 10`（允许 `BeforeStartRun` 钩子在写入 WAL 与派发驱动前改写提示词，随后强制复验 `PolicyGuardrails`）与 `map<string, string> named_redactions = 11`（映射安全占位符 `{{agentd:secret:<name>}}` → 待脱敏密钥原文）。
  - `AfterWorkspacePrepareResponse` 追加 `map<string, string> named_redactions = 6`，`BeforeDeliverInputResponse` 追加 `map<string, string> named_redactions = 4`。
- **具名脱敏不变式（`core.Redactor`）**：
  - 占位符必须严格匹配 `^\{\{[a-zA-Z0-9:._-]{1,128}\}\}$`；非法或空占位符将被安全忽略，对应的 `extra_env`/`extra_run_credentials` 仍 fail-closed 退回 `[REDACTED]`。
  - SQLite WAL、`RecordEnvelope` 与 `full_redacted` 平台同步中永远只保留具名占位符或 `[REDACTED]`，严禁落明文；仅受信任本地客户端在用户显式请求时（如 `agentd watch --reveal-secrets`）于展示层还原。

### 2.11 `v0.14.0` 编排可控 Worktree、统一模型供应商与标准 Skill 注入增量扩展
- **编排可控 Git Worktree 契约（`common.proto` + `daemon.proto`）**：
  - 新增 `WorktreeCleanupPolicy`（`KEEP` / `ON_SUCCESS` / `ALWAYS`，未指定默认 `KEEP`），`WorkspaceSpec` 追加 `worktree_path`、`reuse_existing_worktree`、`detach_head`、`cleanup_policy` 与 `delete_branch_on_cleanup`；`WorkspaceSummary` 追加 `managed_worktree` 与 `cleanup_policy`；`GetRunResponse` 追加仅面向本机主令牌调用方的 `resolved_workdir`。
  - `DaemonService` 新增 `CleanupRunWorkspace(CleanupRunWorkspaceRequest) returns (CleanupRunWorkspaceResponse)`（严禁 Scoped Run Token 调用）；拒绝清理运行中的 Run，且对外部编排方自管目录（`managed_worktree = false`）返回 `cleaned = false` 绝不误删。
- **统一模型供应商与标准 Skill 包注入（`common.proto` + `hook_plugin.proto`）**：
  - 新增 `ModelWireAPI`（`OPENAI_CHAT` / `OPENAI_RESPONSES` / `ANTHROPIC_MESSAGES`）、`ModelProviderConfig`（含 `provider_id`、`wire_api`、`base_url`、`api_key`、`default_model`、`headers`、`locked`、`target_runtimes`）与 `SkillSpec`（含 `name`、`description`、`source_dir`、`content`、`locked`、`target_runtimes`）。
  - `RunSpec`、`CapabilityBundle` 与 `RunSpecPatch` 均支持四层确定性合并（平台锁定条目优先），所有 `api_key` 与敏感请求头强制注册进 `core.Redactor` 并在只读能力查询与第三方 Hook 视图中剥离。
- **本机 Run 受控结束与空闲收口（`daemon.proto`）**：
  - `DaemonService` 新增 `CancelRun(CancelRunRequest)`（严格拒绝 Scoped Run Token），支持 `force_kill` 与 `complete_if_idle`（空闲收口时沿用最近一轮结果，成功轮次以 `RUN_STATE_SUCCEEDED` 正常结束并触发 `WORKTREE_CLEANUP_POLICY_ON_SUCCESS`）。

### 2.6 `v0.15.0` 托管临时目录台账、工作区快照回退与第三方存储注入契约（完全向后兼容）
- **托管目录与临时目录盘点（`common.proto` + `daemon.proto`）**：
  - 新增 `ManagedArtifactKind`（`WORKTREE` / `SHADOW_REPO` / `SKILL_PROJECTION` / `RUNTIME_CONFIG` / `STAGING` / `SNAPSHOT`）、`ManagedArtifactStatus`（`ACTIVE` / `RETAINED` / `ARCHIVED` / `CLEANED` / `ORPHAN`）与 `ManagedArtifact`。
  - `DaemonService.ListManagedArtifacts`（严格拒绝 Scoped Run Token）返回 SQLite 托管台账与磁盘实测体积/孤儿扫描结果，便于运维与编排层精准掌握磁盘占用并配合 `RunGC` 无死角清理（含自定义 `worktree_path` 与 `scratch_dir` 孤儿）。
- **工作区清理前快照与回退恢复（`common.proto` + `daemon.proto`）**：
  - 新增 `WorkspaceSnapshotRef` 与 `ArtifactTransferTarget`（`upload_url`、`download_url`、`headers`、`expected_sha256`、`logical_uri`、`max_bytes`）。
  - `WorkspaceSpec` 追加 `snapshot_before_cleanup`、`restore_snapshot_id`、`restore_transfer` 与 `storage_driver`；`CleanupRunWorkspaceRequest` 追加 `snapshot_before_cleanup`、`snapshot_transfer` 与 `storage_driver`，响应追加 `snapshot`。
  - `DaemonService` 新增 `CreateWorkspaceSnapshot`、`RestoreWorkspaceSnapshot`、`ListWorkspaceSnapshots`、`ExportWorkspaceSnapshot`（Server-Streaming，兼容 HTTP/1.1 与 HTTP/2）与 `ImportWorkspaceSnapshot`（支持单次或顺序分块上传，兼容本地 Unix Socket/Named Pipe 与 gRPC），全部严格拒绝 Scoped Run Token。
- **平台/编排层存储注入与安全护栏（`PolicyGuardrails`）**：
  - `PolicyGuardrails` 追加 `allowed_artifact_hosts`（默认空，fail-closed 防 SSRF）、`default_snapshot_before_cleanup`、`max_snapshot_bytes` 与 `default_storage_driver`。
  - 预签名 URL 查询签名与自定义认证头强制经 `core.Redactor` 脱敏，绝不写入 SQLite WAL 或日志；下载恢复强制校验 `expected_sha256` 并拒绝未授权跳转。

---

## 2.13 通用网关薄接入、工作区写租约与诚实用量语义（`v0.17.0` 增量契约）

继续严格向后兼容 `agentd.v1`（仅追加字段与枚举值，保持 100% 网关无关、VCS 无关与运行时无关）：

- **锁定供应商下的每 Run 短期凭据注入（`ModelProviderConfig`）**：
  - 追加 `bool allow_ephemeral_api_key = 9`：当平台 `CapabilityBundle` 将 `ModelProviderConfig` 设为 `locked = true` 且 `allow_ephemeral_api_key = true` 时，允许受信任的 `RunSpec` 覆盖仅注入每 Run 短期 `api_key`，同时严格锁死 `provider_id`、`wire_api`、`base_url`、`default_model` 与 `headers`。
  - 所有未解析的 `{{agentd:secret:...}}` 占位符或锁定占位符解析后为空值时，微内核在启动驱动前强制 fail-closed 拒绝。
- **通用上游 HTTP / 网关错误分类（`FailureCode` + `FailureDetail`）**：
  - `FailureCode` 追加 `FAILURE_CODE_BUDGET_EXCEEDED = 17`（上游/网关预算或配额耗尽，如 HTTP `402`）与 `FAILURE_CODE_WORKSPACE_BUSY = 18`（目标工作区写租约被其他活跃 Run 占用，可重试）。
  - `FailureDetail` 追加 `http_status = 6`、`retry_after_seconds = 7`、`upstream_request_id = 8` 与 `error_type = 9`，供编排层按结构化原因决定退避、重新认证或中止，无需解析 stderr 文本。
- **通用工作区写互斥租约（`WorkspaceSpec` + `spi.WorkspaceWriteKeyer`）**：
  - `WorkspaceSpec` 追加 `int32 write_lock_wait_seconds = 24`（默认 `0` 遇写冲突立即返回 `FAILURE_CODE_WORKSPACE_BUSY`；`> 0` 时在不占用执行并发槽位的前提下可取消地等待最多指定秒数）。
- **诚实用量溯源与口径（`UsageSource` + `UsageScope` + `UsageMetrics`）**：
  - 新增 `UsageSource`（`RUNTIME_REPORTED` / `GATEWAY_AUTHORITATIVE`）与 `UsageScope`（`CUMULATIVE` / `DELTA`）。
  - `UsageMetrics` 追加 `source = 7`、`scope = 8`、`complete = 9`、`model_id = 10`、`provider_id = 11`、`reasoning_tokens = 12`、`context_window_tokens = 13` 与 `context_used_tokens = 14`，区分“未上报”与 `0`、避免 CLI 估算与外部网关账本重复相加，并支持精准差分 OTel 计量。

---

### 崩溃恢复时的用量

重启对账保留 WAL 中已观测的用量及其来源。按正常运行的增量和累计口径聚合，未观测时不创建用量对象。只有最近一次有效用量明确标注完整、后续没有新根轮次且记录完整时，才保留完整标识。无法确认副作用的任务仍进入 `UNKNOWN_RECONCILING`，不得据此自动重跑。恢复过程分页读取至原游标末尾，未结束的工具按标识配对，未解决的交互仅作为历史事实保留。记录断档或未决标识超过跟踪上限时采用保守判定。

## 2.14 控制面机器入网（`EnrollMachine`）

`ControlPlaneService.EnrollMachine` 是新增的一元 RPC。客户端提交一次性 `enrollment_token`、`machine` 描述、`requested_machine_id` 和可选的 `display_name`。控制面校验并原子消费短时入网令牌，在响应中返回 `machine_id` 和非空的机器级 `control_plane_token`。后续控制面调用使用该机器令牌作为 Bearer 凭据。已有机器令牌的客户端可沿用 `RegisterMachine`。

响应中的 `control_plane_endpoint`（字段 3）是可选覆盖。字段省略、为空字符串或去除首尾空白后为空时，CLI 沿用调用 `EnrollMachine` 前已校验并规范化的命令行地址。非空值须是带主机的 HTTP(S) 基地址，可含路径，不得含用户信息、查询参数、片段或内部空白。通过校验的地址去除尾部斜杠后覆盖原地址。非法的非空值导致 CLI 拒绝响应，在写入新凭据、发布 Profile 配置或保存机器绑定前退出。

响应可建议 `recommended_local_sync_mode` 和 `recommended_remote_dispatch_mode`，显式 CLI 选项优先。带版本号的初始 `capability_bundle` 可在入网时缓存。心跳间隔与租期以守护进程实际注册响应为准。

### 轻量直连

`MachineDescriptor.heartbeat_only`（字段 11，默认 false）由客户端在入网、机器令牌验证和每次注册时声明，`GetStatus.machine` 回显进程配置。启用时，`EnrollMachineResponse` 和每次 `RegisterMachineResponse` 的 `server_capabilities` 必须明确包含 `heartbeat_only`。服务端应在消费令牌前校验模式，对绑定为轻量模式的机器拒绝普通注册和调度 RPC。缺少确认时客户端拒绝发布绑定，守护进程断开并退避重试，不回退到完整隧道。普通客户端忽略这项能力。轻量模式要求使用规范化后的原地址，拒绝改写端点或 HTTP 重定向，缺少机器凭据时不发起注册。

轻量连接仅发送一元心跳，包含机器 ID、标签、Runtime、活跃任务总数及当前能力版本，不含任务 ID。不启动 Attach、派单、命令、租约和任务上传。首次心跳成功后才标为已连接，`re_register_required` 触发重新协商。仅当响应另含 `sync_capability_bundle` 时接收初始能力包或启用对应连接的能力同步。心跳不续期任务。参见[接入模式与一键入网](integration-modes.md)。

<a id="215-托管工作树终态补丁预览"></a>

## 2.15 托管工作树终态补丁预览

远程调用方在本次 `RunSpec` 显式设置 `bool include_workspace_patch = 35` 后，执行节点可在清理前采集一次补丁。默认关闭，后续 Run、分叉和崩溃恢复均不继承授权。仅允许实际由节点托管的 Git 工作树（`managed_worktree = true`）。原地目录、从普通目录复制的影子工作树、外部自管工作树、临时目录及本地 Run 均不采集预览。

- `CompleteRunRequest.workspace_summary` 增加 `string patch_preview = 13` 和 `bool patch_truncated = 14`。预览与终态一起进入本机待重报队列，沿用相同的确认与重试机制。普通 Run 元数据、`SyncLocalRun`、事件流和恢复交接均不携带预览。`GetRunDiff` 仍限本机调用。
- 内容沿用工作树基线到终态的差异，可能包含同一工作树上的早期改动、未跟踪文件及删除行。按 Run 脱敏后在 UTF-8 字符边界限制为 32 KiB。截短时 `patch_truncated = true`。若原始补丁超过 256 KiB、提供方已截断原始补丁，或变更包含常见凭据文件（如 `.env`、私钥、凭据目录），整份预览留空且标记截断。文件统计独立保留。
- 采集失败时回退到原有统计请求，运行结果保持不变。空预览也可能表示未请求、不支持、无变更或旧节点，不能据此判断工作树干净。接收方须按源码保护预览，仅用于审阅。脱敏规则无法识别任意业务秘密，敏感仓库应关闭此选项。

---

## 3. 诚实能力声明与 `Deliver` 投递原语

<a id="31-分层探测probelevel"></a>

### 3.1 分层探测（`ProbeLevel`）

模型目录状态与问题码见[运行时模型目录](model-catalog.md)，与认证状态分开判定。

避免一次探测引发意外联网或启动重型进程：
- `PROBE_LEVEL_LOCAL`：仅探测本机可执行文件是否存在、版本号与静态能力基线（零联网、低延迟；显式传入 `catalog_only` 时允许受支持的驱动附带只读 `PARTIAL` 本地缓存预览，不影响心跳）。
- `PROBE_LEVEL_ACCOUNT`：检查本机 CLI 登录/认证态与账号配额（可能联网或刷新令牌，需显式请求）。
- `PROBE_LEVEL_MODELS`：拉取可用模型与 effort/reasoning 选项列表（可能拉起短时子进程）。上游明确提供默认模型时，返回 `RuntimeDescriptor.default_model`，并在匹配的 `ModelDescriptor` 上设置 `is_default`。没有上游默认值时字段留空。

`RUNTIME_AUTH_STATE_NOT_PROBED = 1` 表示只执行了本地安装探测，或可执行程序不在本机。`RUNTIME_AUTH_STATE_UNKNOWN = 5` 表示深度探测握手成功，上游未返回可确认的认证结果。模型目录和登录方式清单本身不构成认证证据。旧枚举编号保持兼容。

隧道冷启动注册只执行 `LOCAL` 探测。同一进程向同一控制面重新注册时，`RegisterMachine.machine.runtimes` 和首个心跳可沿用当前心跳探测级别（`account` 或 `models`）下仍在刷新间隔内的成功快照。按本次本地清单逐项核对安装状态、运行时 ID、来源、协议族、版本和可执行路径。保留原 `probed_at` 和刷新期限，认证未知仍为未知。卸载、明确退出登录、探测失败、过期或级别变化时不沿用旧快照。快照只保存在内存中。

心跳的深度探测按驱动发布。单个驱动完成后，下一次心跳即可使用其结果，不必等其他驱动。重注册保留已经完成且仍有效的结果，取消旧批次未完成的工作，旧连接的迟到结果不得覆盖当前安装状态和认证结果。各项有效期依旧从各自的探测时刻起算。

重注册遇到过期目录时，仅空闲且无运行租约的节点可为身份未变、此前探测成功的引擎按原心跳级别重新探测。复查共用 4 秒预算和注册表并发上限。仅使用本次有效的新结果。超时、失败、认证撤销及目录丢失均回退本地安装信息并按心跳重新探测。冷启动和有活动任务的节点不等待额外探测。

新版能力包允许完整本地同步与共享协同时，已选择完整同步的活跃本地流可以从原确认序号恢复上传。运行结束的流、仅元数据同步的流和关闭同步的流保持原有处理。

### 3.2 显式 `Deliver` 模式（取代模糊的 `send`）
调用方向正在运行或空闲的会话发送新消息（包括**跨同事接管后的发言**）时，必须显式声明 `DeliveryMode` 与 `sender_actor`（不透明发言人标识与元数据）：

| `DeliveryMode` | 精确语义 | 明确回执状态 |
|---|---|---|
| `DELIVERY_MODE_NOW` | 尝试通过原生 `steer` 立即注入当前运行中的 Turn；若底层不支持 `steer` 或当前无活跃 Turn，**直接诚实拒绝**而不静默降级 | `INJECTED` / `REJECTED_UNSUPPORTED` / `REJECTED_NO_ACTIVE_TURN` |
| `DELIVERY_MODE_AFTER_TURN` | 若忙碌则排入下一轮队列，空闲时立即开启新 Turn；标注队列是原生持久化还是 `agentd` 本地 WAL 托管 | `STARTED` / `QUEUED_NATIVE` / `QUEUED_LOCAL_WAL` |
| `DELIVERY_MODE_WHEN_IDLE` | 仅当会话空闲时开启新 Turn，忙碌直接返回 `REJECTED_BUSY` | `STARTED` / `REJECTED_BUSY` |
| `DELIVERY_MODE_INTERRUPT` | 先发送原生 `abort` 并等待原生 Turn 终态证据（或超时回退），确认结束后再开启新 Turn | `INTERRUPTED_AND_STARTED` / `ABORT_PENDING` / `FAILED` |

`RUN_STATE_RUNNING` 表示会话仍然活跃，轮间空闲也属于该状态。普通续聊使用 `AFTER_TURN` 即可覆盖空闲起新轮与忙碌排队。调用方可根据投递回执的 `delivery_status` 处理拒绝。

---

## 4. 错误分类契约（Error Taxonomy）

所有 Run 失败与控制拒绝必须附带结构化 `FailureDetail`，使控制面无需用正则匹配 stderr 即可决定是否自动重试或提示人工介入：

- `FAILURE_CODE_RUNTIME_NOT_INSTALLED` / `FAILURE_CODE_UNSUPPORTED_OPTION`（永久配置错误，不重试）
- `FAILURE_CODE_AUTH_EXPIRED` / `FAILURE_CODE_RATE_LIMITED` / `FAILURE_CODE_BUDGET_EXCEEDED`（凭据失效、瞬时限流或预算/配额耗尽，附带 `http_status` / `retry_after_seconds` / `upstream_request_id` / `error_type`，仅瞬时限流标记 `retryable=true`）
- `FAILURE_CODE_WORKSPACE_BUSY`（目标工作区规范写锁被另一活跃 Run 持有，`retryable=true`）
- `FAILURE_CODE_RESUME_REJECTED`（底层给出明确正向拒绝证据，会话句柄失效，控制面可提示保留工作区新建会话）
- `FAILURE_CODE_RESUME_UNSAFE`（原进程在中途异常损坏，禁止盲目自动续接）
- `FAILURE_CODE_LEASE_EXPIRED` / `FAILURE_CODE_FENCING_REJECTED`（租约失效，立即停写并进入对账）
- `FAILURE_CODE_WORKSPACE_ERROR`（Git 克隆/Worktree 冲突/路径越界）
- `FAILURE_CODE_COLLABORATION_DISABLED`（目标本地 Run 处于 `COLLABORATION_MODE_LOCAL_ONLY`，拒绝远端控制指令）
- `FAILURE_CODE_POLICY_REJECTED`（违反平台硬安全护栏、锁定能力条目或本机远端接单隔离策略）
- `FAILURE_CODE_HOOK_REJECTED`（被注册的 `LifecycleHook` 显式拒绝或在 `FAIL_CLOSED` 策略下超时/失败）
- `FAILURE_CODE_CANCELLED` / `FAILURE_CODE_TIMEOUT` / `FAILURE_CODE_PROCESS_CRASHED`

---

## 5. 多语言 SDK 兼容测试要求

Go、Java、TypeScript 三套生成 SDK 均纳入同一仓库与 CI 门禁：
1. **零漂移门禁**：`make check-drift` 执行 `buf lint` + `buf generate`，要求生成目录无未提交差异。
2. **向后兼容门禁**：版本演进启用 `buf breaking --against '.git#branch=main'`，禁止破坏已发布字段号与类型。
3. **跨语言编译与 Fixture 校验**：Go、TypeScript 与 Java 共享 [37 组黄金 Wire 夹具](../testdata/wire)，包括 `EnrollMachine` 请求和响应及显式禁用心跳探测的状态响应。
   - Go：`go test -race ./...`
   - TypeScript：`pnpm --dir sdk/ts typecheck`
   - Java：`mvn -f sdk/java/pom.xml test-compile`

### 逐 Run 审批与交接事实

- `RunSpec.approval_mode` 留空时沿用驱动默认。显式 `auto` 使用原生非阻塞执行或自动批准审批，仍受上游沙箱和权限限制。`unattended` 对需要审批的操作及提问自动拒绝。`ask` 默认走宿主审批，显式关闭宿主提问时自动拒绝请求。显式 `user_questions_mode=host` 可在 `auto` 下保留宿主提问，`unattended` 优先关闭。无法落实显式策略的驱动返回 `UNSUPPORTED_OPTION`。需要原有 Codex 非交互自动批准行为的调用方应改用 `auto`。
- `RecoveryHandoff` 可用于正常完成、失败与崩溃恢复，提供有限长度的文件路径、diff 统计、最后的助手文字和近期工具名称及状态。文件和工具字段仅来自已脱敏的工作区统计或语义记录，不携带原始补丁、调用参数或工具输出。字段缺失表示未观测到。

- `RunSpec.warm_idle_seconds = 34` 默认 0，允许 0–600 秒。配合 `close_after_turn` 使用。成功的本地目录会话可在新 Run 中按同一逻辑会话、原生句柄及启动配置复用。每个 Run 拥有独立 WAL 和终态。
- `auto_safe` 仅在结构化回调能证明属于锁定 MCP 且符合工具限制时允许本次审批。其余请求在 `user_questions_mode` 留空或为 `host` 时走宿主，显式为 `unattended` 时自动拒绝并记录 warning 和 `INTERACTION_RESOLVED`，无需等待人工。
- `InteractionRequest.kind=secret` 表示仅限人工处理的保密输入。宿主按请求 ID 区分同组各题，不得交给其他模型或自动应答。内核跳过该题的 `EvaluateInteraction`，保留时限和超时策略。人工答案只用于回复发起请求的运行时，`INTERACTION_RESOLVED` 保留 `secret` 标识，不携带答案文本或所选值。旧节点可能将保密输入标为 `question`，宿主不能仅凭该值或 `allow_free_text` 判定可自动应答。
- SQLite 迁移 `0010_command_ack_outbox.sql` 新增轮询回执待发送索引。将已脱敏的去重结果与待发送引用原子保存。`AckCommand` 携带原租约代次，本地共享任务使用 0。未确认时延迟补发，断开、重连或进程重启后仍可继续。补发与后续命令执行独立，不依赖任务仍处于运行中。`Attach` 的流式命令响应保持原协议。
- 迁移 `0011_command_delivery.sql` 为轮询去重结果保留目标摘要、原租约代次与回收标志。仅为现有在途记录回填绑定。内部 `CommandAckStore.GetCommandAck` 按摘要键读取已绑定结果，独立于重试期限和当前任务租约。运行结束后重复派发相同命令仍沿用原绑定，禁止向其他目标重放。已确认的结果在任务过期时正常删除。尚未确认时，回收只延迟删除这条脱敏结果及其投递引用，结算后在同一事务中清除。
- `AnswerInteraction` 的命令回执按 `command_id` 幂等。已受理的交互解决事件应保留命令 ID 和发送者，不能随驱动回显到达顺序丢失。已到期的请求拒绝迟到的人工或钩子答案，只有该次请求的超时处理可发送默认拒绝。详见[交互验收与重连](host-interactions.md)。
- `request_id` 是本次运行流中单个交互的宿主标识。客户端应原样返回。不同交互的原生编号即使相同，驱动也须分配不同的宿主标识。已写入解决记录后，迟到的同号请求或重复解决不得重新打开交互或追加第二条解决记录。仅约束新写入，历史序号与事件保持不变。
- WAL 按当前流的请求 ID 投影交互。有未决请求时 Run 为 `WAITING_INTERACTION`，最后一个请求解决后恢复 `RUNNING`。重复请求、无对应请求的解决事件和历史流事件不会清除其他请求，终态优先。超时走自动拒绝，无法递送或指定 `abort_run` 时以 `INTERACTION_TIMEOUT` 终止并在 `failure.details.request_id` 中携带请求 ID。
- `RuntimeCapabilities` 追加 `supported_approval_modes`、`supports_mcp_allowed_tools` 与 `supports_user_config_exclude`。旧节点可能没有这些声明。`GetRun` 追加最多 128 个当前未决交互的 ID、类型和时限，附带截断标记及已应用的逐 Run 审批和用户配置模式，供本机诊断。

- 撤回只作用于驱动队列中尚未派发的输入。Codex、Claude 和 ACP 实现这一操作。ACP 撤回在 agentd 内完成。原生列表依赖驱动实现与运行期能力。Claude 驱动未实现原生列表时，`ListRuntimeSessions` 返回 `Unimplemented`。
- 四种显式审批模式由 Codex、Claude、Pi 和 ACP 驱动实现。Codex、Claude 和 Pi 可执行逐服务 `McpServerSpec.allowed_tools`，Claude 需要 `user_configuration_mode=exclude` 和无歧义命名。Pi 同时覆盖直接 MCP 调用与 codemode。Claude 与 Pi 实现 `exclude`。各驱动的具体限制与已验收版本见 [兼容性矩阵](runtime-compatibility.md)。
- SQLite 迁移 `0008_run_interactions.sql` 为 Run 增加可空的已应用交互策略列，并建立当前未决交互的投影表及序号索引。升级时已有 Run、事件流与游标继续可读，旧 Run 可以没有策略字段。发布回滚先恢复升级前的完整 Profile 备份，再启动旧版二进制。

热池最多保留 4 个进程，按最早停放顺序驱逐。仅支持可持续使用的 `LOCAL_DIR` 和支持热复用的驱动。逐 Run 工作区、分叉、进程环境凭据、模型临时凭据以及无法桥接的 MCP 配置继续走冷启。下一轮使用新 `run_id`，复用 `session_id`，携带前一轮返回的 `native_session_handle`。启动参数或技能内容变化触发冷启。热停放的终态使用 `CLEANUP_STATE_DEFERRED`，并照常释放租约。空闲超时、淘汰、排空和停机会关闭保留的进程与临时投影。

锁定的工具型 HTTP MCP 可以经过每会话回环桥。子进程只收到回环 URL 与随机本地令牌。桥在切轮时建立新的上游会话，绑定当轮端点和 Bearer Token。终态前撤销凭据并取消在途调用。收到不同工具目录时退回冷启。工具型桥支持工具发现与调用。
- `GetStatusResponse.heartbeat_probe_level`（字段 8，可选 `ProbeLevel`）报告守护进程启动时加载的心跳探测配置。存在且为 `PROBE_LEVEL_UNSPECIFIED` 表示显式关闭（`none`），字段缺失表示旧节点未报告。无论是否跳过运行时探测都返回本字段，不能由当前连接状态或缓存内容反推。`connect` 比较新配置与进程生效值，发生差异时保留配置并提示重启。旧节点只能按此次配置变化作保守提示。
- `GetStatus` 追加实际侦听端点与本机鉴权状态。旧节点响应中可缺省。诊断器可在 `GetStatusRequest` 设置 `skip_runtime_probe`，并通过 `ProbeRuntimes` 单独探测指定运行时。
- `CompleteRunRequest.no_event_stream` 表示远程启动失败发生在创建事件流之前。此类终态可在没有 WAL 终态帧时交付。

## 托管工作树的显式推送

`DaemonService.PushRunWorkspace` 仅接受启用了本机认证的操作员调用。请求字段为 `run_id`、`expected_head_sha`、`target_ref`、`repo_credentials_ref`。远端与工作目录取自已成功任务的工作区记录。调用方不能指定其他地址、路径、原始凭据、推送选项或任意 refspec。Run 令牌和远程派单不能调用此 RPC。返回 `target_ref`、`head_sha`、`remote_sha`，仅在远端返回同一完整分支和相同 SHA 时成功。未确认时应先核查远端再决定下一步。

## 会话归因与工具事件

- Run 终态 Usage 的上下文来自根会话。子路径的用量保留在事件流，不能推断父级是否已含子级时不相加。切换已知模型或供应商后，不继承旧的窗口或已用上下文。零值表示未获得数据。跨模型总消耗与当前上下文分开。
- 同一原生会话、同一轮次的工具调用按调用 ID 去重。终帧新参数须可见。取消使用 TOOL_CALL_COMPLETED、is_error=true 和 attributes["status"]="cancelled"，不同于 Run 终态。原始帧保留在既有脱敏和截断边界内。
- agent_path 从外到内排列已知的父工具 ID。无法确定祖先时保留已知后缀。子会话不能改变根任务终态。
- ForkRun 的 metadata["parent_run_id"] 记录本次分叉的直接来源，由服务端在分叉时写入。兼容字段 forked_from_run_id 仍可继承。普通 StartRun 的 metadata 属调用方输入，不作为权限依据。
- 子会话状态通过 SUBAGENT_LINKED 关联 child_session_id。可选 attributes["parent_session_id"] 和 attributes["status"] 表示父会话与 created、running、completed、failed、interrupted 状态。先收到状态后收到工具 ID 时，按同一子会话补全关联。

## 原生清单和按轮分叉

本地 DaemonService.GetRuntimeInventory 按 runtime_id 查询独立运行时清单。可选 cwd 必须是授权范围内的目录。每类提供名称、可选服务和版本，分别报告 AVAILABLE、PARTIAL、FAILED 或 UNSUPPORTED。仅 AVAILABLE 空集合表示已确认没有条目。独立清单不能证明某次会话已加载工具。探测不发送模型提示，不返回配置正文或凭据。

根 TURN_ENDED 可带不透明 fork_anchor。能力 supports_fork_anchor 为真时，ForkRun.override_spec.fork_anchor 可指定从该原生轮次分叉，保留该轮，排除之后的轮次。调用方须先确认节点支持，旧节点可能忽略未知字段。未指定时沿用整会话分叉。找不到锚点或不支持时返回错误，禁止静默改为最新轮次。

## 空闲会话的推理档位

DaemonService.SetReasoningEffort 接受 run_id、command_id 和 reasoning_effort，按现有 Run 命令序列和幂等键执行。只允许支持 supports_live_effort 的驱动在空闲期间设置。运行时回读匹配后 accepted 才为真，result.effective_reasoning_effort 表示最后一次已确认档位。上游拒绝、忙、回读缺失或不同均不得标为成功。影响当前会话后续轮次，不能据此推断模型必定产生思考文本。

## 原生协议族

ProtocolFamily 增加 QWEN（7）、DSH（8）、KIMI（9）。这些值描述原生执行通道。旧 ACP 驱动继续报告 ACP。外部 Cursor SDK 适配器由宿主以标准 ACP 连接，因此仍报告 ACP。旧客户端应保留未知协议族的数值。

追加 ProtocolFamily 枚举 BOTTEGA（10）、MUSE（11）、DROID（12）、QODER（13）。现有编号与接口不变。

## 桌面宿主接口

- GetStatus 增加 workspace_grants_enabled。仅在 daemon run --local --local-auth --listen auto --workspace-grants 下开启，要求 personal。普通模式保持原有权限。启用后，静态根列表为空时本机工作目录和 Git 本地源仍需显式授权。服务不改写 YAML。
- CheckWorkspaceAccess 返回规范路径、有效权限和命中的根。GrantWorkspaceAccess 接受已确认的本机绝对目录，默认随 daemon 退出失效，persistent 请求保存到本 Profile。ListWorkspaceGrants 列出动态授权。RevokeWorkspaceAccess 按精确登记路径撤销，不改写父目录和静态授权。所有接口均要求本机管理员凭据，不能用 Run Token 调用。
- StartRun 拒绝目录时返回 FailedPrecondition 和 FailureDetail，code 为 FAILURE_CODE_WORKSPACE_ACCESS_DENIED。保留原错误文本供旧客户端诊断。
- ProbeRuntimes 可传 max_age_seconds 复用该级别未过期的成功结果，0 表示强制刷新。StreamRuntimeProbes 按完成顺序逐个返回描述符。支持按 runtime_ids 限定目标，LOCAL 与深探测分开排队。探测超时、认证失败、空目录及未探测保持不同含义。取消不会回滚此前已送达的结果。

GetStatus 的 process_id 用于在私有端点核对新启动的子进程。停止时只向宿主持有的进程句柄发信号，绝不按返回的 PID 杀进程。daemon run --wait-for-lock 可显式指定等待 Profile 锁的时长，默认保持快速失败。探测缓存最多复用 60 秒，未安装和失败结果不缓存。

StartRun 通过准入检查后，若 runtime_id 为空或全为空白则返回 InvalidArgument。收到目录拒绝时，客户端仅在用户明确选择该目录且本机服务已启用授权后发起 GrantWorkspaceAccess。其他启动错误不得触发自动授权。Git 的本机 repo_url、file URL 与显式复用目录也执行本地源校验，动态授权不允许向任意路径创建工作树。

## 会话与轮次

GetRunResponse 与 RunSummary 增加可选消息 activity。旧服务未返回时，客户端可从当前事件流的根轮次记录降级推导。RUNNING 只说明任务存活。持续会话收到根 TURN_ENDED 且没有排队输入时进入 IDLE，保留原 Run 接收追问。若已有后续轮次排队，进入 STARTING。一次性任务自动关闭期间为 STOPPING，直到持久化终态。

| SessionPhase | can_send | can_interrupt | is_generating |
| --- | --- | --- | --- |
| IDLE | 是 | 否 | 否 |
| STARTING | 否 | 否 | 否 |
| GENERATING | 否 | 是 | 是 |
| WAITING_APPROVAL、WAITING_INPUT | 否 | 否 | 否 |
| STOPPING、RECOVERING、FAILED、CLOSED | 否 | 否 | 否 |

这些字段给出常规对话按钮建议。运行中排队、插话和取消仍通过各自的命令和能力检查。等待用户回答与授权请求同时存在时，优先提示用户回答。停止优先于交互，已落盘的终态优先于内存活动。SUCCEEDED 和 CANCELLED 均为 CLOSED，具体结果保留在 RunState。UNKNOWN_RECONCILING 对应 RECOVERING。

### 可选服务档位
RuntimeCapabilities.supports_priority 标记驱动可传递优先服务请求，ModelDescriptor.supports_priority 标记模型目录的声明。调用方同时检查二者。RunSpec.service_tier 留空沿用运行时设置，priority 显式请求优先服务。未支持的值及驱动拒绝请求。GetRun.interaction_policy.service_tier 回读请求档位，不能用作计费或实际速度的凭证。复用会话须匹配该参数。

活动会话的 GetRun 和 ListRuns 返回当前流已持久化的最近根级用量快照，包括运行时上报的 context_used_tokens 和 context_window_tokens。忽略子代理独立报告，未上报时保持未知。终态使用终态事件。

`ProbeRuntimesRequest` 和 `StreamRuntimeProbesRequest` 追加可选语义的布尔字段 `catalog_only = 4`，仅用于显式 `PROBE_LEVEL_LOCAL`（允许受支持的驱动返回只读 `PARTIAL` 本地缓存预览）与 `PROBE_LEVEL_MODELS`（跳过独立账号与配额补查）级别，忽略 `ACCOUNT` 与 `UNSPECIFIED`，不影响心跳。详见 [模型目录快速读取](model-catalog.md#界面快速读取) 与 [本地模型预览](#local-model-preview)。

## 空闲会话按轮换模（`DeliverModelInput`）

为避免在持续会话中切换模型时关闭旧 Run、重启底层 CLI 进程产生额外开销，新增独立本机 RPC `DaemonService.DeliverModelInput(DeliverModelInputRequest) returns (DeliverModelInputResponse)`。旧版本守护进程会明确返回 `UNIMPLEMENTED`，调用方绝不应静默忽略换模请求并向旧模型投递消息。

- **结构定义**：
  - `TurnModelOptions` 仅包含三个字符串字段：`model`、`reasoning_effort`、`service_tier`。
  - `DeliverModelInputRequest` 包含 `run_id`、`command_id`、`sender`、`input`（`DeliverInputCommand`）与 `turn_model`（`TurnModelOptions`）。
  - `DeliverModelInputResponse` 包含 `result`（`CommandResult`）。
  - `SemanticEvent` 追加 `turn_model = 12`（`TurnModelOptions`），附着在换模投递的 `USER_INPUT` 事件上（含驱动 echo 与内核补写的记录）。
  - `RunInteractionPolicy` 追加 `turn_model = 5`（`TurnModelOptions`），持久化于既有 SQLite `runs.interaction_policy_proto` 列。
- **准入与安全边界**：
  - 仅限本机管理员凭据调用（不加入 Run Token 白名单）。
  - 要求显式提供非空 `run_id`、`command_id`、`input` 与 `turn_model.model`，且 `input.mode` 必须为 `DELIVERY_MODE_WHEN_IDLE`；`service_tier` 为空或 `priority`（请求 `priority` 时需运行时 `supports_priority` 能力支持）。
  - 仅允许本地（`RUN_ORIGIN_LOCAL`）、当前空闲、无排队轮次且无待处理交互的会话执行。
  - 禁止影响暖池配置绑定（`close_after_turn` 或已挂接暖池会话）、携带自定义或受限 `model_provider` 的会话、以及受平台锁定供应商或 `allowed_models` 策略禁止的切换。
  - 复用内核现有 `execute` 命令闸门、`command_dedup` 幂等、`BeforeDeliverInput` Hook、`inputWALRecord`/echo 关联、脱敏与回执落盘逻辑。
  - 运行时明确不支持时，必须在发送消息前仅返回 `DELIVERY_STATUS_REJECTED_UNSUPPORTED`；一旦已尝试投递后出错，不得返回 `DELIVERY_STATUS_REJECTED_UNSUPPORTED`。
- **回读与重启恢复**：
  - `GetRunResponse.model` 与 `RunSummary.model` 始终保留初始模型。
  - 仅在命令回执确认接受时，与 `command_dedup` 同事务更新 `runs.interaction_policy_proto` 中的 `turn_model`，并保留 `approval_mode`、`user_questions_mode`、`user_configuration_mode`、`service_tier` 等全部非模型字段（任意驱动上报事件都不得修改该配置）。
  - 调用方通过 `GetRun.interaction_policy.turn_model` 读取最新已接受的模型配置，通过事件流中 `USER_INPUT` 事件的 `turn_model` 回放每一轮的模型选择。

## 本地模型预览（`LOCAL` + `catalog_only`） {#local-model-preview}

`ProbeRuntimesRequest` 与 `StreamRuntimeProbesRequest` 的 `catalog_only` 除既有 `MODELS` 级别外，在本机管理接口上还支持显式 `PROBE_LEVEL_LOCAL` 级别（仅限已通过既有传输鉴权的本机请求；非本机监听与 Run Token 权限边界沿用既有 `DaemonServer` 规则）：

- **显式层级约束**：仅当请求显式指定 `PROBE_LEVEL_LOCAL` 或 `PROBE_LEVEL_MODELS` 且 `catalog_only = true` 时才向驱动传递 `spi.WithCatalogOnly(ctx)`。`PROBE_LEVEL_ACCOUNT` 与 `PROBE_LEVEL_UNSPECIFIED`（即使底层规范化为 `LOCAL`）均不传递也不生效 `catalog_only`。
- **只读预览归一化**：在 `PROBE_LEVEL_LOCAL` + `catalog_only` 下，仅当驱动返回 `installed = true`、`err == nil`、`ctx.Err() == nil`、`model_catalog_state = MODEL_CATALOG_STATE_PARTIAL`、`model_catalog_issue = MODEL_CATALOG_ISSUE_UNSPECIFIED` 且全部模型条目含非空 ID 时保留该预览；其余状态（如 `AVAILABLE`、`EMPTY`、带 issue、含空 ID 或超时）均回退到既有归一化规则并清空为 `MODEL_CATALOG_STATE_NOT_PROBED`。原 `PROBE_LEVEL_MODELS` 语义保持不变。
- **缓存隔离与短 TTL**：`probeKey` 按 `(runtime_id, level, catalog_only)` 严格区分，`LOCAL + catalog_only` 绝不与普通 `LOCAL` 缓存混用；`LOCAL + catalog_only` 的合法 `PARTIAL` 预览与 `MODELS + catalog_only` 一样受 `partialCatalogCacheTTL`（15 秒）上限约束，`max_age_seconds = 0` 强制刷新。
- **隔离远程心跳**：`GetStatus`、`ProbeHeartbeat` 与远程控制面心跳路径不设置 `catalog_only`，且缓存键与 `LOCAL + catalog_only` 分离，确保本机原生缓存预览不会进入普通 `LOCAL` 结果或远程心跳。

## 本机中断当前轮次

DaemonService.InterruptTurn 接收 run_id、command_id、stream_id、after_seq。调用方提交已读到当前根轮次开始事件的游标。执行端在同一运行的命令锁内检查本地归属、流、已落盘的根轮次起点和未决交互。返回 CommandResult。新轮次、错误的流、未来的游标、未决交互或无法安全保留队列时拒绝。accepted 表示中断指令已处理，结束状态以根 TURN_ENDED 为准。旧服务不支持该方法时禁止自动降级为 AbortRun 或 CancelRun。

已接受的排队输入在先于驱动回显写入 USER_INPUT 时附带 attributes["queued"] = "true"。该值表示初始投递结果。后续根 TURN_STARTED.input_id 表示对应消息已开始处理。按输入标识关联，无须重复写入文本。不能根据历史标记重试投递。

## 本机进程与沙箱预备（`PrepareRuntime`）

`DaemonService.PrepareRuntime`（以及控制面下行 `CommandEnvelope.prepare_runtime`）支持两类有界预备语义：

1. **本机空进程预热**（仅传 `runtime_id`）：在私有空目录初始化句柄以加速首轮响应。`accepted` 表示已安排或已有相同准备工作，不保证进程就绪；仅当本机 `StartRunRequest.allow_prepared_process` 显式允许且配置兼容时消费，`StartRunResponse.used_prepared_process` 不参与幂等摘要。准备本身不创建运行、工作区或对话，不调用模型，不接受消息、模型凭据或目录。
2. **容器沙箱预备**（设置 `container_image` / `container_runtime` / `count` / `ttl_seconds` / `pull_if_missing`）：按 Profile 白名单预拉镜像并可选启动有界 TTL 空壳 `standby` 容器（受 `max_sandbox_containers` 原子上限约束，到期或新任务满载时自动回收）。

### 容器内隔离执行与节点资源水位（`ContainerSandboxSpec` / `NodeResources`）

- `WorkspaceSpec.sandbox`（`ContainerSandboxSpec`）为 `WORKSPACE_MODE_DOCKER` 增量声明 `container_runtime`、`limits`（`memory_mb`、`cpus`、`pids_limit`、`optional bool read_only_rootfs`）、`extra_mounts`、`lifecycle_mode`（`PER_RUN` / `PER_SESSION`）、`idle_ttl_seconds`、`sandbox_scope_id` 与 `force_new_container`。
- `PolicyGuardrails` 增量支持 `require_isolated_runtime_for_remote`、`allowed_container_images` 与 `allowed_container_runtimes`；`CapabilityBundle` 增量支持 `sandbox_images`。
- `HeartbeatRequest` 与 `GetStatusResponse` 增量上报 `NodeResources`（宿主机总/可用内存、CPU 核数、活跃/上限沙箱容器数与支持的 OCI 运行时列表）。详见[容器内隔离执行规格](sandbox-execution.md)。

### 生成中的临时正文

GetRunRequest.include_assistant_preview 只对认证过的本机操作员及本机独占运行有效。GetRunResponse.assistant_preview 是脱敏后的可替换正文，assistant_preview_revision 只在当前执行流内有效。空文本清除临时正文。SubscribeEventsRequest.after_assistant_preview_revision 仅对相同权限的跟随订阅生效，版本发生变化时允许提前结束订阅，调用者重读 GetRun。该信号不占序号，不写 WAL，不替代已提交的助手消息，不向远端或运行令牌提供。旧客户端没有请求时行为不变。

### 本机工作区写入与手动移除

- RunSpec.require_workspace_write 默认关闭。只有本机独占会话在受管 Git 工作树或临时目录上才可请求，且需要 RuntimeCapabilities.supports_workspace_write。驱动未确认时启动失败。RunInteractionPolicy.workspace_write 记录确认结果。WorkspaceSpec.resume_managed_worktree 仅和 reuse_existing_worktree 一起用于恢复同会话的保留工作树，不接管外部路径。
- GetRunResponse.guarded_cleanup_supported 表明该受管工作树支持保护性移除，WorkspaceSummary.removed 在详情和列表中表明已回收，列表通过运行标识、会话及目录匹配已有回收记录。调用方必须先检查支持情况。CleanupRunWorkspaceRequest.require_unchanged 禁止强制、删除分支或作用于普通目录。仅允许已结束、仍拥有目标的本机会话。失败时保留工作树，原始会话记录仍可读取。

### 有界参考文字

GetRunResponse.supports_prior_context 指示本机独占对话可以向新启动请求传递参考文字。RunSpec.prior_context 只允许本机独占新会话，需要非空输入标识、正文及受管工作区，最多 16 KiB。不允许分叉、复用原生句柄或远程请求。内容计入请求指纹。在驱动边界将其置于本次用户消息前作为参考文字，不提升到系统指令。语义用户输入事件仅保留本次正文。带独立正文和附件的有标识输入也使用原正文作为语义记录，避免附件内容和聊天文字混合。

### 本机队列管理
私有本机运行可通过 GetRun 的可选输入队列快照读取版本、输入标识、脱敏内容和可编辑性。仅在请求明确要求时读取快照。无快照与可控空队列含义不同。版本绑定运行、顺序和内容。UpdateQueuedInput 绑定 run_id、command_id、input_id、快照版本和单一动作（编辑文字、撤回、前移或后移一位）。编辑遵循原投递前钩子。能力缺失、版本过期、已出队、身份不清或越界都应拒绝，调用方重新读取。不得用撤回再发送模拟编辑。成功编辑和撤回写入脱敏语义记录，原输入和原命令回执保留；重放以同一输入标识关联更正。队列属于运行中的驱动，不保证守护进程崩溃后恢复排队执行。

### 本机并发上限
GetStatus.machine.max_concurrent_runs 返回当前生效值，active_run_count 包含已预留的启动和仍在内核中的独立运行，每个运行只占一份。仅本机已认证的操作员、个人节点、无控制面连接配置且未由环境变量覆盖时，can_set_local_concurrency 为真。SetLocalConcurrency 要求目标值 1 至 64 及读取时的 expected_max_concurrent_runs。服务核对内存和当前配置文件，原子持久化 max_concurrent_runs，再更新准入检查。过期写入应拒绝，调用方须重新读取。调低时不终止任何任务。已占用数可暂时大于上限。排队消息、预热空进程和助手内部工具不独立计数。

本机运行完成一轮后，仍保留原生会话以便继续追问的空闲运行不占用 active_run_count 和新的启动准入名额。远程控制面运行及持有租约的运行、尚未完成首轮的空会话、存在未结束工具调用或活跃子任务的运行，以及正在启动、生成、存在待投递排队消息或待落盘输入、等待用户回答或审批、停止中的运行继续占用名额。空闲运行仍可通过原有 run_id 接收追问，从空闲态唤醒与 StartRun 共用并发准入检查；满载时直接拒绝且不持久化失败回执，腾出名额后可用同一 command_id 重试并重新计入占用。已占用名额的运行继续接收排队或插话输入不重复消耗名额。守护进程不会因为释放名额而删除会话、工作区、历史事件或幂等回执。

### 结构化输出校验、防误围栏与临时 MCP 令牌

- **结构化输出校验与原生 `outputSchema` 透传**：当 `RunSpec.output_schema_json` 设置时，支持原生 Schema 的驱动（如 Codex `turn/start`）直接下发 `outputSchema`。内核校验器从多候选 JSON 片段中筛选通过 Schema 校验的有效结果；在 `strict_output_schema = true` 且无合法结果时以 `FAILURE_CODE_OUTPUT_SCHEMA_INVALID` 收尾。
- **已确认终态防围栏（`IsTerminalAcked`）**：本地隧道轮询器跳过已在 WAL 中确认终态送达的 Run，防止在重连或续租边界出现事后误围栏；`cpkit` 同样保护同一机器已完成的 Run 不被其后续 `ClaimRuns` 误围栏。
- **锁定 HTTP MCP 的逐 Run 临时 Bearer Token**：经 `allow_ephemeral_bearer_token` 显式授权的锁定 HTTP MCP 服务，可由 `BeforeStartRun` Hook 补丁通过 `mcp_bearer_tokens` 注入单次运行的临时 Bearer Token。令牌仅存在于当前进程内存与受控出站请求头中，不落盘、不进入后续 Hook 请求，并自动注册进 `Redactor`。
