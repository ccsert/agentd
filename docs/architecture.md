# agentd 系统架构规格说明书

> **状态**：v0.22+（覆盖 12 个内置协议族、四类运行拓扑与轻量心跳、混合直连同步、插件热重载、密钥库、托管存储快照、通用网关兼容、桌面宿主与低延迟本机交互规格）
>
> **定位**：100% 业务无关、开放、纯原生 Go 单二进制（`CGO_ENABLED=0`）的通用 AI Agent 执行守护进程、CLI 与多语言 SDK 底座。

---

## 1. 设计红线与开放性原则

1. **零业务概念泄漏（Zero Domain Leakage）**：
   - `agentd` 仓库与 `proto/agentd/v1` 中**严禁**出现 `WorkItem`、`Release`、`Pipeline`、`Sprint`、`Project`、`Squad` 等特定业务控制面实体。
   - 业务关联一律通过不透明键值字段 `correlation_ref`（`map<string, string>`）与 `metadata` 透传。
   - 本仓库自带 [`examples/minimal-control-plane`](../examples/minimal-control-plane)，作为完全独立的参考控制面持续验证协议通用性。
2. **纯原生 Go 单二进制（默认零 Node.js / 零 CGO）**：
   - 整个守护进程与 CLI 合并为单个静态二进制 `agentd`，编译目标覆盖 `darwin/{arm64,amd64}`、`linux/{arm64,amd64}`、`windows/amd64`。
   - 默认运行态不依赖 Node.js、Python 或本地 C 编译器。
3. **成熟开源框架优先（No Wheel Reinvention）**：
   - 协议编解码、跨语言 SDK、ACP/MCP 传输、插件隔离、本地 WAL 存储、配置加载、系统自启与钥匙串一律采用宽松协议的成熟开源框架，团队只专注精写核心执行状态机与 12 个纯 Go 内置协议族（20 个内置 Runtime ID）。
4. **Clean-Room 许可洁净**：
   - 全仓采用 **Apache-2.0**。
   - 借鉴 OAR（Apache-2.0）的无损记录流、能力诚实声明与投递语义规范；所有 Go Driver 均直接依据上游 CLI 公开协议独立编写，不复制任何限制商业嵌入/托管许可证项目的源码或测试夹具。

---

## 2. 成熟框架选型矩阵

| 子系统 | 选定框架 / 库 | 协议 | 职责边界 |
|---|---|---|---|
| 契约与校验 | **Protobuf + Buf** + `buf.build/go/protovalidate` | Apache-2.0 | 唯一事实源、breaking/lint 检查、声明式字段校验 |
| RPC 与传输 | **`connectrpc.com/connect`** + **`grpc-java`** + **`@connectrpc/connect`** | Apache-2.0 | 单端口同时兼容 Connect（HTTP/1.1 & HTTP/2）、标准 gRPC 与 gRPC-Web |
| ACP 协议族 | **`github.com/coder/acp-go-sdk`** / **`caelis-labs/acp-go-sdk`** | Apache-2.0 | 统一驱动所有兼容 Agent Client Protocol 的 CLI |
| Host MCP Broker | **`github.com/modelcontextprotocol/go-sdk`** | MIT | 回环 HTTP / stdio MCP Server，向 Agent 暴露控制面/宿主工具 |
| 多语言外置插件 | **`github.com/hashicorp/go-plugin`**（gRPC 模式） | MPL-2.0 | 跨进程插件握手、健康检查、崩溃隔离，支持 Go/TS/Python/Rust 插件 |
| 本地 WAL / 状态 | **`modernc.org/sqlite`**（WAL）+ **`sqlc`** | BSD / MIT | 事件缓冲、游标 ACK、终态重报队列、幂等 `command_id` 去重 |
| CLI 与配置 | **`github.com/spf13/cobra`** + **`github.com/knadh/koanf/v2`** | Apache-2.0 / MIT | 命令行树与多源级联配置（YAML/TOML + Env + Flag） |
| OS 守护服务自启和故障恢复 | **`github.com/kardianos/service`** | zlib | 用户级 `launchd` 与 `systemd` 对各 Profile 独立托管，Windows 由服务控制管理器启动并处理退出与恢复 |
| 本机凭据 | **`github.com/zalando/go-keyring`** | MIT | macOS Keychain / Windows Credential Manager / Linux Secret Service（headless 降级 `0600` 文件） |
| 观测与退避 | `log/slog` + **`cenkalti/backoff/v4`** + **OpenTelemetry** + **GoReleaser** | BSD / MIT / Apache-2.0 | 结构化日志、抖动退避重连、OTel 导出与多端静态发版 |

---

## 3. 微内核分层映射

```text
internal/
├── spi/                 # 纯微内核接口与注册表（RuntimeDriver / WorkspaceProvider / ArtifactStore / Store / EventBus / RecordHook / HostRuntime）
├── core/                # 100% 零具体插件、零 SQL、零传输依赖的微内核（受控 WaitGroup 并发 + 强制内置 Redactor + 停滞看门狗 + 恢复交接）
├── events/              # 轻量线程安全进程内 EventBus
├── procgroup/           # 跨平台进程组隔离与树回收（Unix Setpgid / Windows Job Object）
├── runtimes/            # 自治 Runtime 插件包（acp / codex / claude / pi / cursor / dsh / kimi / qwen / bottega / droid / muse / qoder / plugin），禁止互引与直连 SQL/传输
├── workspaces/          # 自治工作区/沙箱插件包（localdir / ephemeral / gitworktree / docker / plugin）
├── storage/             # 自治制品存储后端（localfs），经 spi.ArtifactStore 解耦
├── hooks/               # 声明式与外置生命周期钩子适配器
├── pluginmgr/           # 离线原子安装、升级、回滚与 Profile 状态管理
├── vault/               # Profile 级可复用密钥库（具名占位符与策略控制）
├── telemetry/           # 可选 OpenTelemetry 指标与链路订阅器（经 spi.EventBus + spi.RecordHook 解耦挂载）
├── store/sqlite/        # 单一持久层实现 spi.Store（modernc.org/sqlite WAL + sqlcgen）
├── transport/           # Connect/gRPC DaemonServer 与出站 TunnelClient（仅依赖 spi + core）
├── mcpbroker/           # 官方 modelcontextprotocol/go-sdk 回环 HTTP Broker
├── app/                 # 单一组合根：装配注册表、单实例 daemon.lock、可选 --workspace-grants、autoGC 调度、插件热重载排空与 SIGTERM 分阶段优雅收尾
├── cli/                 # 薄 Cobra CLI（委托 internal/app 与 sdk/go）
└── archtest/            # Go AST 架构护栏测试（每次 go test 强制校验全仓工程红线）
```

> 详细工程宪法与 5 套扩展 Playbook（新增协议族 / 新增沙箱 / 零代码 ACP YAML / 多语言 gRPC 插件 / EventBus 订阅）见 [AGENTS.md](../AGENTS.md)。

`spi.Store` 聚合 Run、事件 WAL、交互投影、混合同步、幂等和制品台账接口。事件追加与交互投影仍在同一事务内完成。Skill 同步、快照管理和工作区 Diff / Merge 各由独立协作者处理。

### 分阶段优雅排空（SIGTERM Phased Drain）
`internal/app/runtime.go` 在收到退出信号时严格按顺序执行：
1. 停止本地 HTTP/2 入口与出站控制面隧道；
2. 调用 `core.Kernel.Shutdown(ctx)` 中止活跃会话并通过 `sync.WaitGroup` 排空所有记录泵协程；
3. 关闭已加载的外置 `hashicorp/go-plugin` 子进程；
4. 最后关闭 SQLite WAL 连接，保证零半写与零游标丢失。

## 4. 系统拓扑与四类运行模式

```mermaid
flowchart LR
  subgraph Platform["任意研发 / Agent 平台 (唯一控制面，如 Go / Java / TypeScript 控制面)"]
    CP["ControlPlaneService\n• 能力与策略下发\n• 多端遥测汇聚与回放\n• 跨端协同路由与 RBAC 鉴权"]
  end

  subgraph MachineA["用户机器 A (单进程 Profile 隔离)"]
    ShellA["本地编排壳 A\n(如 T3 式壳 / CLI / IDE)"]
    AgentDA["agentd A\n(异步并发多端 Run)"]
    WALA[("SQLite WAL\n(state.db)")]
    MCPA["Loopback MCP Broker\n(127.0.0.1 + Random Bearer)"]

    ShellA -->|"模式 B：本机直连\n(UDS / 127.0.0.1 + Token)"| AgentDA
    AgentDA <--> WALA
    AgentDA <--> MCPA
  end

  subgraph MachineB["用户机器 B (单进程 Profile 隔离)"]
    ShellB["本地编排壳 B"]
    AgentDB["agentd B\n(同时跑 B 本地 Run + 平台/A 远程 Run)"]
    GitCacheB[("Bare Git Cache\n+ Linked Worktrees / Docker")]

    ShellB -->|"本机直连 (可观测本地+远程 Run)"| AgentDB
    AgentDB --> GitCacheB
  end

  AgentDA <-->|"模式 A/C：出站 Tunnel\n(能力下发 + 本地 Run 异步上报)"| CP
  ShellA -.->|"跨端操作 B (经平台鉴权转发)"| CP
  CP <-->|"模式 A：出站 Tunnel\n(派发隔离 Run / 协同 DeliverInput / 上报事件)"| AgentDB
```

> **唯一控制面原则**：不引入独立于平台之外的第二层“中心编排服务”。跨机器协同（如用户 A 操作用户 B 的 `agentd`）统一由平台侧完成身份认证、业务 RBAC 鉴权与隧道路由；本机编排壳只需在传输层区分目标（本机直连 `DaemonService` vs 经平台代理转发到远端 `agentd`），上层消息模型与事件流完全复用 `agentd.v1`。

### 模式 A：主动出站隧道模式（平台派单与跨端协同）
- `agentd` 主动向控制面建立出站 TLS 连接，**宿主机不监听公网入站端口**，可直接穿透内网/NAT/办公机。
- 首选 HTTP/2 双向流 `Attach`（实时下发 Run / 控制命令 / 能力包更新通知 / 心跳）；当企业反向代理不支持 HTTP/2 双向流时，无缝降级为同套 Protobuf 契约的 HTTP/1.1 `ClaimRuns`（长轮询）+ `PushEvents`（批量上传）+ `PollCommands`。

### 模式 B：纯本机直连模式（零控制面独立运行）
- `agentd daemon run --local` 仅监听本机 Unix Domain Socket（Windows 为 Named Pipe 或 `127.0.0.1` 随机端口 + 高熵 Bearer Token）。
- 任意 Go / Java / TypeScript 应用、本地编排壳或 `agentd run` / `agentd chat` CLI 直接调用 `DaemonService`，无需部署任何中心服务端。

### 模式 C：本地直连 + 平台异步融合模式（推荐生产常态）
- **数据面本地直连，控制/观测面异步上云**：本机编排壳直连 `DaemonService` 发起新对话与本地编排，零网络延迟、断网照常工作；同一 `agentd` 守护进程同时维持与平台的出站隧道。
- **按 Run 归属严格隔离控制权（平台不干扰本地编排）**：
  - `RUN_ORIGIN_LOCAL`（本地编排层发起，`lease_epoch = 0`）：控制权归本机编排层，**不受平台 Lease Fencing 杀断**；平台默认只读接收其异步上报，拒绝平台侧控制指令（除非本地显式将该会话切换为 `COLLABORATION_MODE_SHARED`）。
  - `RUN_ORIGIN_CONTROL_PLANE`（平台或跨端协作者派发，`lease_epoch > 0`）：受控制面租约管辖，默认受工作区模式策略约束，支持 Worktree、Docker 与逐 Run 私有空工作区，与本地对话异步并发；同时本机编排壳也可通过 `DaemonService` 实时观测或参与协作。
- **平台与编排层双轨注入（Capability & Policy Layering）**：
  - 平台通过 `SyncCapabilityBundle` 向 `agentd` 下发组织/租户级的默认 MCP Servers、System Instructions / Skills 片段、环境变量默认值、受管 ACP Manifest 与硬安全护栏，并在本地 SQLite 缓存以支持离线生效。
  - 启动 Run 时按确定性四层优先级合并：
    1. **平台硬安全护栏（Hard Policy Guardrails）**：不可被本地编排层降级绕过（例如禁用高危 runtime、模型白名单、强制远程任务走隔离沙箱、强制脱敏）；
    2. **本机编排层 / 单 Run 覆盖（Orchestrator Overlay）**：编排壳注入的会话级 MCP、工作流提示词与模型参数（不得覆盖平台标记 `locked = true` 的条目）；
    3. **平台默认能力注入（Platform Defaults）**：平台统一下发的默认 MCP、Instructions / Skills（按 `priority` 有序拼接而非粗暴覆盖）；
    4. **本机 Profile 基础配置（Local Profile Config）**。
  - **宿主回调工具边界**：编排层或平台提供的动态回调工具优先经官方 `internal/mcpbroker`（Loopback MCP Server）暴露给 Agent，保持微内核与具体 CLI 内部实现解耦。

### 本地 Run 异步同步粒度与平台侧续聊不变量
- Profile 通过 `local_sync_mode` 配置本地 Run 上报粒度（单 Run 可降级但不可高于 Profile 上限）：
  - `off`：本地 Run 不上报平台；
  - `metadata_usage`：仅异步上报元数据、状态、Token 用量与终态摘要（平台端仅作只读观测与计费审计）；
  - `full_redacted`：经内核 `Redactor` 脱敏后异步上报完整 `RecordEnvelope` 流（含用户输入、思考/文本、工具调用、交互记录与终态）及续接锚点（`session_id`、`native_session_handle`、`runtime_id`、`model`、`workspace_summary`、`collaboration_mode`）。
- **脱敏与续聊兼容性（`Resume != Replay`）**：
  - `core.Redactor` 仅替换敏感凭据（Bearer/API Key/JWT/PEM/动态注册 secret）为 `[REDACTED]`，**不破坏业务对话文本、代码修改与工具上下文**。
  - **同机续接**：活跃 Run 直接通过 `DeliverInput` 注入本机运行中的底层进程；已结束 Run 由平台携带 `session_id` + `native_session_handle` + 工作区锚点在本机触发原生 `resume`，底层 CLI 直接加载本机原生完整上下文，不受事件流脱敏影响。
  - **跨机交接**：若原机器离线需在其他机器接力，平台基于已同步的 `full_redacted` 完整事件流构建交接上下文并配合 Git 远端分支续作，脱敏机制恰好防止原机器私人凭据跨机泄漏。
  - **平台侧交互续聊前提**：仅当本地会话满足 `local_sync_mode = full_redacted`（确保人类与协作者在平台侧可见完整对话与事件流，且内核保证 `USER_INPUT` 统一入 WAL）并显式开启 `COLLABORATION_MODE_SHARED`（或为平台派发 Run）时，平台侧才允许直接继续对话或接入协同。

### 模式 D：轻量直连模式（Heartbeat-Only）
- 通过 `agentd connect --heartbeat-only` 或 Profile `heartbeat_only: true` 显式启用，并在入网和每次 `RegisterMachine` 时与服务端协商确认（缺失 `heartbeat_only` 能力确认则拒绝保存凭据或启动隧道）。
- 仅发送携带运行时探测清单与总占用数的单次心跳，以及双方均声明支持 `sync_capability_bundle` 时的能力包同步；**严格禁止** `Attach`、远程派单、租约traffic、命令轮询与本地 Run 事件上传（固定 `local_sync_mode: off`、`remote_dispatch_mode: disabled`）。
- 适用于只需机器在线状态与运行时清单的轻量节点注册场景，任务编排仍由接入方负责。

### 远端接单保护边界与空闲会话容量释放
- 每个 Profile 可独立配置远端派单保护策略，确保多端协作绝不拖垮或污染本地开发工作流：
  - `remote_dispatch_mode`：`disabled`（仅同步与拉取能力，不接收平台派单）/ `isolated_only`（默认：接收平台派单，拒绝 `LOCAL_DIR` 模式。Worktree、Docker 等模式仍按各自的路径规则准备工作目录）/ `allow_all`；
  - `max_remote_concurrent_runs`：独立于总 `max_concurrent_runs` 的远端并发上限，为本地直连编排保留专属执行槽位。
- **本地空闲常驻会话容量释放**：本机多轮运行完成一轮并进入 `IDLE`（保留原生会话等待追问）后，释放 `active_run_count` 与新的启动准入槽位；远端控制面及持有租约的运行、尚未完成首轮的空会话、存在未结束工具调用或活跃子任务的运行，以及正在启动/生成/排队/等待交互/停止中的运行继续占用槽位。空闲会话被追问唤醒时与 `StartRun` 共用并发准入检查，个人节点还可通过 `SetLocalConcurrency`（1–64）在线持久化调整 `max_concurrent_runs` 而无需重启活跃运行。

---

## 5. 分布式可靠性与 SQLite WAL 状态机

开始准备工作区或驱动的 Run 已占用并发名额。总数包含本地和远端的启动中与运行中任务，同一运行在启动池、内核和租约表中出现多次只计一次。只有远端运行进入 held_run_ids。启动失败或结束后释放名额。

任务生命周期按完整 Run ID 互斥，命令去重按完整 Command ID 单独互斥。不同标识不会因哈希分片冲突等待其他任务清理或结束。相同目录仍受独占写租约保护。最后一个持有者或等待者离开时回收锁条目。

降级轮询保持同一 Run 的命令及回执顺序，不同 Run 最多并发处理 8 项，后续轮询排除仍在处理的运行。租约续期独立使用至多 8 个并发名额，按租约 TTL 的三分之一或 5 秒中较短的间隔检查。同一运行的事件上传和续租仍互斥，等待上传结束的运行不占用续租 RPC 名额，释放锁时唤醒等待队列。扫描覆盖节点配置的远端名额。不得因一条失败遗漏整批其他运行，停机须取消并等待所有在途处理。

### 5.1 标识符边界（绝不混用）
- `machine_id`：机器物理/Profile 级稳定身份（UUIDv7）。
- `session_id`：逻辑对话会话 ID（跨多次 Run 持续存在），映射到原生 `native_session_handle`。
- `run_id`：单次执行尝试 ID，绑定单调递增的 **`lease_epoch`**（每次认领/续租或重分配严格递增）。
- `stream_id` + `seq`：每次原生 Runtime 进程打开产生独立 `stream_id`，流内事件序号 `seq` 从 `1` 单调递增；原生 `resume` 重开进程产生新的 `stream_id` 并通过 `parent_stream_id` 串联，避免游标混淆。
- 轮询回执通过 `command_ack_outbox` 记录对命令去重表的引用、目标摘要、原租约代次和退避时间。只在同一控制面与同一注册机器下发送，按有限批次在终态后继续投递。确认、重复确认、围栏拒绝或明确永久拒绝后结束投递，过期任务的待投递命令结果单独保留，最后一条回执结算后随即清除相应的延迟删除记录。断开连接时保留未确认结果，重传由隧道管理，不在内核重放命令。
- `command_id` / `input_id`：`command_id` 用于控制面指令幂等去重；`input_id` 代表一条逻辑用户输入，支持多次投递尝试的归因关联。

<a id="52-lease-fencing-与认领丢响应恢复"></a>

### 5.2 Lease Fencing 与认领丢响应恢复
1. **认领对账（`held_run_ids`）**：每次调用 `ClaimRuns` 或重连 `Attach` 时，`agentd` 上报本机当前真实持有的 `held_run_ids`（来自 SQLite `runs` 表）。若上一次认领在服务端已提交但网络丢响应，控制面可依据 `held_run_ids` 差异决定重派或立即释放。
2. **租约围栏（`lease_epoch`）**：`agentd` 每次 `HeartbeatRun`、`PushEvents`、`CompleteRun` 都携带 `(run_id, lease_epoch)`。控制面严格拒绝 `lease_epoch < current_lease_epoch` 的迟到写入，彻底杜绝脑裂双写。
3. **本地 SQLite WAL 持久化（`db/migrations/0001_init.sql`）**：
   - 事件写入流程：`Driver 产出 RecordEnvelope` → **双端脱敏** → 原子写入 SQLite `event_wal` → 异步按 `(stream_id, seq)` 批量上报 → 收到控制面返回的 `acked_seq` 后推进 `event_streams.acked_seq`。
   - 终态可靠队列：`terminal_outbox` 表持久化 Run 终态（含 `exit_classification`、`cleanup_confirmed` 与 `final_summary`），守护进程重启后自动继续重报，直到控制面确认或收到明确永久拒绝（409/410）后转入 `quarantined` 态。
   - **区分「Turn 结束」与「进程树回收完成」**：终态记录明确包含 `process_cleanup_state`（`CLEANUP_CONFIRMED` / `CLEANUP_TIMEOUT` / `CLEANUP_UNKNOWN`）。
   - Unix 子进程完成 Wait 后，若先前进程组回收超时或结果未知，允许在 150 毫秒内以信号 0 复查本次隔离进程组。仅在系统明确返回 ESRCH 时确认组已消失，不再发送终止信号。未等待完毕、组归属不明、权限不足或仍有成员时保留原状态，命令失败和取消仍按原错误返回。
4. **混合同步与离线能力缓存（`db/migrations/0002_hybrid_sync_and_capabilities.sql`）**：
   - `run_hybrid_meta` 保存可同步的 Run 元数据。调用方在更新同步快照时推进 `sync_revision`。收到响应后确认发出快照时读取的修订号。ACK 单调推进且受当前修订号限制，迟到响应无法覆盖更新。
   - 迁移 `0012_local_sync_retry.sql` 为 `run_hybrid_meta` 增加 `sync_retry_at` 和 `sync_failures`。传输失败或平台未接受时，`HybridSyncStore.DeferLocalRunSync` 只更新仍未确认的同一修订。重试时间按 200 ms 起步指数退避，上限 30 秒。列表按重试时间或原更新时间、运行编号排序，重启后沿用。新修订和当前修订的确认清除退避，调度本身保持业务时间戳和确认游标不变。
   - 每条同步队列最多同时发送四个请求，同一运行的元数据按修订单独串行。事件上传和终态重报跳过已被占用的运行锁，释放锁时唤醒等待的队列，退出时取消并回收在途请求。
   - 仅启用同步的本地 Run 进入元数据同步队列。仅 `full_redacted` 本地 Run 的未确认事件流进入本地事件上传队列，沿用 `event_streams.acked_seq`。
   - `capability_bundles` 按 Profile 存储最后获取的版本和 Protobuf 载荷，供离线读取。
5. **SQLite 演进与终态防误围栏（`0008`–`0012`）**：
   - `0008_run_interactions.sql`：在 `runs` 表保存已应用交互策略，并在同一 WAL 事务内维护未决交互投影与序号索引；
   - `0009_local_stream_rejection_recovery.sql`：记录本地事件流的永久拒绝原因（`not_found` / `permission_denied`），未确认记录受 GC 保护；
   - `0010_command_ack_outbox.sql` 与 `0011_command_delivery.sql`：持久化轮询命令去重结果的脱敏回执引用、目标摘要与原租约代次，终态后仍可退避重报；
   - `0012_local_sync_retry.sql`：记录本地元数据当前修订的重试时间与失败次数，进程重启后保留指数退避；
   - **已确认终态防围栏（`IsTerminalAcked`）**：隧道轮询器与控制面套件跳过已在本地确认终态的 Run，避免在重连或续租边界触发事后误围栏。

---

## 6. Multi-Profile、工作区隔离与安全边界

### 6.1 Multi-Profile（每 Profile 一独立信任域）
- 每个 Profile 拥有独立目录 `~/.agentd/profiles/<name>/`：独立 `config.yaml`、独立 `state.db`、独立 `workspaces/`、独立本地 socket、独立日志与独立 OS 钥匙串命名空间。
- 一个控制面令牌只能访问绑定其 Profile 的资源；控制面下发的任务**严禁**跨出当前 Profile 允许的 `allowed_workspace_roots`。

### 6.2 工作区隔离策略
- **隔离 Worktree 模式（托管/共享任务默认强制）**：
  - 在 `~/.agentd/profiles/<name>/repos/<repo_hash>.git` 维护共享 Bare Git 缓存（同仓并发 fetch 加进程内与文件锁互斥）；
  - 为每个 Session 在 `workspaces/wt-<short_hash>/` 创建独立 `git worktree`（短哈希命名规避 Windows `MAX_PATH` 限制）；
  - 同 Session 多轮对话/同事接管复用同一 Worktree，跨 Session 物理隔离；
  - Git 操作直接调用宿主机 `git` CLI，完整兼容大仓、LFS、子模块与 SSH/Credential Helper。
- **本地原地目录模式（仅个人私有直连或显式授权路径允许）**：
  - 严格校验 `cwd` 位于用户配置白名单内，且通过 `filepath.EvalSymlinks` 防止符号链接穿越。

**Docker 容器内隔离执行边界（`WORKSPACE_MODE_DOCKER`）。** `WORKSPACE_MODE_DOCKER`（`agentd run --docker-image`）不再采用宿主机跑 Runtime 的旧伴生模式，而是在非 root 隔离容器内通过 `spi.SandboxExecutor`（`docker exec -i`）直接运行已适配的 Runtime CLI 及其全部派生子进程（`codex`、`claude`、`dsh-native`、`pi`、`acp`），未适配驱动在启动前 fail-closed 返回 `FAILURE_CODE_UNSUPPORTED_OPTION`。容器默认强制 `--cap-drop=ALL`、`--security-opt=no-new-privileges:true`、只读根文件系统、CPU/内存/PID 限额与受控网络白名单（默认 `bridge`，支持自定义网络与 `none`，禁止 `container:*`），挂载主工作区、逐 Run 隔离暂存目录（`/run/agentd/{cfg,skills:ro,tmp}`）、按隔离域落盘的会话目录（`/run/agentd/session`）以及校验后的团队共享附加目录（`extra_mounts`），并支持按 Profile 白名单切换 `runc` / `runsc`（gVisor） / `kata`。详见[容器内隔离执行与沙箱调度规格](sandbox-execution.md)。

### 6.3 诚实安全模型与进程树回收
- **OS 用户 / 容器 / VM 是唯一真实隔离边界**：`agentd` 不假装某个 CLI 的 `--sandbox` 参数提供租户级安全隔离；在多租户/高敏感场景，建议在不同 OS 用户或独立容器/VM 中运行 `agentd`。
- **凭据不落盘上传**：用户本机 CLI 认证信息（Codex/Claude/OpenCode 登录态）永远留在宿主机；Run 级控制面短时令牌通过内存/受控临时句柄注入 Host MCP Broker 或子进程环境，Run 结束立刻吊销与清除。
- **双端脱敏**：`agentd` 在写入本地 SQLite WAL 和上报控制面之前，强制执行值级 + 结构化键名脱敏（Bearer Token、API Key、JWT、私钥 PEM、Base64 包装凭据、已注册的动态 secret 值），确保敏感内容既不落日志也不出网。
- **跨平台进程树强杀**：Unix 使用独立 Process Group (`Setpgid: true`) + 先 `SIGTERM` 宽限期再 `SIGKILL` 整组回收；Windows 使用 `Job Object`（`JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`）保证孙进程绝不残留。

---

## 7. 首期混沌故障验收标准（Phase 2 Exit Gate）

任何 `agentd` 生产里程碑发布前，必须通过以下 7 项自动化故障验收：
1. **认领丢响应**：控制面提交认领后主动断开响应，下一次 `Attach`/`Claim` 携 `held_run_ids` 精确恢复，零僵尸任务。
2. **旧租约迟到写入**：模拟网络分区触发租约重分配，旧 `agentd` 携旧 `lease_epoch` 上报事件与终态均被控制面拒绝。
3. **断线游标续传**：运行中途断网 30 秒，SQLite WAL 持续缓存事件，恢复网络后按 `(stream_id, seq)` 无丢帧、无重复补齐。
4. **Daemon 进程崩溃恢复**：中途 `SIGKILL` 杀掉 `agentd`，重启后自动从 `terminal_outbox` 重报未确认终态，并对未知外部副作用的残留 Run 发起状态对账。
5. **Steer 与 Turn 结束竞态**：在 Turn 即将完成瞬间发出 `deliver(now)` / `deliver(after_turn)`，验证返回明确回执（`INJECTED` / `QUEUED` / `REJECTED_NO_ACTIVE_TURN`），无静默丢失或跨 Turn 错投。
6. **子进程树回收**：Agent 派生长时间后台子 Shell，收到 `CancelRun` 后验证孙进程在宽限期内全部退出并上报 `CLEANUP_CONFIRMED`。
7. **双 Profile 强隔离**：同机运行两个 Profile，验证凭据、SQLite 状态、Worktree 路径与事件流零交叉。

## 8. 桌面宿主、动态目录授权与低延迟本机交互

### 8.1 本机宿主与动态授权边界

本机客户端可附着现有服务，只有自己创建的子进程才可由该宿主停止。就绪以带凭据的 `GetStatus(skip_runtime_probe=true)` 为准。守护进程关闭监听后仍需排空，锁文件持续存在，等待应依据子进程退出或重新握手。不要通过文件是否存在、PID 扫描或删除锁判断归属。

动态授权仅限显式启用的个人本机服务（`daemon run --local --local-auth --listen auto --workspace-grants`），要求私有 socket 或命名管道、本机 Bearer 和关闭远程隧道。默认仅当前进程有效。显式持久化时由 SQLite 保存 Profile 与真实路径，已卸载的目录仍可按登记路径撤销。变更只影响新的目录准入，已有进程已获得的文件系统权限不受影响。静态配置不可通过撤销动态授权来改写。

桌面宿主示例见 [Go 本机 SDK 接入指南](../sdk/go/local/README.md)，包含并发启动、分级探测、目录授权和会话结束条件。

### 8.2 Go 会话客户端（`sdk/go/local`）

`sdk/go/local` 的 Host 复用已有连接。`Runtimes` 查询本机安装，`Models` 只查询指定运行时，保留模型目录状态、推理档位与上游诊断。`NewSession` 只接受用户已经选择的本机绝对目录，允许授权时按规范路径检查并按需追加当前进程授权。空目录使用逐 Run 的临时工作区。旧服务继续执行原有目录限制。客户端不自动改配置、重启或放宽审批。

首次 `Send` 启动 Run，后续输入进入同一 Run。默认在当前轮结束后投递。交互审批与用户提问保留独立策略。每次命令都生成独立 ID，调用方可在重试时复用输入 ID。SDK 检查 `accepted` 和 `FailureDetail`，保留原始错误链。

订阅绑定 `run_id` 和 `stream_id`，仅在传输中断时做有界退避，从已交付的 `after_seq` 继续读取。断线不重发输入，不在后台启动替代任务。根 `TURN_ENDED` 表示本轮结束，根 `RUN_TERMINAL` 表示任务结束。应用持久化成功处理的游标即可在重开界面时恢复订阅。原生上下文续接需另行显式指定已结束的来源，并验证运行时、工作目录和原生句柄。

### 8.3 会话活动状态与定向轮次中断

内核用同一份根轮次进度、队列、待处理交互和停止信号计算 `SessionActivity` 状态。详情和列表共用投影，读取无需扫描历史消息或为列表逐项查询数据库。根轮次切换先更新进度再发布事件。子任务的轮次事件不改变主会话进度。重启后尚未核实的记录显示恢复中，禁止推测为可发送。

本地定向中断（`InterruptTurn`）以流和已持久化的根轮次起点为边界。执行命令时重新核对轮次，驱动在自身锁内核对目标。不会持有进度锁等待原生响应，也不会撤回或重新投递队列中的输入。

### 8.4 首次打开前的进程准备（`PrepareRuntime`）

进程准备按内核实例与驱动实例隔离，每种驱动最多一个，合计最多两个。沿用启动准入、停机取消与等待机制，初始化限时，空闲 90 秒销毁。只为本地普通新会话启用。消费发生在运行策略、工作区、钩子与授权处理之后。拒绝对恢复、外部插件、运行凭据、环境覆盖、外部模型配置、工具注入和共享运行使用准备进程。没有合适进程时保持原启动行为。

### 8.5 生成中正文预览

内核通过可选的 `spi.AssistantPreviewSource` 获取可覆盖的单次生成正文与版本变更通知。本机操作员显式请求后，内核按执行与流归属校验，应用当前 `Redactor` 后才可返回。临时内容不进历史、总线或控制面，正式记录仍经原始管道。等待通知与订阅共用现有生命周期。

### 8.6 有界参考上下文与驱动队列锁内管理

本机独占新会话可通过 `RunSpec.prior_context`（最多 16 KiB）将有限的前序参考文字仅在打开驱动边界合成到本次输入前，语义 `USER_INPUT` 记录仍保留用户原始正文与 `input_id`。对驱动自有待发队列，内核通过可选 `spi.InputQueueSession.WithInputQueue` 在与实际出队相同的锁内提供快照与原子变更（编辑文字、撤回、前移/后移），避免竞态误改已出队输入。
