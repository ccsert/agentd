# agentd 系统架构规格说明书

> **状态**：v1.0-draft（Phase 1 规格基线）  
> **定位**：100% 业务无关、开放、纯原生 Go 单二进制（`CGO_ENABLED=0`）的通用 AI Agent 执行守护进程、CLI 与多语言 SDK 底座。

---

## 1. 设计红线与开放性原则

1. **零业务概念泄漏（Zero Domain Leakage）**：
   - `agentd` 仓库与 `proto/agentd/v1` 中**严禁**出现 `WorkItem`、`Release`、`Pipeline`、`Sprint`、`Project`、`Squad`、`DevForge` 等特定业务控制面实体。
   - 业务关联一律通过不透明键值字段 `correlation_ref`（`map<string, string>`）与 `metadata` 透传。
   - 本仓库自带 [`examples/minimal-control-plane`](../examples/minimal-control-plane)，作为与 DevForge 完全独立的第二控制面持续验证协议通用性。
2. **纯原生 Go 单二进制（默认零 Node.js / 零 CGO）**：
   - 整个守护进程与 CLI 合并为单个静态二进制 `agentd`，编译目标覆盖 `darwin/{arm64,amd64}`、`linux/{arm64,amd64}`、`windows/amd64`。
   - 默认运行态不依赖 Node.js、Python 或本地 C 编译器。
3. **成熟开源框架优先（No Wheel Reinvention）**：
   - 协议编解码、跨语言 SDK、ACP/MCP 传输、插件隔离、本地 WAL 存储、配置加载、系统自启与钥匙串一律采用宽松协议的成熟开源框架，团队只专注精写核心执行状态机与 2 个非 ACP 原生 Driver。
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
| OS 守护自启 | **`github.com/kardianos/service`** | zlib | 统一抽象 `launchd` / `systemd` / Windows Service |
| 本机凭据 | **`github.com/zalando/go-keyring`** | MIT | macOS Keychain / Windows Credential Manager / Linux Secret Service（headless 降级 `0600` 文件） |
| 观测与退避 | `log/slog` + **`cenkalti/backoff/v4`** + **OpenTelemetry** + **GoReleaser** | BSD / MIT / Apache-2.0 | 结构化日志、抖动退避重连、OTel 导出与多端静态发版 |

---

## 3. 微内核分层映射（参考 Arka 工程宪法）

```text
internal/
├── spi/                 # 纯微内核接口与注册表（RuntimeDriver / WorkspaceProvider / Store / EventBus / RecordHook / HostRuntime）
├── core/                # 100% 零具体插件、零 SQL、零传输依赖的微内核（受控 WaitGroup 并发 + 强制内置 Redactor）
├── events/              # 轻量线程安全进程内 EventBus
├── procgroup/           # 跨平台进程组隔离与树回收（Unix Setpgid / Windows Process Group）
├── runtimes/            # 自治 Runtime 插件包（acp / codex / claude / plugin），禁止互引与直连 SQL/传输
├── workspaces/          # 自治工作区/沙箱插件包（localdir / gitworktree / docker，未来 microvm）
├── telemetry/           # 可选 OpenTelemetry 指标与链路订阅器（经 spi.EventBus + spi.RecordHook 解耦挂载）
├── store/sqlite/        # 单一持久层实现 spi.Store（modernc.org/sqlite WAL + sqlcgen）
├── transport/           # Connect/gRPC DaemonServer 与出站 TunnelClient（仅依赖 spi + core）
├── mcpbroker/           # 官方 modelcontextprotocol/go-sdk 回环 HTTP Broker
├── app/                 # 单一组合根：装配所有注册表、插件与 SIGTERM 分阶段优雅排空
├── cli/                 # 薄 Cobra CLI（委托 internal/app）
└── archtest/            # Go AST 架构护栏测试（每次 go test 强制校验 9 条红线）
```

> 详细工程宪法与 5 套扩展 Playbook（新增协议族 / 新增沙箱 / 零代码 ACP YAML / 多语言 gRPC 插件 / EventBus 订阅）见 [AGENTS.md](../AGENTS.md)。

### 分阶段优雅排空（SIGTERM Phased Drain）
`internal/app/runtime.go` 在收到退出信号时严格按顺序执行：
1. 停止本地 HTTP/2 入口与出站控制面隧道；
2. 调用 `core.Kernel.Shutdown(ctx)` 中止活跃会话并通过 `sync.WaitGroup` 排空所有记录泵协程；
3. 关闭已加载的外置 `hashicorp/go-plugin` 子进程；
4. 最后关闭 SQLite WAL 连接，保证零半写与零游标丢失。

## 4. 系统拓扑与双运行模式

```mermaid
flowchart LR
  subgraph ControlPlanes["任意外部控制面 / 本地消费方"]
    CP1["DevForge (Go SDK)"]
    CP2["Java / Spring Boot (grpc-java)"]
    CP3["TS / Node / CLI (connect-es)"]
  end

  subgraph Machine["用户机器 / 算力主机 (单进程 Profile 隔离)"]
    AgentD["agentd 守护进程"]
    WAL[("SQLite WAL\n(state.db)")]
    GitCache[("Bare Git Cache\n+ Linked Worktrees")]
    MCP["Loopback MCP Broker\n(127.0.0.1 + Random Bearer)"]
    BuiltIn["内置 3 协议族\n(Codex / Claude / ACP)"]
    ExtPlugin["可选外置插件\n(hashicorp/go-plugin)"]

    AgentD <--> WAL
    AgentD --> GitCache
    AgentD <--> MCP
    AgentD --> BuiltIn
    AgentD -.-> ExtPlugin
  end

  AgentD -->|"模式 A：主动出站 Tunnel\n(HTTP/2 Connect/gRPC + HTTP/1.1 兜底)"| CP1
  AgentD -->|"模式 A：主动出站 Tunnel"| CP2
  CP3 -->|"模式 B：本机直连\n(UDS / 127.0.0.1 + Token)"| AgentD
```

### 模式 A：主动出站隧道模式（接入远程控制面）
- `agentd` 主动向控制面建立出站 TLS 连接，**宿主机不监听公网入站端口**，可直接穿透内网/NAT/办公机。
- 首选 HTTP/2 双向流 `Attach`（实时下发 Run / 控制命令 / 心跳）；当企业反向代理不支持 HTTP/2 双向流时，无缝降级为同套 Protobuf 契约的 HTTP/1.1 `ClaimRuns`（长轮询）+ `PushEvents`（批量上传）+ `PollCommands`。

### 模式 B：本机直连模式（零控制面独立运行）
- `agentd daemon run --local` 仅监听本机 Unix Domain Socket（Windows 为 Named Pipe 或 `127.0.0.1` 随机端口 + 高熵 Bearer Token）。
- 任意 Go / Java / TypeScript 应用或 `agentd run` / `agentd chat` CLI 直接调用 `DaemonService`，无需部署任何中心服务端。

---

## 5. 分布式可靠性与 SQLite WAL 状态机

### 5.1 标识符边界（绝不混用）
- `machine_id`：机器物理/Profile 级稳定身份（UUIDv7）。
- `session_id`：逻辑对话会话 ID（跨多次 Run 持续存在），映射到原生 `native_session_handle`。
- `run_id`：单次执行尝试 ID，绑定单调递增的 **`lease_epoch`**（每次认领/续租或重分配严格递增）。
- `stream_id` + `seq`：每次原生 Runtime 进程打开产生独立 `stream_id`，流内事件序号 `seq` 从 `1` 单调递增；原生 `resume` 重开进程产生新的 `stream_id` 并通过 `parent_stream_id` 串联，避免游标混淆。
- `command_id` / `input_id`：`command_id` 用于控制面指令幂等去重；`input_id` 代表一条逻辑用户输入，支持多次投递尝试的归因关联。

### 5.2 Lease Fencing 与认领丢响应恢复
1. **认领对账（`held_run_ids`）**：每次调用 `ClaimRuns` 或重连 `Attach` 时，`agentd` 上报本机当前真实持有的 `held_run_ids`（来自 SQLite `runs` 表）。若上一次认领在服务端已提交但网络丢响应，控制面可依据 `held_run_ids` 差异决定重派或立即释放。
2. **租约围栏（`lease_epoch`）**：`agentd` 每次 `HeartbeatRun`、`PushEvents`、`CompleteRun` 都携带 `(run_id, lease_epoch)`。控制面严格拒绝 `lease_epoch < current_lease_epoch` 的迟到写入，彻底杜绝脑裂双写。
3. **本地 SQLite WAL 持久化（`db/migrations/0001_init.sql`）**：
   - 事件写入流程：`Driver 产出 RecordEnvelope` → **双端脱敏** → 原子写入 SQLite `event_wal` → 异步按 `(stream_id, seq)` 批量上报 → 收到控制面返回的 `acked_seq` 后推进 `event_streams.acked_seq`。
   - 终态可靠队列：`terminal_outbox` 表持久化 Run 终态（含 `exit_classification`、`cleanup_confirmed` 与 `final_summary`），守护进程重启后自动继续重报，直到控制面确认或收到明确永久拒绝（409/410）后转入 `quarantined` 态。
   - **区分「Turn 结束」与「进程树回收完成」**：终态记录明确包含 `process_cleanup_state`（`CLEANUP_CONFIRMED` / `CLEANUP_TIMEOUT` / `CLEANUP_UNKNOWN`）。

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
