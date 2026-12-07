# agentd 演进路线图与边界（ROADMAP · `v0.1` → `v1.0`）

> 所有迭代必须严格遵循 [AGENTS.md](../AGENTS.md) 工程宪法与 [docs/CONVENTIONS.md](CONVENTIONS.md) 开发约定。

---

## 一、明确 Non-Goals（严禁越界塞入的功能）

为了保证 `agentd` 长期保持轻盈、开放、单二进制与零业务耦合，以下能力**永久不属于 `agentd` 仓库**：

1. **严禁塞入任何特定控制面业务逻辑**：不建 WorkItem / PR / Sprint / Release / 组织 RBAC / 项目权限模型（这些属于 DevForge 或其他外部控制面）。
2. **严禁内置 Node.js / Python 运行时**：核心二进制永远保持 `CGO_ENABLED=0` 纯原生 Go 单文件；纯 Node/Python SDK 驱动一律通过 `hashicorp/go-plugin` 作为可选外置插件接入。
3. **严禁引入外部服务端中间件**：不依赖 Redis、Kafka、RabbitMQ、PostgreSQL、Elasticsearch 或 etcd；本机持久化只用纯 Go SQLite WAL。
4. **严禁内置 Web 控制台或中心代理服务（`agent-hub`）**：多项目集成完全靠 `proto/agentd/v1` + Go/Java/TS 多语言 SDK 驱动，不额外引入中心中转进程。
5. **严禁伪造操作系统级租户沙箱**：明确 OS 用户 / 容器 / VM 是真实安全边界，不把 CLI 命令行参数包装成租户安全隔离承诺。

---

## 二、版本里程碑规划

| 版本 | 主题 | 状态 | 核心交付与验收标志 |
|---|---|---|---|
| **`v0.1.0`** | **Micro-Kernel Foundation & Multi-Language SDKs** | **已完成（基线）** | `proto/agentd/v1` 契约、Buf 本地离线生成 Go/TS SDK + Maven Java 17 `grpc-java` SDK、纯 `spi` + `core` 微内核、SQLite WAL (`sqlc`)、ACP 通用驱动、Host MCP Broker、`go-plugin` 插件加载器、Multi-Profile、最小参考控制面、`internal/archtest` 全量护栏 |
| **`v0.2.0`** | **Live Protocol Families & Durable Sync Loop** | **已完成** | 落地 Clean-Room `codex`（`app-server` JSON-RPC）与 `claude`（`stream-json` 双向控制）真实会话执行器；深化 OpenCode/ACP 驱动；落地 SQLite WAL → `ControlPlaneService` 后台增量游标推送与 `terminal_outbox` 重报协程；补齐 HTTP/2 `Attach` 双向流与 HTTP/1.1 降级自动切换；补齐 `agentd status/run/watch/steer/abort/withdraw/answer/chat` 本地直连命令；扩展 `minimal-control-plane` 并补齐 Go/TS/Java 三语言直连互通示例 |
| **`v0.3.0`** | **Chaos Acceptance & Windows/Linux Hardening** | **下一阶段** | 落地 7 项自动化混沌故障验收测试（认领丢响应、旧 `lease_epoch` 围栏拒绝、断网 30s WAL 续传、`SIGKILL` 崩溃恢复、Steer/Turn 竞态、子进程树回收、双 Profile 强隔离）；补齐 Windows Job Object 进程树回收与 UDS/Named Pipe 本地传输 |
| **`v0.4.0`** | **Pluggable Sandboxes & Polyglot Plugin Kit** | 规划中 | 新增 `internal/workspaces/docker` 容器工作区插件；发布官方 Go / TypeScript(Node) / Python 外置插件示例模板（含可选 `agentd-driver-oar` 桥接示例）；接入可选 OpenTelemetry 指标与链路导出订阅器 |
| **`v0.5.0`** | **Cross-Language Wire Conformance & Release Automation** | 规划中 | Go / Java / TypeScript 三语言共享黄金 wire fixtures 自动化互操作测试；启用 `buf breaking` 兼容门禁；GoReleaser 全平台静态发版 + Homebrew / Scoop + SBOM |
| **`v1.0.0`** | **GA 协议稳定版** | 远期 | `agentd.v1` 协议长期向后兼容承诺、生产级运维手册与跨平台长期回归矩阵 |

---

## 三、`v0.2.0` 交付清单（已全部完成）

- [x] **Codex Clean-Room Driver (`internal/runtimes/codex`)**：`codex app-server` stdio JSON-RPC 2.0 握手、`thread/start` / `thread/resume`、`turn/start`、`turn/steer`（带 `expectedTurnId`）、`turn/interrupt`、子线程 `nested` 归因与 `RecordEnvelope` 无损映射 + 假进程协议单测。
- [x] **Claude Code Clean-Room Driver (`internal/runtimes/claude`)**：`claude -p --output-format stream-json --input-format stream-json`、`--resume`、中途 `steer` 控制帧、`parent_tool_use_id` `attributed` 归因、权限/提问回调处理 + 假进程协议单测。
- [x] **OpenCode / ACP Driver 深化 (`internal/runtimes/acp`)**：补齐 OpenCode v2 子会话元数据提取与 `_session/steering` 能力探测、MCP Server 透传、真实假 ACP Server 端到端单测。
- [x] **Durable Uploader & Outbox Worker (`internal/transport`)**：后台按 `(stream_id, acked_seq)` 批量 `PushEvents` 并推进 `acked_seq`；后台消费 `terminal_outbox` 重报终态（409/410 转 `quarantined`）；支持 HTTP/2 `Attach` 优先、失败自动退避降级 HTTP/1.1 轮询。
- [x] **本地直连 CLI (`internal/cli`)**：补齐 `agentd status`、`agentd run`、`agentd watch`、`agentd steer`、`agentd abort`、`agentd withdraw`、`agentd answer`、`agentd chat` 命令，全部经 `sdk/go` 调用本机 `DaemonService`。
- [x] **第二控制面与三语言互通验证**：扩展 `examples/minimal-control-plane` 支持 HTTP/2 `Attach` + HTTP/1.1 降级、任务派发、实时事件查看与命令行 Steer；新增 `examples/ts-direct-client` 与 `examples/java-direct-client` 验证 Go / TypeScript / Java 三语言互通。
