# agentd

> **开放、业务无关、纯原生 Go 单二进制的通用 AI Agent 执行守护进程、CLI 与多语言 SDK。**

`agentd` 将开发者本机或团队算力机上已有的各类编程与对话 Agent CLI（Codex、Claude Code、OpenCode 以及任意兼容 ACP 的运行时），通过一套开放、无损、可恢复的 Protobuf 契约暴露给任意控制面平台（如 DevForge、Spring Boot / Java 服务、TypeScript / Node 应用或本机脚本）。

## 核心特性

- **纯原生 Go 单二进制（`CGO_ENABLED=0`，零 Node.js 依赖）**：跨平台一键分发（macOS / Linux / Windows），内置 `kardianos/service` 系统自启管理。
- **5 大内置协议族（12 个内置 Runtime）+ 零代码与多语言外置插件扩展**：
  - 内置 `codex`（`app-server` JSON-RPC）、`claude`（`stream-json` 双向控制流）、`pi`（`--mode rpc`）、`cursor`（`cursor-agent stream-json`）与通用 `acp`（基于 Apache-2.0 `acp-go-sdk`，覆盖 OpenCode / Antigravity / Gemini / Qwen / Kimi / Grok / Devin / CodeBuddy）；
  - 通过 `~/.agentd/runtimes.d/*.yaml` **零代码声明式挂载**任意兼容 ACP 的新 CLI，通过 `~/.agentd/hooks.d/*.yaml` 挂载轻量 ProtoJSON stdio 生命周期钩子；
  - 通过 **`hashicorp/go-plugin`（gRPC）** 支持 Go / TypeScript / Python / Rust 编写三类进程外插件（`agentd-driver-*` 驱动、`agentd-workspace-*` 工作区沙箱、`agentd-hook-*` 生命周期钩子，统一 SHA-256 白名单强校验）。
- **无损单流与严格分布式可靠性**：
  - 采纳 OAR（Apache-2.0）无损单流 `RecordEnvelope`（控制帧与原生帧共用单调 `seq`）、诚实能力声明、`agentPath` 子代理归因与 `deliver(now|after_turn|when_idle|interrupt)` 投递原语；
  - 基于纯 Go **`modernc.org/sqlite`（WAL 模式）** 实现事件持久落盘、断线游标续传、终态可靠重报队列与幂等去重；
  - 支持 `lease_epoch` 租约围栏与 `held_run_ids` 认领丢失恢复。
- **协议开放与三语言一等 SDK**：
  - Protobuf + Buf + `protovalidate` 为唯一事实源；
  - 单端口 **`connect-go`** 原生兼顾 Connect（HTTP/1.1 + HTTP/2）、标准 **gRPC** 与 **gRPC-Web**；
  - 官方生成 **Go (`connect-go`)**、**Java (`grpc-java`)** 与 **TypeScript (`connect-es`)** 三套强类型 SDK。
- **三类融合拓扑与可插拔工作区/观测**：
  - **主动出站隧道模式**：接入远程唯一控制面（如 DevForge），宿主机零入站端口暴露，支持 Multi-Profile 物理隔离与跨端协同；
  - **纯本机直连模式（UDS / Named Pipe / Loopback + 高熵 Bearer Token）**：无需远程控制面，供本机编排壳、CLI、脚本或桌面应用直接驱动；
  - **本地直连 + 平台异步融合模式（`v0.5.0`）**：本机编排壳直连 `agentd` 零延迟工作，同时异步通过 SQLite WAL 上报脱敏记录流并接收平台能力与安全策略下发；
  - 内置 `localdir`、`gitworktree` 与 `docker` 可插拔工作区，支持默认关闭的 Profile 私有 OpenTelemetry（OTLP/HTTP）指标与链路订阅。

## 文档与工程规范索引

- [AGENTS.md](AGENTS.md)：协作宪法、10 条微内核工程红线（`internal/archtest` 强制守卫）与 5 套扩展 Playbooks
- [docs/ROADMAP.md](docs/ROADMAP.md)：`v0.1` → `v1.0` 演进路线图与明确 Non-Goals 边界
- [docs/CONVENTIONS.md](docs/CONVENTIONS.md)：成熟开源框架白名单、禁用依赖黑名单、Pre-1.0 版本管理与开发约定
- [docs/architecture.md](docs/architecture.md)：微内核分层拓扑、融合直连/异步同步、能力双轨注入、SQLite WAL 状态机与安全边界
- [docs/protocol-v1.md](docs/protocol-v1.md)：`proto/agentd/v1` 线协议规范（Machine Tunnel、Direct Client、Driver Plugin SPI、`RecordEnvelope` 与错误分类）
- [docs/driver-spec.md](docs/driver-spec.md)：5 大内置协议族、声明式 `runtimes.d/*.yaml` / `hooks.d/*.yaml` 清单、三类 `hashicorp/go-plugin` 多语言插件与并发影子 Worktree / Host MCP 感知规范
- [docs/operations.md](docs/operations.md)：Profile 部署、混合同步与协作、隔离验证和 Pre-1.0 发布运维

## 快速开发命令

```bash
make generate       # 使用 Buf + sqlc 从单一事实源生成 Go / Java / TS SDK 与 SQLite 访问层
make version-check  # 校验 VERSION (< 1.0.0 锁定) 与 Go / TS / Java 清单一致
make version-bump PART=patch|minor|dev|release # 自动升级 pre-1.0 版本并同步清单
make check-drift    # 零契约漂移检查
make test           # 运行 Go (-race) 单元测试、TS SDK 类型检查与 Java SDK 编译检查
make verify         # 全量门禁（lint-proto + version-check + check-drift + test）
make build          # 编译注入版本号与 commit 的静态单二进制 bin/agentd 与示例最小控制面
```

## 开源许可

本项目采用 [Apache License 2.0](LICENSE)。详见 [NOTICE](NOTICE)。
