# agentd

> **开放、业务无关、纯原生 Go 单二进制的通用 AI Agent 执行守护进程、CLI 与多语言 SDK。**

`agentd` 将开发者本机或团队算力机上已有的各类编程与对话 Agent CLI（Codex、Claude Code、OpenCode 以及任意兼容 ACP 的运行时），通过一套开放、无损、可恢复的 Protobuf 契约暴露给任意控制面平台（如 DevForge、Spring Boot / Java 服务、TypeScript / Node 应用或本机脚本）。

## 核心特性

- **纯原生 Go 单二进制（`CGO_ENABLED=0`，零 Node.js 依赖）**：跨平台一键分发（macOS / Linux / Windows），内置 `kardianos/service` 系统自启管理。
- **3 大内置协议族 + 零代码开放扩展**：
  - 内置 `codex`（`app-server` JSON-RPC）、`claude`（`stream-json` 双向控制流）与通用 `acp`（基于 Apache-2.0 `acp-go-sdk`，直接覆盖 OpenCode / Antigravity / Kimi / Grok / Devin / CodeBuddy 等）；
  - 通过 `~/.agentd/runtimes.d/*.yaml` **零代码声明式挂载**任意兼容 ACP 的新 CLI；
  - 通过 **`hashicorp/go-plugin`（gRPC）** 支持 Go / TypeScript / Python / Rust 编写进程外 Driver 插件（按需挂载非标准 SDK，如 OAR Bridge / Cursor SDK）。
- **无损单流与严格分布式可靠性**：
  - 采纳 OAR（Apache-2.0）无损单流 `RecordEnvelope`（控制帧与原生帧共用单调 `seq`）、诚实能力声明、`agentPath` 子代理归因与 `deliver(now|after_turn|when_idle|interrupt)` 投递原语；
  - 基于纯 Go **`modernc.org/sqlite`（WAL 模式）** 实现事件持久落盘、断线游标续传、终态可靠重报队列与幂等去重；
  - 支持 `lease_epoch` 租约围栏与 `held_run_ids` 认领丢失恢复。
- **协议开放与三语言一等 SDK**：
  - Protobuf + Buf + `protovalidate` 为唯一事实源；
  - 单端口 **`connect-go`** 原生兼顾 Connect（HTTP/1.1 + HTTP/2）、标准 **gRPC** 与 **gRPC-Web**；
  - 官方生成 **Go (`connect-go`)**、**Java (`grpc-java`)** 与 **TypeScript (`connect-es`)** 三套强类型 SDK。
- **双拓扑运行**：
  - **主动出站隧道模式**：接入远程多租户控制面，宿主机零入站端口暴露，支持 Multi-Profile 物理隔离；
  - **本机直连模式（UDS / Loopback）**：无需任何远程控制面，供本机脚本、CI 或桌面应用直接驱动。

## 文档与工程规范索引

- [AGENTS.md](AGENTS.md)：协作宪法、10 条微内核工程红线（`internal/archtest` 强制守卫）与 5 套扩展 Playbooks
- [docs/ROADMAP.md](docs/ROADMAP.md)：`v0.1` → `v1.0` 演进路线图与明确 Non-Goals 边界
- [docs/CONVENTIONS.md](docs/CONVENTIONS.md)：成熟开源框架白名单、禁用依赖黑名单、Go / Protobuf / SQLite / Git 开发约定
- [docs/architecture.md](docs/architecture.md)：微内核分层拓扑、SQLite WAL 状态机、Multi-Profile、Worktree 与安全边界
- [docs/protocol-v1.md](docs/protocol-v1.md)：`proto/agentd/v1` 线协议规范（Machine Tunnel、Direct Client、Driver Plugin SPI、`RecordEnvelope` 与错误分类）
- [docs/driver-spec.md](docs/driver-spec.md)：3 大内置协议族、声明式 `runtimes.d/*.yaml` 清单与 `hashicorp/go-plugin` 多语言插件开发规范

## 快速开发命令

```bash
make generate      # 使用 Buf + sqlc 从单一事实源生成 Go / Java / TS SDK 与 SQLite 访问层
make check-drift   # 零契约漂移检查
make test          # 运行 Go (-race) 单元测试、TS SDK 类型检查与 Java SDK 编译检查
make verify        # 全量门禁（check-drift + buf lint + test）
make build         # 编译静态单二进制 bin/agentd 与示例最小控制面
```

## 开源许可

本项目采用 [Apache License 2.0](LICENSE)。详见 [NOTICE](NOTICE)。
