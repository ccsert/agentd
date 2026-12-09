# agentd

**开放、业务无关、纯原生 Go 单二进制的通用 AI Agent 执行守护进程、CLI 与多语言 SDK。**

[English](README.md) | 简体中文 | [中文文档站](https://ccsert.github.io/agentd/) | [English Docs](https://ccsert.github.io/agentd/en/)

`agentd` 将开发者本机或团队算力机上已有的各类编程与对话 Agent CLI（Codex、Claude Code、Pi、Cursor、OpenCode、Gemini CLI、Qwen Code 以及任意兼容 ACP 的运行时），通过一套开放、无损、可恢复的 Protobuf 契约（`agentd.v1`）暴露给任意控制面平台、本机编排壳或 Go / TypeScript / Java 应用。

## 核心特性

- **纯原生 Go 静态单二进制（`CGO_ENABLED=0`，零 Node.js / Python 运行时依赖）**：跨平台一键分发（macOS / Linux / Windows），内置 `kardianos/service` 系统后台服务管理（`launchd` / `systemd` / Windows Service）。
- **5 大内置协议族（13 个内置 Runtime）+ 零代码与多语言插件扩展**：
  - 内置 Clean-Room 驱动覆盖 `codex`、`claude`、`pi`、`cursor` 与通用 `acp`（基于 Apache-2.0 `acp-go-sdk`，覆盖 OpenCode / Antigravity / Gemini CLI / Qwen Code / Kimi / Grok / DeepSeek Harness / Devin / CodeBuddy）；
  - 通过 `~/.agentd/runtimes.d/*.yaml` **零代码声明式挂载**任意兼容 ACP 的新 CLI，通过 `~/.agentd/hooks.d/*.yaml` 挂载轻量 ProtoJSON stdio 生命周期钩子；
  - 通过 **`hashicorp/go-plugin`（gRPC）** 支持 Go / TypeScript / Python / Rust 编写三类进程外插件（`agentd-driver-*`、`agentd-workspace-*`、`agentd-hook-*`），统一 SHA-256 白名单 fail-closed 强校验并支持按插件排空热重载。
- **无损单流与严格分布式可靠性**：
  - 无损单流 `RecordEnvelope`（控制帧、语义帧与原生帧共用单调 `(stream_id, seq)`）、分级诚实能力探测、`agent_path` 子代理归因与 `deliver(now|after_turn|when_idle|interrupt)` 投递原语；
  - 基于纯 Go **`modernc.org/sqlite`（WAL 模式）** 实现事件持久落盘、断线游标续传、终态可靠重报队列、幂等去重、`lease_epoch` 租约围栏、停滞看门狗与结构化崩溃恢复交接（`RecoveryHandoff`）。
- **开放协议与三语言一等 SDK**：
  - `proto/agentd/v1` + Buf v2 为唯一事实源，由 36 组共享黄金 Wire 夹具在 Go / TypeScript / Java 三端持续校验；
  - 单端口 **`connect-go`** 同时原生支持 **Connect（HTTP/1.1 + HTTP/2）**、标准 **gRPC** 与 **gRPC-Web**。
- **三类融合拓扑、可插拔工作区与密钥安全体系**：
  - **纯本机直连模式**：UDS / Windows Named Pipe / 回环 TCP + 高熵本机 Bearer Token，零服务端部署；
  - **主动出站隧道模式**：宿主机主动出站连接任意控制面，零入站端口暴露，支持 Multi-Profile 物理隔离；
  - **本地直连 + 平台异步融合模式**：本机编排壳直连 `agentd` 零延迟工作，同时异步经 SQLite WAL 上报脱敏记录流并接收平台能力与策略护栏；
  - 内置 `localdir`、`gitworktree`（支持非 Git 目录影子 Worktree、三方 `merge-tree` 冲突预检与便携 `.tar.gz` 快照）与 `docker` 工作区；提供 Profile 级可复用密钥库（具名占位符 `{{agentd:secret:<name>}}`）与默认关闭的 OpenTelemetry（OTLP/HTTP）订阅器。

## 快速上手

### 1. 安装

- **GitHub Releases**：在 Releases 页面下载对应平台的静态二进制归档（`darwin` / `linux` / `windows`），并用 `checksums.txt` 校验 SHA-256。
- **从源码编译**（需要 Go 1.26+）：

```bash
make build
./bin/agentd version
```

`make build` 会在 `bin/` 下生成 `agentd`、官方密钥库插件 `agentd-hook-secret-vault` 以及参考控制面 `minimal-control-plane`。

### 2. 启动本机守护进程并运行第一个任务

```bash
# 终端 1：启动纯本机模式守护进程（默认开启 local_auth）
agentd daemon run --local
```

```bash
# 终端 2：一键自检环境与已安装的 Runtime
agentd doctor
agentd runtime list --level local

# 在允许的工作目录中发起一次任务
agentd run --runtime codex --workdir "$PWD" "梳理当前仓库的目录结构。"

# 或直接进入多轮交互式终端对话
agentd chat --runtime codex --workdir "$PWD"
```

完整入门流程请阅读 [快速上手指南](docs/getting-started.md)。

## 内置与扩展 Runtime 矩阵

| 协议族 | 通信方式 | 覆盖 Runtime | 核心能力 |
|---|---|---|---|
| **`acp`** | Agent Client Protocol（JSON-RPC 2.0 stdio，`acp-go-sdk`） | `opencode`、`antigravity`、`gemini`、`qwen`、`kimi`、`grok`、`devin`、`codebuddy` + 任意 `~/.agentd/runtimes.d/*.yaml` | 账号/模型探测、`session/fork`、`session/list`、多模态 `InputPart`、保留厂商扩展字段 |
| **`codex`** | Codex `app-server` JSON-RPC 2.0 stdio | `codex` | `thread/start` / `resume` / `fork` / `list`、`turn/steer`、`compact`、`nested` 子代理归因 |
| **`claude`** | Claude Code 双向 `stream-json` | `claude` | `--resume` / `--fork-session`、`steer`、`compact`、权限回调、`attributed` 归因 |
| **`pi`** | Pi Coding Agent `--mode rpc` | `pi` | 多轮保活会话、`steer` / `follow_up` / `abort` / `compact`、原生 `--skill` |
| **`cursor`** | Cursor Agent CLI `stream-json` | `cursor` | `--resume`、`--model`、增量文本与工具流、无损 `NativeFrame` |
| **外置插件** | `hashicorp/go-plugin`（本机 gRPC） | 任意 `agentd-driver-*`（Go / TS / Python / Rust） | SHA-256 白名单、健康检查、排空热重载、独立进程故障隔离 |

## 多语言 SDK 与示例

| 目标语言 | 目录 / 包名 | 传输层 | 示例 |
|---|---|---|---|
| **Go** | `sdk/go/agentd/v1`（`connect-go`） | Connect（HTTP/1.1 & HTTP/2）、gRPC | [`examples/minimal-control-plane`](examples/minimal-control-plane/README.md) |
| **TypeScript** | `sdk/ts`（`@agentd/sdk`） | `@connectrpc/connect` + `@bufbuild/protobuf` | [`examples/ts-direct-client`](examples/ts-direct-client/README.md) |
| **Java 17+** | `sdk/java`（`dev.agentd:agentd-sdk-java`） | `grpc-java`（HTTP/2） | [`examples/java-direct-client`](examples/java-direct-client/README.md) |
| **外置插件** | `proto/agentd/v1/*_plugin.proto` | `hashicorp/go-plugin`（gRPC） | [`examples/plugins`](examples/plugins/README.md) · [`cmd/agentd-hook-secret-vault`](cmd/agentd-hook-secret-vault/README.md) |

## 文档索引

访问[中文文档站](https://ccsert.github.io/agentd/)，或在仓库中浏览[中文文档首页](docs/index.md)。

### 入门与参考文档
- [快速上手指南](docs/getting-started.md)：安装、本地启动、首条任务、Worktree 隔离、自定义模型网关与 Skill/MCP
- [CLI 命令参考](docs/cli-reference.md)：全部 `agentd` 子命令、全局标志与常用示例
- [Profile 配置参考](docs/configuration.md)：`config.yaml` 全部配置项、默认值、`AGENTD_*` 环境变量与典型配置模板
- [多语言 SDK 与控制面接入指南](docs/sdk-guide.md)：Go / TypeScript / Java 直连与控制面接入指南
- [接入模式与一键注册方案](docs/integration-modes.md)：4 种典型接入拓扑、`EnrollMachine` / `agentd connect` 一键接入流程与多语言控制面实现清单
- [运维与隔离验证手册](docs/operations.md)：Multi-Profile 部署、混合同步、系统服务、GC/备份、快照回退、密钥库与 Pre-1.0 发布

### 架构与规格文档
- [系统架构规格](docs/architecture.md)：微内核分层、三类拓扑、SQLite WAL 状态机与安全边界
- [协议规格（`agentd.v1`）](docs/protocol-v1.md)：`ControlPlaneService`、`DaemonService`、插件 SPI、`RecordEnvelope` 与错误分类
- [Runtime Driver 与扩展规范](docs/driver-spec.md)：5 大内置协议族、声明式 YAML 清单与多语言外置插件 SPI
- [Protobuf RPC 契约参考](https://ccsert.github.io/agentd/protocol-reference)：由源文件生成的 RPC 索引与原始契约下载
- [演进路线图与 Non-Goals](docs/ROADMAP.md)：`v0.1` -> `v1.0` 里程碑与严守边界
- [工程规范](docs/CONVENTIONS.md) 与 [AGENTS.md](AGENTS.md)：框架白名单、微内核 AST 护栏（`internal/archtest`）与扩展 Playbooks
- [变更日志](CHANGELOG.md)：`v0.1.0` 至 `v0.18.1` 完整发布记录

## 开发与贡献

```bash
make generate       # 使用 Buf + sqlc 生成 Go / Java / TS SDK 与 SQLite 访问层
make version-check  # 校验 VERSION (< 1.0.0 锁定) 与 Go / TS / Java 清单一致
make check-drift    # 零契约漂移检查
make test           # 运行 Go (-race) 单测与架构守卫、TS SDK 检查与 Java 17 Maven 测试
make verify         # 全量门禁（lint-proto + version-check + check-drift + test）
make build          # 编译静态单二进制到 bin/
```

欢迎参与贡献！详见 [CONTRIBUTING.md](CONTRIBUTING.md)、[SECURITY.md](SECURITY.md) 与 [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md)。

## 开源许可

本项目采用 [Apache License 2.0](LICENSE)。详见 [NOTICE](NOTICE)。
