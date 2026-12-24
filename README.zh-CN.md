<p align="center">
  <img src="docs/assets/brand/agentd-mark.png" width="108" height="108" alt="agentd 标识">
</p>

<h1 align="center">agentd</h1>

<p align="center"><strong>用一套 API 运行不同的 Agent CLI，跟踪并回放任务。</strong></p>

<p align="center">
  <a href="https://github.com/ccsert/agentd/actions/workflows/ci.yml"><img src="https://github.com/ccsert/agentd/actions/workflows/ci.yml/badge.svg?branch=main" alt="主分支 CI"></a>
  <a href="https://github.com/ccsert/agentd/releases/latest"><img src="https://img.shields.io/github/v/release/ccsert/agentd?label=release" alt="最新发布版本"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache%202.0-blue" alt="Apache-2.0 许可"></a>
</p>

<p align="center">
  <a href="https://ccsert.github.io/agentd/">中文文档</a> ·
  <a href="https://github.com/ccsert/agentd/releases/latest">下载安装</a> ·
  <a href="docs/runtime-compatibility.md">兼容性</a> ·
  <a href="README.md">English</a>
</p>

`agentd` 是部署在开发者电脑或算力节点上的纯 Go 守护进程与 CLI。它启动机器上已安装的 Codex、Claude Code、Pi、OpenCode 等 Agent CLI，管理工作区与会话，并向本机应用和远程控制面提供统一的 Protobuf API。Agent CLI 使用自身账号或单次任务下发的配置连接模型服务。

## 快速上手

1. [下载最新发布包](https://github.com/ccsert/agentd/releases/latest)，选择 macOS、Linux 或 Windows 对应的归档。对照 `checksums.txt` 校验后，将 `agentd` 加入 `PATH`。[安装与源码编译](docs/getting-started.md)
2. 安装并登录要使用的 Agent CLI。可运行 `agentd init --mode local` 生成默认配置，或在[本机 Profile 配置](docs/configuration.md)中设置允许访问的工作区根目录，然后在一个终端启动守护进程。

   ```bash
   agentd daemon run --local
   ```

3. 在另一个终端进入允许范围内的 Git 仓库。先查看已安装的 Runtime，再运行任务。以下示例使用 Codex 为任务创建独立的 Git Worktree。

   ```bash
   agentd runtime list --level local
   agentd run --runtime codex --local-worktree --workdir "$PWD" \
     --close-after-turn "总结这个仓库的目录结构。"
   ```

用 `agentd watch <run_id> --follow=false` 回放任务记录，用 `agentd chat --runtime codex --workdir "$PWD"` 开始交互式会话，用 `agentd diag` / `agentd run inspect <run_id>` 执行脱敏诊断，或用 `agentd runtime inventory codex --workdir "$PWD"` 检查原生 Skills、命令、MCP 服务与工具清单。配置、清理与排错见[完整上手指南](docs/getting-started.md)。

## 可以用 agentd 做什么

| 场景 | agentd 提供的能力 |
| --- | --- |
| 本机运行 Agent | 单个静态二进制提供守护进程和 CLI，支持本机鉴权、桌面宿主动态目录授权（`--workspace-grants`）、空闲常驻会话容量释放与首轮前进程准备。 |
| 并行执行任务 | 支持本机目录、逐 Run 临时目录（`ephemeral`）、Git 链接/影子 Worktree 与非 root Docker 容器内隔离沙箱（`runc` / `runsc` / `kata`、`extra_mounts`、按隔离域跨容器冷恢复）；支持差异查看、三方合并预检、受检本地/影子回写与 `workspace-push` 远端验证。 |
| 记录与恢复任务 | 通过 SQLite WAL 保存有序事件流，支持强制凭据脱敏、游标回放、交互投影、`command_ack_outbox`、终态防误围栏与结构化恢复交接。 |
| 接入远程控制面 | 支持出站全功能隧道、本地优先混合同步与显式 `--heartbeat-only` 轻量心跳模式，并提供可嵌入的 `sdk/go/cpkit` 轮询控制面套件。 |
| 扩展执行节点 | 通过 YAML 注册 ACP Runtime，或用进程外 gRPC 插件扩展驱动、工作区与生命周期钩子，支持引用计数排空热重载。 |

## Runtime 兼容性

12 个内置协议族（共 20 个内置 Runtime ID）包括 **Codex app-server**、**Claude stream-json**、**Pi RPC**、**Cursor stream-json**、**DSH SDK**、**Kimi KAP**、**Qwen SDK**、**Bottega serve**、**Factory Droid**、**Muse MSP**、**Qoder daemon v2** 和 **ACP**。ACP 预设包括 OpenCode、Antigravity、Gemini CLI、Qwen Code、Kimi、Grok、DeepSeek Harness、Devin 和 CodeBuddy。

通过 `dsh-native`、`kimi-native` 和 `qwen-native` 显式选择原生协议。原来的 ACP 入口继续可用。Cursor 保留 print 入口，并可选用[外置 SDK 适配器](examples/cursor-sdk/README.md)。[兼容性矩阵](docs/runtime-compatibility.md)分别列出协议测试、真实 CLI 回环和真实推理证据。

## SDK 与接入

Go、TypeScript 和 Java SDK 共享 [`agentd.v1` Protobuf 契约](proto/agentd/v1)（**5 个服务 / 78 个 RPC**），守护进程支持 Connect、gRPC 和 gRPC-Web。

| 接入方式 | 参考入口 |
| --- | --- |
| Go | [高阶会话 SDK（`session`）](sdk/go/session) · [本机会话 SDK（`local`）](sdk/go/local/README.md) · [最小对话客户端](examples/go-local-chat/main.go) · [轮询控制面套件（`cpkit`）](sdk/go/cpkit/README.md) · [Responses 适配器（`responsebridge`）](sdk/go/responsebridge) · [生成的 RPC 类型](sdk/go/agentd/v1) · [最小控制面示例](examples/minimal-control-plane/README.md) |
| TypeScript | [TypeScript SDK（`@agentd/sdk`）](sdk/ts)（含 `runTurn`、`createSession`、`observeRun`、`diagnoseRun`、`SessionTree`） · [直连客户端示例](examples/ts-direct-client/README.md) |
| Java 17+ | [Java SDK](sdk/java)（含 `AgentSession`） · [直连客户端示例](examples/java-direct-client/README.md) |
| 插件 | [插件示例](examples/plugins/README.md) · [Secret Vault 钩子](cmd/agentd-hook-secret-vault/README.md) |

[SDK 指南](docs/sdk-guide.md) · [接入模式与机器入网](docs/integration-modes.md) · [生成的 RPC 契约参考](https://ccsert.github.io/agentd/protocol-reference)

## 项目资源

- **使用与运维** · [CLI 命令](docs/cli-reference.md)、[Profile 配置](docs/configuration.md)、[容器内隔离沙箱](docs/sandbox-execution.md)（[官方非 root 镜像模板](examples/sandbox-image/Dockerfile)）、[运维与隔离](docs/operations.md)。
- **设计与接入** · [系统架构](docs/architecture.md)、[协议规格](docs/protocol-v1.md)、[驱动与扩展](docs/driver-spec.md)。
- **项目进展** · [发布记录](https://github.com/ccsert/agentd/releases)、[变更日志](CHANGELOG.md)、[路线图与范围边界](docs/ROADMAP.md)。
- **参与贡献** · [贡献指南](CONTRIBUTING.md)、[提交 Issue](https://github.com/ccsert/agentd/issues/new/choose)、[私下报告安全问题](SECURITY.md)、[行为准则](CODE_OF_CONDUCT.md)。

## 开源许可

[Apache License 2.0](LICENSE) · [NOTICE](NOTICE)
