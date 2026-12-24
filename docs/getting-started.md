# agentd 快速上手指南

本指南帮助你在 5 分钟内完成 `agentd` 的安装、本机启动、环境自检以及第一次 Agent 任务运行，并介绍进阶工作区隔离、模型网关与 Skill/MCP 注入用法。

---

## 1. 安装 `agentd`

### 方式 A：下载预编译二进制（推荐）

从仓库的 GitHub Releases 页面下载对应平台归档（`darwin/arm64`、`darwin/amd64`、`linux/amd64`、`linux/arm64`、`windows/amd64`），校验 `checksums.txt` 后将 `agentd` 放入 `PATH` 目录：

```bash
# macOS / Linux 校验示例
shasum -a 256 -c checksums.txt
```

### 方式 B：从源码构建

需要 Go 1.26+（全程 `CGO_ENABLED=0`，无需 C 编译器或 Node.js）：

```bash
make build
./bin/agentd version
```

编译产物位于 `bin/`：
- `bin/agentd`：主守护进程与 CLI 单二进制
- `bin/agentd-hook-secret-vault`：官方密钥库外置 Hook 插件
- `bin/minimal-control-plane`：本地参考控制面示例

---

## 2. 配置 Profile 与启动本机守护进程

`agentd` 采用 **Multi-Profile** 隔离模型，默认 Profile 名为 `default`，配置目录位于 `~/.agentd/profiles/<profile>/`。

可先运行一键初始化命令生成默认本机配置，或手动创建 `~/.agentd/profiles/default/config.yaml`（将路径替换为你的实际项目根目录）：

```bash
agentd init --mode local
```

```yaml
listen_addr: auto
local_auth: true
allowed_workspace_roots:
  - /absolute/path/to/your-projects
```

- `listen_addr: auto`：Unix/macOS 下使用 Profile 目录内的 Unix Domain Socket（`agentd.sock`），Windows 下使用 Named Pipe；也可设为 `127.0.0.1:17420` 方便跨语言 TCP SDK 直连。
- `local_auth: true`：自动生成 32 字节高熵本机 Bearer Token（`daemon.token`，权限 `0600`），本机 CLI 会自动读取该凭据。

在前台启动纯本机模式守护进程：

```bash
agentd daemon run --local
```

同一个 Profile 数据目录只允许一个守护进程。可在另一个终端执行 `agentd daemon status` 查看状态。

> 如需作为系统后台服务常驻运行，请执行 `agentd daemon install`（支持 macOS `launchd`、Linux `systemd` 与 Windows Service），详见 [运维手册 §6](operations.md#system-services)。

---

## 3. 自检环境与发现已安装的 Runtime

在另一个终端中运行：

```bash
# 一键检查守护进程、Profile 路径、权限、插件与已安装的 Runtime
agentd doctor
agentd diag

# 列出所有内置、YAML 声明与插件 Runtime（默认 local 级零联网探测）
agentd runtime list --level local

# 如需同时检查账号登录态或模型目录（可能触发 CLI 认证/目录检查）
agentd runtime list --level account
agentd runtime list --level models

# 查看某个 Runtime 的原生 Skills、命令、MCP 服务与工具清单（仅传受信任目录）
agentd runtime inventory codex --workdir "$PWD"
```

如果你有自定义的 ACP 兼容 CLI，无需写 Go 代码，直接按 [examples/runtimes.d/README.md](../examples/runtimes.d/README.md) 在 `~/.agentd/runtimes.d/` 下放置 YAML 清单即可。

---

## 4. 运行第一个任务与多轮交互

### 单次运行并自动流式观察

```bash
agentd run --runtime codex --workdir "$PWD" "分析当前仓库的模块划分并列出核心入口。"
```

命令会打印 `run_id` 与 `session_id`，并在终端实时渲染事件流。你也可以在另一个终端中对正在执行的 Run 进行控制：

```bash
agentd watch "$run_id"                         # 从 WAL 游标实时跟读事件流
agentd steer "$run_id" "只关注 internal/ 目录"  # 立即向活跃 Turn 插话（或排队）
agentd compact "$run_id" --instructions "保留核心结论"          # 触发原生上下文压缩
agentd abort "$run_id"                         # 中止当前 Turn
agentd cancel "$run_id" --complete-if-idle     # 空闲时以成功态收口 Run
```

### 交互式终端对话

```bash
agentd chat --runtime codex --workdir "$PWD"
```

输入 `/help` 查看会话命令。`/quit` 或 `/exit` 会退出会话并结束任务。使用 `/detach` 可以退出并保留后台任务，随后用 `agentd watch <run_id>` 继续查看。启动时加上 `--keep-alive`，退出或输入结束时也会保留任务。

用 `agentd --lang zh --help` 或 `agentd --lang en --help` 切换显示语言。可设置 `AGENTD_LANG=zh` 让各命令默认使用中文，或用 `--lang auto` 跟随系统区域设置。终端颜色可用 `--color auto|always|never` 控制，`NO_COLOR=1` 禁用 ANSI，`CLICOLOR_FORCE=1` 可为符合条件的终端启用 ANSI。

---

## 5. 常用进阶场景

### 5.1 使用 Git Worktree 隔离并行修改

避免多个 Agent 同时修改主工作目录，并支持三方合并冲突预检：

```bash
# 为当前 Git 仓库创建独立 linked worktree，保留工作区供后续查看和合并
agentd run --runtime codex --local-worktree --workdir "$PWD" \
  --worktree-cleanup keep --close-after-turn \
  "为 internal/config 补充单元测试。"

# 查看 Run 的完整改动（含未提交更改）
agentd diff "$run_id" --patch

# 预检两个并行 Run 的三方合并是否存在冲突
agentd merge-check "$run_a" "$run_b"
```

只需要首轮结果时，可用 `--worktree-cleanup on_success --close-after-turn` 在成功关闭后自动清理工作区。非 Git 目录也可通过 `--local-worktree --shadow-git` 使用目录外影子 Git 快照，绝不在原目录生成 `.git`。

### 5.2 使用 Docker 容器内沙箱

`WORKSPACE_MODE_DOCKER` 在非 root 隔离容器内直接运行已适配的 Runtime CLI（`codex`、`claude`、`dsh-native`、`pi`、`acp`），挂载当前工作目录与隔离会话目录；网络默认遵循 Profile 的 `sandbox.default_network`（缺省 `bridge`），也可按需指定 `--docker-network none` 或自定义网络。完整多用户隔离与团队共享目录配置见[容器内隔离执行规格](sandbox-execution.md)与[运维与隔离验证](operations.md)。

```bash
agentd run --runtime codex \
  --docker-image my-registry/agentd-runtime-codex:latest \
  --docker-network bridge \
  "运行测试并总结失败原因。"
```

### 5.3 按 Run 指定模型网关、Skill 与 MCP

使用 `--provider-api-key-secret` 前，需为守护进程启用 [Secret Vault Hook](../cmd/agentd-hook-secret-vault/README.md)，并授权目标 Runtime 使用该别名。

无需改写宿主机原有 CLI 登录态，`agentd` 会在每 Run 隔离临时目录或进程环境中注入配置（Pi / OpenCode 通过环境变量引用凭据，零明文密钥落盘），并在会话结束后自动清理；除了 `--provider-api-key-env`，也可使用 `--provider-api-key-secret <alias>` 直接从 Profile 密钥库解析：

```bash
agentd run --runtime codex --workdir "$PWD" \
  --model my-model \
  --provider-id custom \
  --provider-base-url https://gateway.example.com/v1 \
  --provider-wire-api openai_responses \
  --provider-api-key-env MY_GATEWAY_KEY \
  --skill ./skills/review \
  --mcp 'docs=https://mcp.example.com/docs' \
  "按 review Skill 检查当前改动。"
```

### 5.4 连接控制面或使用多语言 SDK

- **体验参考控制面**：运行 `bin/minimal-control-plane` 并启动 `AGENTD_CONTROL_PLANE_ENDPOINT=http://127.0.0.1:17430 bin/agentd daemon run`，详见 [examples/minimal-control-plane/README.md](../examples/minimal-control-plane/README.md)。
- **轻量心跳入网**：只需上报节点在线状态与运行时清单时，可使用独立 Profile 执行 `agentd connect <url> --profile inventory --heartbeat-only --enroll-token "<once>"`，详见 [接入模式与一键入网](integration-modes.md)。
- **桌面宿主与多语言 SDK 接入**：Go 桌面应用优先查看 [本机会话 SDK `sdk/go/local`](../sdk/go/local/README.md)；Go 轮询控制面查看 [`sdk/go/cpkit`](../sdk/go/cpkit/README.md)；跨语言接入见 [多语言 SDK 与控制面接入指南](sdk-guide.md)。

---

## 下一步阅读

- [CLI 命令参考](cli-reference.md)：查询全部子命令与标志（含 `init`、`diag`、`run inspect`、`runtime inventory`、`effort`、`workspace-push`）
- [Profile 配置参考](configuration.md)：了解 `config.yaml` 全部配置项与 `AGENTD_*` 环境变量
- [运维与隔离验证手册](operations.md)：生产部署、混合同步、快照回退、Secret Vault、插件热重载与回环验证
- [系统架构规格](architecture.md) · [协议规格](protocol-v1.md) · [宿主交互与审批恢复](host-interactions.md) · [模型目录探测](model-catalog.md)
- [Runtime Driver 规范](driver-spec.md) · [Runtime 兼容性矩阵](runtime-compatibility.md)（12 个内置协议族 / 20 个内置运行时）
