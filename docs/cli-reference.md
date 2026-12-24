# agentd CLI 命令参考

本文档对应当前源码中的 `agentd`。安装包支持的命令和参数请通过 `agentd <command> --help` 查看。

---

## 全局标志（Persistent Flags）

| 标志 | 默认值 | 说明 |
|---|---|---|
| `--profile <name>` | `default` | 指定隔离的 Profile 名称（独立配置、SQLite、socket 与凭据空间） |
| `--config <path>` | Profile 内 `config.yaml` | 显式加载已存在的配置文件 |
| `--addr <endpoint>` | `AGENTD_ENDPOINT` 或 Profile 配置 | 守护进程地址（支持 `host:port`、`http(s)://`、`unix://`、`npipe://` 或 `auto`） |
| `--token <token>` | `AGENTD_LOCAL_TOKEN` / `AGENTD_RUN_TOKEN` / `daemon.token` | 本机 API 鉴权 Bearer Token，仅自动读取与目标端点匹配的 Profile 令牌 |
| `--json` | `false` | 以机器可读的 JSON 格式输出结果 |
| `--lang auto\|zh\|en` | `auto` | 设置人类可读输出、帮助和错误提示的语言 |
| `--color auto\|always\|never` | `auto` | 控制终端的 ANSI 颜色 |

显式指定 `--lang` 时优先于 `AGENTD_LANG`。选择 `auto` 时，依次读取 `LC_ALL`、`LC_MESSAGES`、`LANG` 中首个非空值。以 `zh` 开头时使用中文，其余使用英文。

可用 `--color` 指定颜色模式（`auto` / `always` / `never`）。省略该标志时，非空 `NO_COLOR` 选择 `never`，否则非空且非 `0` 的 `CLICOLOR_FORCE` 选择 `always`。`--json` 始终禁用 ANSI 且保留原有键名和枚举值；`auto` 模式下非 TTY 重定向流、`NO_COLOR` 与 `TERM=dumb` 自动禁用 ANSI，`--color always` 可用于 `less -R` 等支持色彩的管道查看。

---

## 1. 守护进程与服务管理

| 命令 | 说明 |
|---|---|
| `agentd daemon run [--local] [--listen <addr>] [--local-auth] [--workspace-grants] [--wait-for-lock <duration>]` | 前台运行 `agentd` 守护进程。同一 Profile 数据目录只允许一个守护进程。`--local` 禁用出站隧道；`--workspace-grants` 为个人本机服务开启动态目录授权；`--wait-for-lock` 等待排空中的旧实例释放锁 |
| `agentd daemon install` | 注册当前 Profile 为 OS 后台服务（macOS `launchd` / Linux `systemd` / Windows Service） |
| `agentd daemon uninstall` | 卸载当前 Profile 的 OS 后台服务 |
| `agentd daemon status` | 同时查询 OS 服务状态与本机 API 连通性、版本、活跃 Run 数与隧道状态 |
| `agentd daemon logs [-n 100] [-f]` | 查看或实时追踪 Profile 私有轮转日志（默认 `<data_dir>/logs/agentd.log`，10 MiB 轮转） |

---

使用 `daemon run --listen` 临时覆盖监听地址时，请让客户端 Profile 配置与监听地址一致，或同时传入 `--addr` 和 `--token`。

## 2. 环境诊断、配置与 Runtime 发现

| 命令 | 说明 |
|---|---|
| `agentd init --mode local\|control-plane [--endpoint <url>]` | 按场景初始化当前 Profile 配置（本机直连或连接控制面） |
| `agentd version` | 打印版本与构建 commit（支持 `--json`） |
| `agentd doctor [--deep] [--explain-config]` | 一键自检 Profile 配置、目录权限、守护进程连通性、插件状态与已安装 Runtime（`--deep` 检查账号；`--explain-config` 列出配置来源；失败项返回非零退出码） |
| `agentd diag [run_id]` | 不带参数时检查 Profile 健康、控制面连接、Bundle 来源与 Tier-1 Runtime；传入 `run_id` 时输出已脱敏的 Run 诊断（兼容入口） |
| `agentd profile show` | 打印解析合并后的当前 Profile 完整配置（JSON） |
| `agentd runtime list [--level local\|account\|models]` | 探测并列出所有内置、`runtimes.d/*.yaml` 与插件 Runtime 及其能力、认证与模型目录状态 |
| `agentd runtime inventory <runtime> [--workdir <dir>]` | 独立检查原生 `skills`、`commands`、`mcp_servers` 与 `tools` 清单（每类最多 512 项；仅传受信任目录） |
| `agentd status [run_id]` | 不带参数时查看守护进程状态；传入 `run_id` 时查看该 Run 的详情、`activity`、工作区摘要、应用 Skill 与恢复交接信息 |
| `agentd run inspect <run_id>` | 查看 Run 状态、未决交互、生效策略与近期关键事件摘要 |
| `agentd capabilities` | 查看当前 Profile 合并后的有效能力、同步/派单策略与平台能力包版本 |

---

## 3. 任务执行与会话控制

| 命令 | 说明 |
|---|---|
| `agentd run [flags] <prompt>` | 发起新 Run（常用标志：`--runtime`、`--model`、`--effort`、`--approval auto\|ask\|auto_safe\|unattended`、`--user-questions`、`--warm-idle-seconds`、`--workdir`、Worktree/Docker/Plugin 工作区、`--worktree-path`/`--reuse-worktree`/`--detach-head`/`--worktree-cleanup`、`--repo-credentials-ref`、`--snapshot-before-cleanup`/`--restore-snapshot`、`--provider-*`、`--skill`/`--skill-bundle`、`--mcp`、`--secret`/`--auto-vault-secrets`、`--idle-timeout`/`--tool-idle-timeout`/`--interaction-timeout`、`--output-schema`/`--strict-output-schema`、`--close-after-turn`、`--sync-mode`） |
| `agentd chat --runtime <runtime> [--keep-alive]` | 启动多轮会话。用 `/help` 查看会话命令，`/detach` 退出并保留后台任务。`--keep-alive` 在聊天退出时保留任务 |
| `agentd watch <run_id> [--after-seq <n>] [--follow=false] [--reveal-secrets]` | 从 SQLite WAL 游标持续流式观看或回放 Run 事件（`--reveal-secrets` 仅在受信本地终端显式还原 Vault 占位符） |
| `agentd steer <run_id> <message> [--mode now\|after_turn\|when_idle\|interrupt]` | 向活跃或排队中的 Run 投递输入（支持投递模式与 `--auto-vault-secrets`） |
| `agentd effort <run_id> <level>` | 在空闲长期会话上在线修改推理档位并回读确认（`effective_reasoning_effort`） |
| `agentd abort <run_id>` | 中止当前正在执行的 Turn（保持会话可继续交互） |
| `agentd cancel <run_id> [--complete-if-idle] [--force]` | 结束整个 Run；`--complete-if-idle` 在空闲时保留成功终态，`--force` 强制回收进程树 |
| `agentd compact <run_id> [--instructions <text>]` | 触发底层 Runtime 原生上下文压缩 |
| `agentd withdraw <run_id> <input_id>` | 撤回尚未进入执行的排队输入 |
| `agentd answer <run_id> <request_id>` | 应答 Agent 发出的用户提问或受控审批请求 |
| `agentd fork <source_run_id> [--anchor <fork_anchor>] [prompt]` | 基于已有 Run 的原生会话句柄或指定根轮次 `fork_anchor` 派生独立会话。从本地 worktree 派生时，需保留源工作区或显式指定 `--workdir` |
| `agentd sessions --runtime <runtime> [--workdir <dir>] [--limit 20] [--cursor <c>]` | 分页发现底层 Runtime 的历史原生会话列表 |
| `agentd runs [--origin local\|control_plane] [--limit 20]` | 分页列出本机全部活跃与历史 Run |

---

`--watch=false` 会在提交后立即返回，后续需自行管理会话。`--close-after-turn` 需要提示词或附件来触发首轮，并持续观察首轮结果，因此不能与 `--watch=false` 同时使用。

**Docker 容器内沙箱。** `--docker-image` 选择容器镜像（须包含目标 Runtime CLI；若 Profile 已配置 `sandbox.default_image` 也可省略并直接传入沙箱标志），`--docker-workdir` 设置宿主工作目录在容器内的挂载路径（默认 `/workspace`），`--docker-network` 设置容器网络（默认取 Profile `sandbox.default_network`，缺省为 `bridge`，支持自定义网络或 `none`）。支持配套沙箱参数：`--sandbox-scope <id>`（按隔离域持久化会话目录以支持跨容器冷恢复）、`--extra-mount <host>:<container>[:ro|rw]`（可重复，挂载团队共享目录）、`--sandbox-runtime <runc|runsc|kata>`、`--sandbox-lifecycle <per_run|per_session>`、`--sandbox-idle-ttl <秒>`、`--sandbox-memory-mb`、`--sandbox-cpus`、`--sandbox-pids`、`--sandbox-writable-rootfs` 与 `--force-new-container`。已适配驱动（`codex`、`claude`、`dsh-native`、`pi`、`acp`）直接在非 root 容器内执行，未适配驱动 fail-closed 拒绝。完整配置见[容器内隔离执行规格](sandbox-execution.md)与[运维与隔离验证](operations.md)。

`agentd sessions` 读取驱动可发现的原生会话。Codex 与 Pi 支持分页，Antigravity 按传入的 `--workdir` 过滤。查询指定项目的 Gemini 历史时，使用 `--workdir` 指明项目目录。Claude 驱动当前未接入原生列表。本机和远程 Run 记录可通过 `agentd runs` 查看。ACP 的 `agentd withdraw` 适用于尚在 agentd 队列中的输入。CLI 与驱动范围见[兼容性矩阵](runtime-compatibility.md)。

`--secret` 和 `--provider-api-key-secret` 通过 [Secret Vault Hook](../cmd/agentd-hook-secret-vault/README.md) 注入凭据。使用这些标志前，需为守护进程启用该 Hook。

## 4. 并发工作区、合并与同伴感知

| 命令 | 说明 |
|---|---|
| `agentd diff <run_id> [--patch]` | 查看工作区未提交改动的摘要，使用 `--patch` 查看脱敏补丁 |
| `agentd merge-check <run_id...> [--base <ref>]` | 基于 `git merge-tree` 无副作用预检多个并行 Run 的三方合并冲突并输出 `merged_tree_sha` |
| `agentd merge-apply <run_id...> --expected-tree <sha>` | 将预检通过的合并树写回 Shadow Git 原目录，或受检写回新建的本机托管 Git 工作树源目录（校验共享基线、分支与 HEAD 未移动、工作区与索引干净及目录授权，保留权限与回滚日志，不暂存、不提交、不移动引用）。外部复用、远端克隆与恢复快照仍使用常规 Git 合并 |
| `agentd siblings --run-id <run_id>` | 列出同一 `workspace_group` 下的同伴 Run |
| `agentd run --runtime <runtime> --repo-url <url> --repo-credentials-ref vault:reader <prompt>` | 准备私有工作区。凭据必须授权该仓库的读取操作。 |
| `agentd workspace-push <run_id> --expected-head-sha <sha> --target-ref refs/heads/review/example --repo-credentials-ref vault:publisher` | 限已认证的本机操作员，推送成功任务中保留的指定提交。远端 SHA 核对一致后返回成功。若结果未确认，请先检查远端分支。 |
| `agentd workspace-cleanup <run_id> [--snapshot] [--delete-branch] [--force]` | 显式清理已终止的托管工作区（可选清理前存档快照或删除托管分支；绝不误删外部自管目录） |
| `agentd workspace-restore <snapshot_id> --to <path>` | 从本地快照或预签名 URL（强制 SHA-256 校验）无损还原工作区到获准目录 |

---

## 5. 托管存储、快照与磁盘回收

| 命令 | 说明 |
|---|---|
| `agentd storage list [--status orphan] [--include-cleaned]` | 结合 SQLite 台账与磁盘实测盘点全部托管工作区、临时目录、快照与孤儿制品。也可用别名 `storage inventory`。 |
| `agentd storage snapshots [--run <run_id>]` | 列出已存档的工作区快照及摘要元数据 |
| `agentd storage snapshot <run_id> [--out <file.tar.gz> \| --upload-url <url>]` | 保存工作区快照。`--out` 直接导出归档且不保留快照记录，`--upload-url` 上传到预签名 URL |
| `agentd storage export <snapshot_id> --out <file.tar.gz>` | 流式导出已有快照为 `.tar.gz`（完成后校验 SHA-256） |
| `agentd storage import <file.tar.gz>` | 分块导入外部 `.tar.gz` 快照到当前 Profile 存储 |
| `agentd gc [--older-than 168h] [--prune-worktrees] [--dry-run]` | 受控回收过期终态记录、孤立托管 Worktree、bare-repo 缓存、Skill 缓存与孤儿快照 |

---

## 6. 混合同步与跨端协作

### 控制面绑定

| 命令 | 说明 |
|---|---|
| `agentd connect <control-plane-url> (--enroll-token <token> 或 --machine-token <token>)` | 为当前 Profile 建立控制面绑定，保存非密配置及机器身份，令牌存入系统凭据存储或权限为 `0600` 的本地凭据文件。 |
| `agentd disconnect [--keep-config]` | 删除当前 Profile 保存的机器令牌，默认同时清除配置文件中的控制面地址。使用 `--keep-config` 时保留地址。 |

`--enroll-token` 调用 `EnrollMachine` 交换一次性令牌。控制面返回的地址留空时沿用已校验的命令行地址，合法的非空地址覆盖命令行地址，非法的非空地址会使入网失败。`--machine-token` 默认调用 `RegisterMachine` 校验已有机器凭据，可附加 `--skip-verify` 离线保存。

`connect` 还支持 `--name`、可重复的 `--label key=value` 和以下选项。

| 标志 | 可用值或行为 |
|---|---|
| `--trust-tier` | `personal`、`shared_isolated` |
| `--local-sync` | `off`、`metadata_usage`、`full_redacted` |
| `--heartbeat-only` | 仅注册、心跳及双方支持的能力包同步，要求控制面确认，禁止跳过验证 |
| `--remote-dispatch` | `disabled`、`isolated_only`、`allow_all` |
| `--probe-level` | `none`、`local`、`account`、`models`。首次入网且配置文件尚未指定时保存为 `models`。 |
| `--install-service` | 安装并启动系统后台服务，或重启已有服务以加载新绑定。 |

显式同步和派单选项优先于控制面的建议。已有守护进程需重启以加载绑定变更。服务端吊销机器令牌由控制面处理。用法示例见[接入模式与一键入网](integration-modes.md)。

### 本地协作与事件

| 命令 | 说明 |
|---|---|
| `agentd share <run_id> [--off]` | 显式切换本机 Run 的跨端协作状态（`LOCAL_ONLY` <-> `SHARED`，开启协作需 `full_redacted` 同步） |
| `agentd events` | 订阅守护进程级实时事件流（Run 生命周期、能力包更新、协作切换、插件重载与隧道状态） |

---

## 7. 插件全生命周期运维

| 命令 | 说明 |
|---|---|
| `agentd plugin list` | 离线列出已发现的三类外置插件（`driver` / `workspace` / `hook`）及其白名单与启用状态（零子进程副作用） |
| `agentd plugin inspect <name> [--live]` | 查看插件详细清单、SHA-256 与选项定义；`--live` 查询在线守护进程中的活跃代际与引用计数 |
| `agentd plugin verify` | 离线核验插件二进制 SHA-256 与 `plugin_sha256_allowlist` 匹配状态 |
| `agentd plugin install <source-path> [--manifest <yaml>] [--sha256 <hex>] [--enable]` | 离线原子安装或升级插件（默认禁用且不自动修改白名单，保留旧版本供回滚） |
| `agentd plugin rollback <name>` | 校验归档摘要并原子回滚至上一安装版本 |
| `agentd plugin enable <name>` / `disable <name>` | 在当前 Profile 中启用或停用插件 |
| `agentd plugin remove <name> [--purge]` | 移除插件安装（`--purge` 一并清理版本归档） |
| `agentd plugin options list\|set\|unset <name>` | 查看、设置或清除插件类型化选项（`secret: true` 选项独占写入 Profile 凭据库） |
| `agentd plugin reload [name] [--drain-timeout 30s]` | 触发 Stage-then-Swap 按插件引用计数排空热重载 |

---

## 8. Profile 密钥库（Secret Vault）

| 命令 | 说明 |
|---|---|
| `agentd secret set <alias> [--env <VAR>] [--allow-runtime <rt>] [--allow-host <host>] (--value-stdin \| --value-file <path>)` | 录入密钥并配置 Runtime/Host 授权规则与标签（拒绝系统保留危险环境变量） |
| `agentd secret list` | 列出密钥别名、环境变量名、授权范围、版本与加盐指纹（永不输出明文） |
| `agentd secret inspect <alias>` | 查看单条密钥的完整元数据 |
| `agentd secret rotate <alias> (--value-stdin \| --value-file <path>)` | 原子轮换密钥值并递增版本号 |
| `agentd secret reveal <alias>` | 仅在受信本地终端显式输出密钥原文 |
| `agentd secret rm <alias>` | 删除本机密钥副本 |
| `agentd secret tokenize` | 将输入文本中的已知密钥或常见凭据替换为 `{{agentd:secret:<alias>}}` 占位符 |
| `agentd secret export-magpie [--include-values] [--out <file>]` | 导出占位符与域名规则供本机网关联动 |

## 诊断与热会话

```bash
agentd --profile local diag <run_id>
agentd --profile local diag <run_id> --json
agentd --profile local run --runtime codex --workdir . --session-id <session_id>   --close-after-turn --warm-idle-seconds 30 --approval auto_safe "检查当前目录"
```

`diag` 通过本机守护进程读取已有 Run 和 WAL。输出包含状态、清理、失败码、已脱敏的失败与告警摘要、能力和结构化恢复交接事实。事件扫描限于开头 64 条与最近 128 条，摘要最多 24 项。它省略原生帧、提示词、工具参数和结果、对话摘录及凭据。

后续 Run 使用新的 `--run-id`，保持 `--session-id`，并将上轮 `agentd status <run_id> --json` 的 `native_session_handle` 传给 `--resume`。`--warm-idle-seconds` 默认为 0，取值 0–600。指定正值时，CLI 等待守护进程写入本轮终态。

## 初始化与诊断

- `agentd init --mode local` 创建本机 Profile 配置。`agentd init --mode control-plane --endpoint URL` 配置远端连接，再通过 `agentd connect` 完成入网或使用预发的机器凭据。
- `agentd diag` 检查当前 Profile、控制面连接、Bundle 锁定来源、临时目录可写性和 Tier-1 Runtime。
- `agentd run inspect <run-id>` 显示状态、未决请求、生效策略与近期关键事件。`agentd diag <run-id>` 保留为兼容入口。

## 开发版原生运行时操作

以下命令连接本机守护进程。未指定工作目录时，清单使用临时空目录。原生探测可能启动运行时、工作区插件和本地 MCP 服务，只向 `--workdir` 传入受信任的目录。

```bash
agentd --json runtime inventory codex --workdir .
agentd --json runtime inventory opencode
agentd --json watch "$RUN_ID" --follow=false
agentd fork "$RUN_ID" --anchor "$FORK_ANCHOR" "Try another approach"
agentd effort "$PI_RUN_ID" high
```

清单每类最多返回 512 个条目。不支持与空清单分别表示。选择成功根轮次的 TURN_ENDED.fork_anchor，CLI 提交前先向源运行时确认能力。分叉复制对话边界，不能还原磁盘历史；需要旧文件时请单独使用工作区快照。effort 仅适用于空闲的长期会话，回读结果见 effective_reasoning_effort。
