# agentd 演进路线图与边界（ROADMAP · `v0.1` → `v1.0`）

> 所有迭代必须严格遵循 [AGENTS.md](../AGENTS.md) 工程宪法与 [docs/CONVENTIONS.md](CONVENTIONS.md) 开发约定。

---

模型目录按驱动独立更新，空闲节点重连时按需复查过期目录，沿用现有探测级别和并发限制。短时模型探测优先返回已确认的目录和默认选择。详情见 [分层探测](protocol-v1.md#31-分层探测probelevel)。

轻量直连由 Profile 显式启用。入网和每次注册都协商心跳模式，保留运行时探测和可选的能力包同步，任务编排仍由接入方负责。详见[机器入网](protocol-v1.md)。

本机 Git 仓库支持显式确认后将同源工作树的合并结果写回原工作区，校验分支、干净基线、目录权限和预检树，保留原索引与各路工作树。

宿主交互区分明确拒绝和超时。执行端可在不修改输入协议的情况下保留原生取消语义。

## 一、明确 Non-Goals（严禁越界塞入的功能）

为了保证 `agentd` 长期保持轻盈、开放、单二进制与零业务耦合，判断某项能力是否允许进入 `agentd`（尤其是 `internal/core`）的唯一准则是：**该能力是否必须由执行节点本地负责，才能保证执行过程的正确性、可恢复性与安全性**。

以下能力**永久不属于 `agentd` 仓库**：

1. **严禁塞入任何特定控制面业务逻辑**：不建 WorkItem / PR / Sprint / Release / 组织 RBAC / 项目权限模型 / 业务审批工作流（这些属于上层业务控制面）。
2. **严禁演变为全栈 Agent Framework**：不内置 Skills 市场、长期业务记忆（Long-Term Memory）、多 Agent 编排策略、任务规划与自动拆解引擎；`agentd` 仅提供执行级原语（进程生命周期、事件 WAL、工作区管理、执行级权限回调、Skills 挂载注入）。
3. **严禁内置 Node.js / Python 运行时**：核心二进制永远保持 `CGO_ENABLED=0` 纯原生 Go 单文件；纯 Node/Python SDK 驱动一律通过 `hashicorp/go-plugin` 作为可选外置插件接入。
4. **严禁引入外部服务端中间件**：不依赖 Redis、Kafka、RabbitMQ、PostgreSQL、Elasticsearch 或 etcd；本机持久化只用纯 Go SQLite WAL。
5. **严禁内置 Web 控制台或中心代理服务（`agent-hub`）**：多项目集成完全靠 `proto/agentd/v1` + Go/Java/TS 多语言 SDK 驱动，不额外引入中心中转进程；如需降低第三方控制面接入成本，可在独立 SDK 包或外部伴生仓库提供薄封装 Control Plane Kit，绝不塞入 `agentd` 守护进程。
6. **严禁伪造操作系统级租户沙箱**：明确 OS 用户 / 容器 / VM 是真实安全边界，不把 CLI 命令行参数包装成租户安全隔离承诺；更强多租户沙箱（如 gVisor、Kata Containers、Firecracker、独立 VM）一律通过外置 `WorkspacePluginService` 扩展，不内嵌进内核。

> **微内核边界冻结原则（自 `v0.18.x` 起）**：`internal/core` 已覆盖执行可靠性所需的完整原语闭环，原则上进入**功能范围冻结**。后续演进优先推进 [Runtime 兼容性矩阵](runtime-compatibility.md) 的跨 OS 实机验证、外置沙箱/驱动插件生态与独立控制面 SDK，严控核心包膨胀。

### `v0.22.0` 之后 `main` 分支增量进展

- `sdk/go/cpkit` 新增 `WithdrawInput`、`CompactSession` 交互控制辅助方法，补齐 `Machines`、`ListRuns`、`Machine.Online` 车队快照查询，完善心跳 `active_run_count` 与 `labels` 跟踪及防虚假唤醒保护。
- 补充 `cpkit` 撤回/压缩轮询与远端终态补丁预览隔离集成测试（`internal/transport/cpkit_commands_test.go`），以及 `gitworktree` 远端裸仓与 HTTP 非默认分支生命周期测试（`internal/workspaces/gitworktree/remote_test.go`）。
- 起草[容器内隔离执行与沙箱调度规格](sandbox-execution.md)（升级 `WORKSPACE_MODE_DOCKER` 为真正的容器内隔离执行并移除旧伴生模式、个人/团队多目录挂载、可插拔 `runc`/`runsc`/`kata`、五大主力驱动适配与主动预备/资源水位扩展）。

---

## 二、版本里程碑规划

| 版本 | 主题 | 状态 | 核心交付与验收标志 |
|---|---|---|---|
| **`v0.1.0`** | **Micro-Kernel Foundation & Multi-Language SDKs** | **已完成（基线）** | `proto/agentd/v1` 契约、Buf 本地离线生成 Go/TS SDK + Maven Java 17 `grpc-java` SDK、纯 `spi` + `core` 微内核、SQLite WAL (`sqlc`)、ACP 通用驱动、Host MCP Broker、`go-plugin` 插件加载器、Multi-Profile、最小参考控制面、`internal/archtest` 全量护栏 |
| **`v0.2.0`** | **Live Protocol Families & Durable Sync Loop** | **已完成** | 落地 Clean-Room `codex`（`app-server` JSON-RPC）与 `claude`（`stream-json` 双向控制）真实会话执行器；深化 OpenCode/ACP 驱动；落地 SQLite WAL → `ControlPlaneService` 后台增量游标推送与 `terminal_outbox` 重报协程；补齐 HTTP/2 `Attach` 双向流与 HTTP/1.1 降级自动切换；补齐 `agentd status/run/watch/steer/abort/withdraw/answer/chat` 本地直连命令；扩展 `minimal-control-plane` 并补齐 Go/TS/Java 三语言直连互通示例 |
| **`v0.3.0`** | **Chaos Acceptance & Windows/Linux Hardening** | **已完成** | 落地全部 7 项自动化混沌故障验收门禁（`internal/chaos`：认领丢响应、旧 `lease_epoch` 围栏拒绝、断网 WAL 续传、真实 `SIGKILL` 崩溃重启对账、Steer/Turn 竞态、孙进程树回收、双 Profile 强隔离）；落地 `Kernel.ReconcileInterruptedRuns` 启动对账；补齐纯 Go Windows Job Object 进程树回收与 UDS/Windows Named Pipe 本地传输 + 每 Profile 高熵本地 Bearer Token 鉴权 |
| **`v0.4.0`** | **Pluggable Sandboxes & Polyglot Plugin Kit** | **已完成** | 新增 `WORKSPACE_MODE_DOCKER` 协议扩展与 `internal/workspaces/docker` 伴生容器工作区插件；加固 `internal/runtimes/plugin` 加载器并发布 Go / TypeScript(Node) / Python 外置插件模板与 `oar-bridge` 桥接示例；接入 Profile 私有、默认关闭的可选 OpenTelemetry 指标与链路订阅器（OTLP/HTTP） |
| **`v0.5.0`** | **Local-First Hybrid Sync, Capability Injection & Collaborative Primitives** | **已完成** | 落地 `RunOrigin` / `CollaborationMode` / `LocalSyncMode`（`off` / `metadata_usage` / `full_redacted`）契约与 SQLite `0002` 迁移；补齐本地 Run 异步 WAL 上报通道（`SyncLocalRun` / `PushLocalEvents`，无 Lease Fencing 干扰且内核保证 `USER_INPUT` / `INTERACTION_RESOLVED` 去重落流）与续接锚点同步；落地平台 `CapabilityBundle` / `PolicyGuardrails` 下发、离线缓存与四层确定性合并；补齐 `DaemonService` 的 `ListRuns` / `WatchDaemonEvents` / `SetRunCollaboration` / `GetEffectiveCapabilities`、薄 CLI 命令与远端接单隔离配额护栏；扩展 `minimal-control-plane` 验证 HTTP/2 & HTTP/1.1 全链路闭环 |
| **`v0.6.0`** | **Cross-Language Wire Conformance, Hybrid Chaos Gate & Release Automation** | **已完成** | Go / Java / TypeScript 三语言 7 组共享黄金 Wire Fixtures 自动化互操作门禁；启用 `buf breaking` 兼容门禁；GoReleaser v2 五平台 `CGO_ENABLED=0` 静态发版 + SPDX SBOM + Homebrew / Scoop 清单与 Pre-1.0 发布锁（`v0.*.*`）；新增 Chaos Gate 8（断网零干扰续传、`SIGKILL` 本地崩溃同步、完全离线缓存策略护栏）；更新 TS / Java 直连示例与 `docs/operations.md` 运维手册 |
| **`v0.7.0`** | **Runtime Matrix Expansion, OAR Primitives & Doctor Ergonomics** | **已完成** | 新增内置 `gemini`（ACP）与 Clean-Room `pi`（`--mode rpc`）原生协议族；补齐 `claude` 与 `acp` 的 `ACCOUNT` / `MODELS` 真实探测与 `examples/runtimes.d` 官方模板集；落地 `Compact` 会话压缩原语、多模态 `InputPart`、`CapabilityBundle` 条件化 MCP 注入与 `gitworktree` 终态 `branch`/`head_sha` 自动采集；新增 `agentd doctor` / `agentd compact`、`agentd run` Docker/Worktree 标志位与 TS/Java 示例 Bearer 鉴权 |
| **`v0.8.0`** | **Session Fork & Discovery, Multimodal Drivers & Cursor Native Family** | **已完成** | 增量扩展 `PROTOCOL_FAMILY_CURSOR`、`ForkRun` / `RunSpec.fork_session` 与 `ListRuntimeSessions`；在 `acp`、`claude`、`codex` 全面落地结构化多模态 `InputPart`（`text`/`image`/`file_ref`）消费；落地 `codex`（`thread/fork`+`thread/list`）、`claude`（`--fork-session`）、`acp`（`session/fork`+`session/list`+内置 `qwen` 预设）；新增 Clean-Room `internal/runtimes/cursor` 协议族；补齐 `agentd fork` / `agentd sessions`、TS/Java 示例与 `v0.7`/`v0.8` 跨语言黄金 Wire 夹具 |
| **`v0.9.0`** | **Pluggable Lifecycle Hooks, External Workspace Plugins & Driver Plugin Parity** | **已完成** | 新增 `HookPluginService`（`agentd-hook-*`）与轻量声明式 ProtoJSON stdio Hook（`~/.agentd/hooks.d/*.yaml`）覆盖 5 大粗粒度生命周期切点与 `FAILURE_CODE_HOOK_REJECTED`；新增 `WORKSPACE_MODE_PLUGIN` 与 `WorkspacePluginService`（`agentd-workspace-*`）支持外部沙箱插件热挂载与回收；补齐 `DriverPluginService` 的 `CompactPluginSession` 与 `ListPluginSessions`；提供 Hook/Workspace 外置插件模板、`agentd run --workspace-plugin` / `agentd doctor` 集成与三语言黄金 Wire 夹具 |
| **`v0.10.0`** | **Local/Shadow Worktree Parallelism, 3-Way Merge Check & Scoped Agent Visibility** | **已完成** | 扩展 `gitworktree` 支持本地 Git 直建 worktree、非 Git 目录目录外 Shadow Git 快照（零原目录 `.git` 污染）、含未提交改动的 diff 与 `git merge-tree` 三方冲突检测/乐观锁回写；对外暴露 `DaemonService.{GetRunDiff,CheckMergeWorkspaces,ListSiblingRuns}` 与 `workspace_group`/`agent_visibility` 可选契约；激活 `internal/mcpbroker` 宿主同组感知 MCP 工具与短期 Scoped Run Token 双通道；补齐 `agentd diff`/`merge-check`/`siblings`、TS/Java 示例与 18 组跨语言黄金 Wire 夹具 |
| **`v0.11.0`** | **Security, Durability & Pre-1.0 GA Hardening** | **已完成** | 集中修复全仓四路审计暴露的全部 P0/P1 缺陷：默认开启本地鉴权与非回环拒绝、`Kernel.Shutdown` 非阻塞可取消排空、Scoped Token 终态即时吊销与全出口脱敏、`Subscribe` 零丢帧补读、影子回写崩溃恢复日志与权限保留、Git 不可信配置隔离与 `-b` 安全建分支、独立 `ApplyWorkspaceMerge` / `RunGC` / `WatchDaemonEvents` 序号与幂等契约收敛、无副作用 `agentd plugin list/verify`、插件 `api_version` 校验、`archtest` 扩展层守卫、Chaos Gate 9、多 OS CI 矩阵与 0% 覆盖核心包补测 |
| **`v0.12.0`** | **Plugin Lifecycle Operations, Validated Options & Drain-Safe Reload** | **已完成** | 借鉴 Magpie 插件运维体验并严守 `CGO_ENABLED=0` 与 fail-closed 安全边界：新增 `DaemonService.{ListPlugins,ReloadPlugins}` 与三类插件 Manifest `PluginOptionSchema`；落地 `internal/pluginmgr` 离线原子安装/升级/校验回滚（安装与启用/allowlist 严格分离）、Profile 级类型化选项校验与敏感项 `credentials.Store` 隔离存储、无副作用 `plugin inspect/list/verify` 与 `plugin install/rollback/enable/disable/remove/options/reload` CLI；在 `internal/app` 实现按插件引用计数排空的安全热切换（Stage-then-Swap、不自动重放旧会话）、Chaos Gate 10 与第 20–22 组三语言黄金 Wire 夹具 |
| **`v0.13.0`** | **Reusable Secret Vault, Named Placeholder Redaction & Official `agentd-hook-secret-vault` Plugin** | **已完成** | 落地首个官方实战外置插件 `cmd/agentd-hook-secret-vault` 与可复用 Profile 级密钥管理层 `internal/vault`：向后兼容扩展 `RunSpecPatch.{prompt_override,named_redactions}` 与 `core.Redactor` 具名占位符脱敏（`{{agentd:secret:<name>}}`，落盘与同步绝不明文且保留身份）；支持 `agentd secret` 全套生命周期管理、危险环境变量拦截、Runtime/Host 授权策略、Magpie 脱敏规则导出、`agentd run/steer --secret/--auto-vault-secrets` 本地入库占位与 `agentd watch --reveal-secrets` 显式本地还原；补齐 Chaos Gate 11、`internal/archtest` 密钥库边界守卫与第 23–24 组三语言黄金 Wire 夹具 |
| **`v0.14.0`** | **Orchestrator-Controllable Git Worktrees, Unified Model Provider Config, Skill Packages & CLI MCP** | **已完成** | 补齐编排方对 Git Worktree 的完全可选可控能力，并统一模型供应商、标准 Skill 包与 CLI MCP 注入：`WorkspaceSpec` 增量支持 `worktree_path`、`reuse_existing_worktree`（外部编排方自管，绝不误删）、`detach_head`、`WorktreeCleanupPolicy`（`KEEP`/`ON_SUCCESS`/`ALWAYS`）与 `delete_branch_on_cleanup`；新增 `DaemonService.CleanupRunWorkspace`、`GetRunResponse.resolved_workdir` 与 Profile `default_workspace_mode`；新增结构化 `ModelProviderConfig`（支持 `OPENAI_CHAT`/`OPENAI_RESPONSES`/`ANTHROPIC_MESSAGES` 与 Vault 占位符解析，驱动自动生成临时隔离配置绝不触碰宿主机登录态）与标准 `SkillSpec` 目录外无 `.git` 污染投影挂载；补齐 `agentd run --skill/--mcp/--provider-*` 与 `agentd workspace-cleanup`、Chaos Gate 12、黄金 Wire 夹具 #25–#26 及四驱动零手写配置对接本机 Magpie 实机验收 |
| **`v0.15.0`** | **Unified Scratch & Artifacts Ledger, Snapshots & Streaming Transfer** | **已完成** | 收口 Profile `scratch_dir`/`artifacts_dir`、SQLite `0005` 资产与快照台账、`spi.ArtifactStore` + `localfs`、`gitworktree` 轻量快照与无损还原、防 SSRF + SHA-256 预签名推拉与流式 Export/Import RPC、黄金 Wire 夹具 #27–#28 与 Chaos Gate 13 |
| **`v0.16.0`** | **Runtime P0 Semantic Parity & Remote Security/GC Hardening** | **已完成** | 补齐 Pi 多轮保活与持久化会话目录、Codex `-c` 覆写与会话列举、Claude 空闲关闭/MCP 权限 fail-closed、ACP/Cursor 严检与 YAML `envAllowlist`/`supportsResume`、插件 `Close` 排空与可执行脚本位保留；修复 `isolated_only` 边界、Profile 出网白名单硬上限、孤儿快照/还原目录 GC 对账与 Docker/插件清理重试 |
| **`v0.17.0`** | **Generic Central Gateway Compatibility & Remote Execution Reliability** | **已完成** | 保持 100% 网关与 VCS 无关：新增通用 `BUDGET_EXCEEDED`/`WORKSPACE_BUSY` 失败码与上游元数据、锁定端点短期 `api_key` 注入、通用目录写互斥租约、异步可取消远端认领队列与失败回执、私仓凭据 SPI 与自定义 CA、全驱动通用 HTTP 失败分类与诚实用量语义、修复 OTel 累计 token 重复计数、黄金 Wire 夹具 #29–#30 与 Chaos Gate 14 |
| **`v0.18.0`** | **Long-Running Reliability, Live Runtime Readiness & Orchestrator P1 Primitives** | **已完成** | 落地工具/交互感知停滞看门狗与交互请求级 TTL、全驱动细粒度 `RuntimeAuthState`/`ProbedAt`/可选 `RuntimeQuotaWindow` 与并行 `ProbeAll`、`TunnelClient.heartbeat()` 非阻塞缓存实时就绪快照、远端多文件 Skill 包（`.tar.gz`/`.zip` + 内联多文件）内容寻址缓存与 `applied_skills` 回执、清理前结构化 `diff_stats` 与可选 `output_schema_json` 验收、四类结构化崩溃恢复交接 `RecoveryHandoff`、Git 裸仓与 Skill 缓存盘点/GC、`agentd daemon status/logs` + 轮转日志、黄金 Wire 夹具 #31–#34 与 Chaos Gate 15 |
| **`v0.18.1`** | **Live Gateway Compatibility & Zero-Plaintext Provider Config Hardening** | **已完成** | 补全通用上游错误分类对 `401:/402:/429:` 裸状态前缀与 `extra_fields` 的解析、修复 Claude `401` 重试循环自动快速失败收敛与 `402` 冗余 `success` 前缀、修复 `agentd run --close-after-turn` 首轮失败后跳过关闭会话、将 Pi 与 OpenCode 临时配置中的 `api_key` 及自定义请求头全面改为子进程环境变量引用（零明文落盘），并补充跨 CLI Token 口径运维说明 |
| **[`v0.18.2`](https://github.com/ccsert/agentd/releases/tag/v0.18.2)** | **Runtime Context Discovery & Probe Reliability** | **已发布** | 模型默认项、上下文窗口与 Codex 配额探测，双语 CLI 上下文占用与探测失败状态；隔离 Codex 探测子调用超时，心跳对瞬时失败和空目录去抖；补齐远程临时工作区、本地同步永久拒绝处理以及入网守护进程与 Profile 凭据隔离。 |
| **[`v0.19.0`](https://github.com/ccsert/agentd/releases/tag/v0.19.0)** | **Native Runtime Discovery & Local Stream Recovery** | **已发布** | ACP 认证未知状态、原生只读目录与登录探测、DeepSeek Harness 内置预设、独立探测预算与本地流策略恢复，逐 Run 审批模式、ACP 恢复分类及终态结构化交接事实，以及热会话保活、平台工具审批和本机 Run 诊断。 |
| **[`v0.20.0`](https://github.com/ccsert/agentd/releases/tag/v0.20.0)** | **Daemon Reliability & Workspace Delivery** | **已发布** | 分离模型目录与账号状态，隔离多轮审批和同步重试，恢复任务终态与命令回执，按授权推送工作区提交并回读远端结果。 |
| **[`v0.21.0`](https://github.com/ccsert/agentd/releases/tag/v0.21.0)** | **Runtime Interoperability** | **已发布** | 隔离根会话用量，补齐子会话路径、工具收尾、MCP 回环与 SDK 观察接口。 |
| **[`v0.22.0`](https://github.com/ccsert/agentd/releases/tag/v0.22.0)** | **Native Runtime Expansion, Local Host SDK & Interactive Remote Control** | **已发布** | 新增 DSH/Kimi/Qwen/Bottega/Droid/Muse/Qoder 原生与隔离驱动、原生清单与分叉、轻量心跳模式、桌面宿主 SDK、单轮中断与热切模型、`cpkit` 远端交互原语（`DeliverInput`/`WaitRunEvents`/`AbortTurn`），并加固结构化输出校验、终态防 fencing 与 Codex 优雅回收。 |
| **`v1.0.0`** | **GA 协议稳定版** | **锁定待确认** | `agentd.v1` 协议长期向后兼容承诺与生产级长期回归矩阵（**在人工明确确认前，版本号永久锁定在 Pre-1.0 `0.x.y`**） |

[一键入网](integration-modes.md)包含 `ControlPlaneService.EnrollMachine`、`agentd connect` / `disconnect` 和第 35–36 组三语言黄金 Wire 夹具。控制面负责签发、消费一次性入网令牌和吊销机器凭据，CLI 负责建立或清除本机 Profile 绑定。入网使用所选探测级别上报运行时，并检测本地守护进程是否需要重启。模型探测向后兼容地追加可选默认模型信息。
- 远程无仓库任务使用逐 Run 临时空工作区，本地同步永久拒绝持久化，避免重复上报。


---

### `v1.0.0` 前的契约与维护范围收敛

1. **守护进程服务拆分评估。** 当前 `DaemonService` 有 44 个 RPC（全协议共 5 个服务、78 个 RPC）。GA 前按运行与事件流、工作区 Diff / Merge / 清理、插件运维以及制品盘点 / 快照 / 回收评估 `RunService`、`WorkspaceService`、`PluginService` 和 `StorageService`，并明确状态、探测等公共入口的归属。GA 保留 `agentd.v1.DaemonService` 的既有路径、字段和语义，验收以 `v0.18.2` 契约和旧客户端回归为基线。若拆分有明确收益，可评估共享现有处理实现的增量服务，或在 `v2` 提供新契约与迁移路径。新调用从 `CheckMergeWorkspacesRequest.apply_to_local_path` 迁移至 `CheckMergeWorkspaces` 预检与 `ApplyWorkspaceMerge` 显式回写（使用 `expected_merged_tree_sha` 和幂等键）。现有字段在 v1 继续兼容，后续评估标记弃用，在下一主版本清理时保留字段号和名称。
2. **Docker 工作区的安全边界与容器内执行演进（已实施）。** 早期 `v0.4.0` 的 `WORKSPACE_MODE_DOCKER` 仅启动绑定工作目录的 `sleep infinity` 伴生容器，内置 Runtime 仍跑在宿主机上，难以约束进程越权行为。现已按[容器内隔离执行规格](sandbox-execution.md)完成改造：**移除旧伴生模式，将 `WORKSPACE_MODE_DOCKER` 升级为真正的非 root 容器内执行**——通过 `spi.SandboxExecutor` 解耦微内核与 Docker 实现，适配 `codex`、`claude`、`dsh-native`、`pi`、`acp` 五大驱动、个人/团队附加挂载、可选 `runc`/`runsc`/`kata` 隔离引擎、可配置网络互通、按隔离域落盘的会话冷恢复、主动预备、`NodeResources` 上报与孤儿容器崩溃对账，未适配驱动 fail-closed 拒绝。更强自定义编排沙箱仍可通过外置 `WorkspacePluginService` 扩展。
3. **Runtime 维护承诺。** Tier-1 聚焦 `codex`、`claude`、`pi` 和 `opencode`，按 macOS、Linux、Windows 与固定 CLI 版本开展实机验证，在[兼容性矩阵](runtime-compatibility.md)记录结果和未覆盖组合。Tier-2 中缺少持续实机证据的内置预设逐步收敛到外部 YAML 模板或社区插件，迁移前记录替代接入与兼容窗口。
4. **热会话复用。** `warmEligible` 当前只允许满足条件的原地工作区，拒绝从快照恢复以及携带逐 Run 凭据、工作区环境变量或代供密钥及请求头的会话。评估将复用扩展到具有稳定路径和明确所有权的 worktree，要求租约与清理生命周期覆盖热会话。短期凭据须支持逐 Run 重新授权、撤销和隔离，复用前验证无跨 Run 残留，无法保证时使用冷启动。

### 已合入 `v0.22.0` 的增量契约（归档）

- 可选 `spi.QueueReportingSession` 让中止时释放本地队列的驱动报告实际丢弃数，避免自动收口等待已取消的轮次。现有协议和外置插件接口保持兼容。
- 混合同步按 Run 隔离慢请求和锁等待。迁移 `0012` 保存本地元数据当前修订的重试时间和失败次数。验证任务中断时撤销过期审批、排队输入的取消和多任务连续运行。
- [运行时模型目录](model-catalog.md)单独报告完整、空、部分、失败及旧缓存状态。常规心跳为每个驱动预留清理时间。
- 同一 Profile 内的运行启动即计入并发，远端占用按运行编号去重。降级轮询按运行保序，慢指令与续租不再串行阻塞所有其他运行。参见[隧道与租约](architecture.md#52-lease-fencing-与认领丢响应恢复)。
- 仅显式指定会话复用时，临时工作区按会话独占写入，遵循保留及回收策略。默认仍为逐次隔离的空目录。参见[工作区提供方](driver-spec.md#会话目录的写租约与回收)。
- Codex 明确标记的保密问题沿用 `InteractionRequest.kind` 传递 `secret`。宿主逐题转交人工处理，内核跳过自动应答，交互回执不记录答案原值。
- 远程 Run 可逐次显式请求[托管工作树终态补丁预览](protocol-v1.md#215-托管工作树终态补丁预览)。复用清理前的差异采集和终态重报，预览经脱敏后最多 32 KiB。保留本机 Diff RPC 和本地同步边界。

### `v0.19.0` 控制面接入收敛

- 交互事件与 Run 状态在同一 WAL 事务内投影，支持多个未决请求、超时拒绝与终态保护。
- 各驱动统一逐 Run 审批语义，显式上报可支持的模式与配置能力。安全模式无法执行时拒绝启动。
- 提供独立 Go `cpkit` 轮询接入包（含终态回执与根事件流对齐标志）、只读 Run 检查、Profile 场景初始化、一页诊断和 Claude 临时目录兜底。`cpkit` 在进程内确认事件，持久化协议后端、机器认证与部署由接入方负责。
- 迁移 `0008_run_interactions.sql` 增量添加已应用策略和未决交互投影。发布验收使用上一个稳定版发行二进制与候选二进制演练升级、历史 WAL 回放、游标续读以及还原升级前快照后的旧版回滚。
- 迁移 `0009_local_stream_rejection_recovery.sql` 记录本地事件流的拒绝原因。首次元数据确认后才可上传本地 WAL。历史拒绝原因未知时保留原状态、游标与本地记录，等待明确授权。GC 保护待确认与原因未知的本地全量同步记录。

### `v0.19.0` Runtime 驱动验收

- Pi 1.9.0 通过零额度回环验收 MCP、逐服务工具白名单、宿主交互与审批、排除用户配置、原生分叉和会话列举。离线认证探测仅确认本地凭据可用性。
- Claude 2.1.332 验证逐服务工具白名单与首轮前检查、仅 API Key 的账号探测和实际模型上下文窗口。原生列表由驱动待接入。Codex 0.175.0 验证原生和受管会话、宿主审批路由，模型代供收口为 Responses。
- ACP 实现撤回本地排队输入，适配 OpenCode V2 并保留 V1 回退、Antigravity 按目录列举、Gemini 原生只读列表与 ACP 恢复。OpenCode 有真实推理验收记录，另外五个已安装 ACP CLI 完成只读回归。未安装的预设、已验证的 CLI 版本和剩余验收范围见[兼容性矩阵](runtime-compatibility.md)。

## 三、`v0.2.0` 交付清单（已全部完成）

- [x] **Codex Clean-Room Driver (`internal/runtimes/codex`)**：`codex app-server` stdio JSON-RPC 2.0 握手、`thread/start` / `thread/resume`、`turn/start`、`turn/steer`（带 `expectedTurnId`）、`turn/interrupt`、子线程 `nested` 归因与 `RecordEnvelope` 无损映射 + 假进程协议单测。
- [x] **Claude Code Clean-Room Driver (`internal/runtimes/claude`)**：`claude -p --output-format stream-json --input-format stream-json`、`--resume`、中途 `steer` 控制帧、`parent_tool_use_id` `attributed` 归因、权限/提问回调处理 + 假进程协议单测。
- [x] **OpenCode / ACP Driver 深化 (`internal/runtimes/acp`)**：补齐 OpenCode v2 子会话元数据提取与 `_session/steering` 能力探测、MCP Server 透传、真实假 ACP Server 端到端单测。
- [x] **Durable Uploader & Outbox Worker (`internal/transport`)**：后台按 `(stream_id, acked_seq)` 批量 `PushEvents` 并推进 `acked_seq`；后台消费 `terminal_outbox` 重报终态（409/410 转 `quarantined`）；支持 HTTP/2 `Attach` 优先、失败自动退避降级 HTTP/1.1 轮询。
- [x] **本地直连 CLI (`internal/cli`)**：补齐 `agentd status`、`agentd run`、`agentd watch`、`agentd steer`、`agentd abort`、`agentd withdraw`、`agentd answer`、`agentd chat` 命令，全部经 `sdk/go` 调用本机 `DaemonService`。
- [x] **第二控制面与三语言互通验证**：扩展 `examples/minimal-control-plane` 支持 HTTP/2 `Attach` + HTTP/1.1 降级、任务派发、实时事件查看与命令行 Steer；新增 `examples/ts-direct-client` 与 `examples/java-direct-client` 验证 Go / TypeScript / Java 三语言互通。

---

## 四、`v0.3.0` 交付清单（已全部完成）

- [x] **Windows Job Object 与跨平台进程树回收 (`internal/procgroup`)**：纯 Go `golang.org/x/sys/windows` 实现 `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` + `TerminateJobObject` + 活动进程数确认；在 `codex`/`claude`/`acp` 挂载 `procgroup.Assign(cmd)`；Unix 覆盖活组长与已回收组长双场景孙进程 `ESRCH` 回收测试。
- [x] **UDS / Windows Named Pipe 本地传输与本地鉴权 (`internal/localnet` + `internal/transport` + `internal/cli`)**：支持 `unix://`（0600 权限 + `flock` 陈旧 socket 探活）、纯 Go `npipe://`（仅当前用户 DACL + `PIPE_REJECT_REMOTE_CLIENTS`）、每 Profile 32 字节高熵本地 Bearer Token（`crypto/subtle` 常量时间校验）与 `--listen auto --local-auth`。
- [x] **Daemon 崩溃恢复对账 (`internal/core/reconcile.go`)**：新增游标分页 `ListInterruptedRuns` 与 `Kernel.ReconcileInterruptedRuns`，在 `app.Compose` 启动阶段将遗留运行态原子收敛为 `RUN_STATE_UNKNOWN_RECONCILING` + `FAILURE_CODE_RESUME_UNSAFE` 并入队 `terminal_outbox`。
- [x] **7 项自动化混沌故障验收门禁 (`internal/chaos`)**：
  1. `TestChaos1LostClaimResponse`（认领提交后强断 TCP + `held_run_ids` 精确对账与 `release_run_ids` 清理）
  2. `TestChaos2StaleLeaseEpochFencing`（双节点租约重分配 + 旧 `lease_epoch` 在 `PushEvents`/`RenewLease`/`CompleteRun` 全面围栏拒绝）
  3. `TestChaos3NetworkOutageWALResumption`（断网期间 SQLite WAL 持续缓存 250+ 帧，恢复后按 `(stream_id, seq)` 无丢帧无重复续传，支持 `AGENTD_CHAOS_OUTAGE_DURATION=30s`）
  4. `TestChaos4SIGKILLCrashRecovery`（真实子进程 `SIGKILL` + 同 `state.db` 重启重报终态与在途 Run 对账）
  5. `TestChaos5SteerTurnEndRace`（20 轮真实 ACP 子进程 Turn 结束边界并发 `NOW`/`AFTER_TURN` 竞态压测 + `command_id` 幂等）
  6. `TestChaos6DescendantProcessTreeReaping`（真实孙进程树在 `CancelRun` 普通/强杀路径全部 `ESRCH` 并确认 `CLEANUP_STATE_CONFIRMED`）
  7. `TestChaos7DualProfileStrictIsolation`（双 Profile 并发运行验证 UDS、本地 Token、凭据、工作区白名单/符号链接穿越、Git Worktree 与 SQLite WAL 零交叉）

---

## 五、`v0.4.0` 交付清单（已全部完成）

- [x] **Docker 伴生容器工作区插件 (`proto/agentd/v1/common.proto` + `internal/workspaces/docker`)**：扩展 `WORKSPACE_MODE_DOCKER` 与 `container_image` / `container_workdir` / `network_mode` 契约字段并同步重新生成 Go / TS / Java SDK；落地 `internal/workspaces/docker`（零 CGO，纯 `exec.Command` + `internal/procgroup`），默认 `network_mode=none`、宿主机目录白名单校验、归属标签强校验、`env` 值经进程环境透传防 `ps` 泄漏，并通过假 CLI 竞态测试与本机真实 Docker 容器端到端验证。
- [x] **多语言外置插件套件与加载器加固 (`internal/runtimes/plugin` + `examples/plugins`)**：加固 `DiscoverAndLoad`（空摘要与篡改摘要启动前 fail-closed 拒绝、部分加载失败回收已启子进程）、`remoteSession`（断流自动合成 `FAILED / PROCESS_CRASHED` 终态、检查 `accepted` 控制回执、`sync.Once` 并发安全 `Close`）；发布 `go-echo`、`ts-node`、`python-echo` 与 `oar-bridge`（NDJSON 无损保留 `NativeFrame` 并投影标准事件）四套 Apache-2.0 模板与完整开发/SHA-256 白名单指南。
- [x] **可选 OpenTelemetry 指标与链路订阅器 (`internal/telemetry` + `internal/config` + `internal/app`)**：配置默认关闭，启用后经官方纯 Go OTLP/HTTP exporter 导出 Profile 私有指标与链路（仅采集结构化无敏感内容字段，且真实内核测试验证脱敏 `Redactor` 永远先于遥测 Hook 执行）；在单一组合根 `internal/app/runtime.go` 完成 Docker Workspace 注册与 OpenTelemetry 装配及分阶段优雅排空收尾。

---

## 六、`v0.5.0` 交付清单（已全部完成）

- [x] **契约与三语言 SDK 增量扩展 (`proto/agentd/v1` + `sdk/{go,ts,java}`)**：向后兼容新增 `RunOrigin`、`CollaborationMode`、`LocalSyncMode`、`CapabilityBundle`、`PolicyGuardrails`、`FAILURE_CODE_COLLABORATION_DISABLED` / `FAILURE_CODE_POLICY_REJECTED`；扩展 `ControlPlaneService`（`SyncLocalRun` / `PushLocalEvents` / `SyncCapabilityBundle`）与 `DaemonService`（`ListRuns` / `WatchDaemonEvents` / `SetRunCollaboration` / `GetEffectiveCapabilities`），全量通过 `make lint-proto && make generate`。
- [x] **SQLite 迁移与本地异步同步状态 (`db/migrations/0002_*.sql` + `internal/store/sqlite`)**：在 `run_hybrid_meta` 存储 Run 的归属、协同模式、同步粒度、续接摘要和元数据同步修订号；`FinishRun` 同事务原子推进 `sync_revision` 消除崩溃窗口；复用 `event_streams` 的序号 ACK，并在 `capability_bundles` 中按 Profile 缓存能力包；所有 `:many` 查询保持显式 `LIMIT`。
- [x] **内核输入统一落流、协同守卫与四层能力合并 (`internal/core` + `internal/config` + `internal/spi`)**：确保 `StartRun` 初始 `prompt` 与 `DeliverInput` / `AnswerInteraction` 经 `Redactor`（含 `InteractionRequest` 选项脱敏）去重稳定产出 `USER_INPUT` / `INTERACTION_RESOLVED` 记录落 WAL；对 `RUN_ORIGIN_LOCAL + LOCAL_ONLY` 默认拒绝平台侧控制指令；落地「平台硬护栏 > 本地编排层覆盖 > 平台默认能力 > Profile 配置」确定性合成器与 `remote_dispatch_mode` / `max_remote_concurrent_runs` 准入保护。
- [x] **混合同步传输、守护发现与薄 CLI (`internal/transport` + `internal/app` + `internal/cli`)**：在 `TunnelClient` 补齐无 Lease Fencing 干扰的本地 Run 异步上报协程（补齐终态 `Usage` / `Failure`）、能力包增量同步协程与 HTTP/1.1 共享协作轮询；在 `DaemonServer` 实现 `ListRuns`、`WatchDaemonEvents`、`SetRunCollaboration`、`GetEffectiveCapabilities`；在 `internal/cli` 新增 `agentd runs`、`agentd share`、`agentd capabilities`、`agentd events`。
- [x] **参考控制面与端到端协同验收 (`examples/minimal-control-plane`)**：扩展最小控制面实现 `SyncLocalRun`、`PushLocalEvents`、`SyncCapabilityBundle` 与 `/admin/capabilities`；通过 HTTP/2 `Attach` 与 HTTP/1.1 轮询双链路端到端验证“本地直连发起 → 平台异步接收脱敏全量流 → 下发能力包生效 → 本地开启/撤销共享与平台协同投递”。

---

## 七、`v0.6.0` 交付清单（已全部完成）

- [x] **Pre-1.0 自动版本管理与强护栏 (`VERSION` + `scripts/version` + `internal/archtest`)**：单一 `VERSION` 源自动同步 Go / TS / Java SDK 与示例清单，`Makefile` 新增 `version-check` / `version-sync` / `version-bump` 与 `-ldflags` 注入；脚本、`archtest` 与发布工作流三重锁定 `< 1.0.0`。
- [x] **三语言黄金 Wire 互操作测试 (`testdata/wire` + `sdk/conformance` + `sdk/ts` + `sdk/java`)**：提交 7 组覆盖核心与 `v0.5.0` 契约的 `.binpb` / ProtoJSON 黄金夹具，Go / TypeScript / Java 三端互操作测试全部纳入 `make test` 与 CI 门禁。
- [x] **`buf breaking` 与 GoReleaser v2 发布自动化 (`Makefile` + `.goreleaser.yaml` + `.github/workflows/{ci,release}.yml`)**：新增 `make check-breaking`、`make cross-build`（五平台 `CGO_ENABLED=0`）、GoReleaser v2 SPDX SBOM / Homebrew / Scoop 配置及仅接收 `v0.*.*` 的发布工作流。
- [x] **Chaos Gate 8 与运维/客户端手册 (`internal/chaos/hybrid_chaos_test.go` + `docs/operations.md` + `examples/{ts,java}-direct-client`)**：新增第 8 项混沌门禁验证断网零干扰续传、真实 `SIGKILL` 本地终态同步及完全离线缓存策略护栏；更新 TS / Java 直连示例并补齐含隔离网关验证指南的运维手册。

---

## 八、`v0.7.0` 交付清单（已全部完成）

- [x] **OAR 协议原语与 Git 终态采集 (`proto/agentd/v1` + `internal/spi` + `internal/core` + `internal/workspaces/gitworktree`)**：新增 `PROTOCOL_FAMILY_PI`、`CompactCommand` / `CompactRun`、`InputPart` 多模态与文件上下文输入、`McpServerSpec.optional` / `target_runtimes` 条件注入、可选 `spi.CompactingSession` 与 `spi.WorkspaceInspector`；`gitworktree` 终态自动回填 `checkout_branch` 与 `head_sha`。
- [x] **Runtime 矩阵扩张与真实探测 (`internal/runtimes/{acp,claude,pi}` + `examples/runtimes.d`)**：内置 `gemini`（`gemini --acp`）预设；落地 Clean-Room `internal/runtimes/pi`（`pi --mode rpc` 含 `steer`/`follow_up`/`abort`/`compact`）并接入组合根；补齐 `claude` 与 `acp` 的 `PROBE_LEVEL_ACCOUNT` / `PROBE_LEVEL_MODELS` 真实探测与 `examples/runtimes.d/*.yaml` 清单模板（`qwen`/`cursor`/`copilot`/`kiro`/`hermes`）。
- [x] **压缩指令端到端接线 (`internal/transport` + `examples/minimal-control-plane` + `internal/runtimes/{codex,claude}`)**：实现 `DaemonServer.CompactRun`、参考控制面 `/admin/runs/{id}/compact`，并在 `codex` / `claude` / `pi` 接入 `spi.CompactingSession`。
- [x] **自检工具与多语言客户端增强 (`internal/cli` + `examples/{ts,java}-direct-client`)**：新增 `agentd doctor` 一键环境自检、`agentd compact <run_id>`、`agentd run` 的 `--docker-image` / `--docker-network` / `--repo-url` / `--base-ref` / `--attach` 标志位；TS 与 Java 直连示例补齐 `AGENTD_LOCAL_TOKEN` Bearer 鉴权与 `compact` 调用。

---

## 九、`v0.8.0` 交付清单（已全部完成）

- [x] **会话分叉与发现契约、内核及传输 (`proto/agentd/v1` + `internal/spi` + `internal/core` + `internal/transport`)**：向后兼容新增 `PROTOCOL_FAMILY_CURSOR`、`RuntimeCapabilities.{supports_fork,supports_session_list,supports_image_input}`、`RunSpec.fork_session`、`RuntimeSessionInfo`、`DaemonService.{ForkRun,ListRuntimeSessions}` 与 `spi.SessionLister`，打通 `Kernel` 与 `DaemonServer`（含 `PROBE_LEVEL_ACCOUNT` 握手能力探测升级）。
- [x] **全驱动多模态 `InputPart` 消费 (`internal/runtimes/{acp,claude,codex}`)**：将结构化 `text` / `image` / `file_ref` 映射为 ACP `ContentBlock`、Claude `stream-json` 内容块与 Codex `turn/start` / `turn/steer` 输入项，并覆盖假进程单测。
- [x] **原生 Fork / Session 列表与 `qwen` 内置预设 (`internal/runtimes/{codex,claude,acp}`)**：`codex` 实现 `thread/fork` 与 `thread/list`、`claude` 实现 `--fork-session`、`acp` 实现 `session/fork`、`session/list` 并内置 `qwen`（`qwen --acp`）预设。
- [x] **Clean-Room Cursor 协议族 (`internal/runtimes/cursor` + `internal/app`)**：新增 `cursor-agent -p --output-format stream-json --stream-partial-output` Clean-Room 驱动（含 `--resume`、无损 `NativeFrame` 与 `procgroup` 回收）并注册进组合根。
- [x] **CLI / 多语言示例与三语言黄金 Wire 夹具扩展 (`internal/cli` + `examples/{ts,java}-direct-client` + `testdata/wire`)**：新增 `agentd fork`、`agentd sessions`、TS/Java 示例同步扩展，并扩充 Go/TS/Java 共享黄金夹具至 12 组覆盖 `v0.7`/`v0.8` 增量契约。

---

## 十、`v0.9.0` 交付清单（已全部完成）

- [x] **扩展插件契约、内核 SPI 与核心编排 (`proto/agentd/v1` + `internal/spi` + `internal/config` + `internal/core` + `internal/transport`)**：新增 `hook_plugin.proto`（`HookPluginService`）、`workspace_plugin.proto`（`WorkspacePluginService`）、`WORKSPACE_MODE_PLUGIN`、`FAILURE_CODE_HOOK_REJECTED` 与 `DriverPluginService` 的 `CompactPluginSession`/`ListPluginSessions`；落地 `spi.LifecycleHook`、`spi.WorkspaceCleaner`、`HookManifest` 配置解析及内核 5 大生命周期切点（脱敏先行、改写后复验 `PolicyGuardrails`、交互评估非阻塞受控协程、终态后清理）。
- [x] **外置生命周期钩子加载器与声明式 stdio 钩子 (`internal/hooks`)**：实现 `agentd-hook-*` `hashicorp/go-plugin` 加载器（SHA-256 白名单强校验）与 `~/.agentd/hooks.d/*.yaml` ProtoJSON stdio 执行器（零 `sh -c`、`procgroup` 隔离回收、超时与 `fail_closed`/`fail_open` 策略）。
- [x] **外置工作区插件加载器与驱动插件能力齐平 (`internal/workspaces/plugin` + `internal/runtimes/plugin`)**：实现 `agentd-workspace-*` 加载器（支持 `Prepare`/`Inspect`/`Cleanup` 与多驱动动态路由）；升级 `DriverPluginService` 适配 `spi.CompactingSession` 与 `spi.SessionLister`（对旧插件 `Unimplemented` 优雅降级）。
- [x] **外置插件官方模板与三语言黄金 Wire 夹具 (`examples/plugins` + `examples/hooks.d` + `testdata/wire` + `sdk/{conformance,ts,java}`)**：新增 `go-hook-policy`、`go-workspace-sandbox` 插件模板与 `examples/hooks.d/audit-hook.yaml`，升级 `go-echo` 覆盖 `Compact`/`ListSessions`/`Fork`；扩充共享黄金夹具至 15 组覆盖 `v0.9.0` 契约。
- [x] **组合根装配与 CLI 集成 (`internal/app` + `internal/cli`)**：在组合根装配外置工作区与生命周期钩子并纳入分阶段优雅停机；`agentd run` 支持 `--workspace-plugin` / `--workspace-opt`，`agentd doctor` 展示已加载的插件工作区与钩子状态。

---

## 十一、`v0.10.0` 交付清单（已全部完成）

- [x] **并发工作区与同组感知契约、SQLite 迁移、微内核与传输 (`proto/agentd/v1` + `db/migrations/0003` + `internal/spi` + `internal/store/sqlite` + `internal/core` + `internal/transport`)**：新增 `AgentVisibility`、`workspace_group`、`allow_shadow_git`/`shadow_base_id`、`DaemonService.{GetRunDiff,CheckMergeWorkspaces,ListSiblingRuns}` 与 `PolicyGuardrails.max_agent_visibility`；落地 `spi.{WorkspaceDiffer,WorkspaceMerger,AgentBrokerFactory}`、微内核同组权限守卫、短期 Scoped Run Token 与最小权限认证中间件。
- [x] **本地 Git Worktree、目录外 Shadow Git 与三方合并引擎 (`internal/workspaces/gitworktree`)**：支持本地 Git 仓库直建 linked worktree 与非 Git 目录私有 Shadow Git 快照（原目录零 `.git` 污染）；实现未提交变更快照 diff、`git merge-tree --write-tree` 冲突预检与乐观锁校验回写。
- [x] **激活宿主 MCP Broker 同组感知工具 (`internal/mcpbroker`)**：基于 per-run loopback Bearer MCP Server 暴露只读工具（`agentd_self_context`、`agentd_list_siblings`、`agentd_sibling_diff`、`agentd_read_sibling_tail`）与显式授权下的 `agentd_message_sibling`，通过真实 MCP 客户端竞态测试。
- [x] **CLI、多语言示例、组合根装配与三语言黄金 Wire 夹具 (`internal/cli` + `internal/app` + `examples/{ts,java}-direct-client` + `testdata/wire`)**：新增 `agentd diff`、`agentd merge-check`、`agentd siblings` 及 `agentd run` 并发隔离/可见性标志；同步扩展 TS/Java 直连示例；在 `internal/app` 装配 MCP Broker 与本机端点并通过全栈端到端集成测试；扩充共享黄金夹具至 18 组。

---

## 十二、`v0.11.0` 交付清单（已全部完成）

- [x] **P0 安全监听、可取消排空与核心可靠性加固 (`proto/agentd/v1` + `internal/config` + `internal/localnet` + `internal/store/sqlite` + `internal/core` + `internal/transport` + `internal/mcpbroker`)**：默认开启 `LocalAuth` 并拒绝无鉴权非回环 TCP、`remote_dispatch_mode` 空值收敛 `isolated_only`、`Kernel.Shutdown` 解除准入长锁并尊重超时、Scoped Token 终态前即时吊销、全出口统一脱敏与 `Diff` 先脱敏后截断、`Subscribe` 零丢帧补读、`FinishRun` 合并终态摘要原子提交、新增 `ApplyWorkspaceMerge` / `RunGC` / `WatchDaemonEvents` 序号与统一幂等键。
- [x] **工作区、影子回写与 Docker 安全加固 (`internal/workspaces/{gitworktree,docker,localdir}`)**：影子回写持久化恢复日志、保留原文件权限、二次校验防并发覆盖；本地 worktree 改用 `-b` 安全建分支、禁止不可信仓库 hooks/filters 与远端协议限制；实现 `ApplyMerge` 与 `PruneOrphans`；Docker 失败孤儿容器回收；补齐 `localdir` 单测（92.9%）。
- [x] **三类插件契约校验、进程组安全与 ACP 诊断 (`internal/runtimes/{plugin,acp}` + `internal/workspaces/plugin` + `internal/hooks` + `internal/procgroup`)**：统一强校验 `api_version = "1"`；Workspace 声明清理返回 `Unimplemented` 显式报错；修复 Unix PID 复用清理窗口；显式暴露 ACP 超大帧错误。
- [x] **组合根、CLI、服务与客户端加固 (`internal/app` + `internal/cli` + `internal/service` + `internal/credentials` + `internal/events` + `examples/{ts,java}-direct-client`)**：传播关停排空错误、通配地址发布回环端点、防 `--addr` 泄漏隐式环境 Token、新增 `agentd merge-apply`、`agentd gc` 与无副作用 `agentd plugin list/verify`、`version --json` / `doctor` FAIL 非零退出、`daemon install --config` 持久化与补测 `service`/`credentials`/`events`。
- [x] **架构守卫补盲、Chaos Gate 9、多 OS CI 与运维手册 (`internal/archtest` + `internal/chaos` + `.github/workflows` + `docs/operations.md` + `testdata/wire`)**：覆盖 `hooks`/`mcpbroker`/`telemetry` 导入与 shell 守卫并补齐 `gemini`/`qwen`；新增扩展插件崩溃与影子回写中断混沌测试；开启 macOS/Windows 原生 Go 测试矩阵；更新运维手册与第 19 组黄金 Wire 夹具。

---

## 十三、`v0.12.0` 交付清单（已全部完成）

- [x] **插件运维契约、微内核 SPI 与离线插件管理器 (`proto/agentd/v1` + `internal/spi` + `internal/core` + `internal/transport` + `internal/pluginmgr`)**：向后兼容新增 `PluginKind` / `PluginOptionType` / `PluginLifecycleState` / `PluginOptionSchema` / `PluginOptionState` / `PluginRuntimeStatus`、三类插件 Manifest 的 `option_schemas`、`DAEMON_EVENT_KIND_PLUGIN_RELOADED` 及 `DaemonService.{ListPlugins,ReloadPlugins}`（严禁 Scoped Run Token 调用）；`spi` 补齐注册表 `Upsert`/`Unregister` 与纯接口 `spi.PluginManager`；`core.Kernel` 新增 `ReplaceLifecycleHooks` 与全局插件密钥脱敏注册；新增纯 Go `internal/pluginmgr` 实现本地二进制及 `.tar.gz`/`.zip`（防 ZipSlip）原子安装、版本归档回滚、来源元数据 `registry.json`、Profile 级状态/非敏感选项 `plugins-state.json`、`credentials.Store` 敏感选项隔离与零子进程 `InspectAll`/`InspectOne`（绝不自动改写 `plugin_sha256_allowlist`）。
- [x] **按插件排空热切换与 Chaos Gate 10 (`internal/runtimes/plugin` + `internal/workspaces/plugin` + `internal/hooks` + `internal/app` + `internal/chaos`)**：三类加载器支持显式隔离 `extraEnv`（`AGENTD_PLUGIN_OPT_*`）与完整 Manifest 保留；组合根落地 `PluginSupervisor` 实现引用计数追踪与 Stage-then-Swap 热切换（新实例校验失败不破坏旧实例，旧实例按 `drain_timeout` 排空活跃会话/工作区/钩子调用后再退出，绝不盲目重放已有会话，并持久化最近加载缓存供离线查询）；新增 Chaos Gate 10 端到端验证热切换排空、坏包保活与 Scoped Token 拒绝。
- [x] **完整插件运维 CLI 与官方插件模板升级 (`internal/cli` + `examples/plugins`)**：扩展 `agentd plugin` 支持 `list`/`inspect`（支持 `--live` 与零子进程离线模式）、`verify`、`install`、`rollback`、`enable`/`disable`、`remove`、`options list/set/unset` 与 `reload`；升级 `examples/plugins/go-echo`、`go-hook-policy` 与 `go-workspace-sandbox` 声明 `PluginOptionSchema` 并消费选项。
- [x] **跨语言黄金 Wire 夹具 #20–#22、架构守卫扩展与运维手册 (`testdata/wire` + `sdk/{conformance,ts,java}` + `internal/archtest` + `docs/operations.md`)**：扩充 Go / TS / Java 共享黄金夹具至 22 组覆盖插件列表与重载契约；`internal/archtest` 纳入 `internal/pluginmgr` 双向边界守卫；更新运维手册第 9 节补齐插件离线安装、白名单核准、选项配置、排空重载与回滚流程。

---

## 十四、`v0.13.0` 交付清单（已全部完成）

- [x] **具名占位符脱敏契约、微内核 Redactor 升级与可复用密钥库 (`proto/agentd/v1/hook_plugin.proto` + `internal/core` + `internal/credentials` + `internal/vault`)**：向后兼容追加 `RunSpecPatch.{prompt_override,named_redactions}`、`AfterWorkspacePrepareResponse.named_redactions` 与 `BeforeDeliverInputResponse.named_redactions`；`core.Redactor` 支持 `RegisterNamedSecret(placeholder, secret)`（校验安全占位符格式，命中的已知密钥优先回写具名占位符，未命中的通用正则与非法占位符仍 fail-closed 退回 `[REDACTED]`）；`credentials.Store` 扩展 Profile 私有 `0600` 文件后端支持 `vault:<name>`（保留多行 PEM 原样字节）；新增纯 Go `internal/vault` 实现密钥增删查/轮换/加盐指纹、危险环境变量黑名单、Runtime/Host 授权策略、`{{agentd:secret:<name>}}` 占位符提取/自动入库/本地还原与 Magpie 规则导出（85.0% 语句覆盖）。
- [x] **首个官方实战外置插件与 Chaos Gate 11 (`cmd/agentd-hook-secret-vault` + `Makefile` + `internal/chaos/secret_vault_chaos_test.go`)**：实现标准 `HookPluginService` 外置插件（`api_version = "1"`、`FAIL_CLOSED`、声明 `PluginOptionSchema`），在 `BeforeStartRun`/`BeforeDeliverInput`/`AfterRunCompleted` 中执行策略校验、环境变量与 `named_redactions` 注入、Prompt 环境变量标注（模型绝不见明文）；新增 Chaos Gate 11 端到端验收环境注入、意外回显具名脱敏、越权拒绝、本地还原与轮换生效。
- [x] **密钥管理 CLI 与本地入库/还原集成 (`internal/cli`)**：新增 `agentd secret` 子命令组（`set`/`list`/`inspect`/`reveal`/`rotate`/`rm`/`tokenize`/`export-magpie`，默认 `--value-stdin`/`--value-file` 防历史泄漏且列表/详情永不明文回显）；为 `agentd run` 增补 `--secret` 与 `--auto-vault-secrets`、为 `agentd steer` 增补 `--auto-vault-secrets`、为 `agentd watch` 增补显式 `--reveal-secrets` 本地还原开关。
- [x] **黄金 Wire 夹具 #23–#24、密钥库架构守卫与运维手册 (`testdata/wire` + `sdk/{conformance,ts,java}` + `internal/archtest` + `docs/operations.md`)**：扩充三语言黄金 Wire 夹具至 24 组覆盖 `prompt_override` 与 `named_redactions`；`internal/archtest` 纳入 `internal/vault` 双向隔离、无类型映射与 shell 守卫；更新运维手册第 10 节记录完整密钥库、插件接入与 Magpie 联动操作流程。

---

## 十五、`v0.14.0` 交付清单（已全部完成）

- [x] **编排可控工作区、模型供应商、Skill 与本机 Run 收口契约及内核基础 (`proto/agentd/v1` + `internal/config` + `internal/spi` + `internal/core` + `internal/transport` + `internal/app`)**：向后兼容新增 `WorktreeCleanupPolicy`、`WorkspaceSpec.{worktree_path,reuse_existing_worktree,detach_head,cleanup_policy,delete_branch_on_cleanup}`、`WorkspaceSummary.{managed_worktree,cleanup_policy}`、`GetRunResponse.resolved_workdir`、`DaemonService.{CleanupRunWorkspace,CancelRun}`（支持 `complete_if_idle` 空闲保留成功终态，严格拒绝 Scoped Token 调用）、`ModelWireAPI`、`ModelProviderConfig`、`SkillSpec` 及 `CapabilityBundle` / `RunSpec` / `RunSpecPatch` 对应字段；落地四层确定性合并与脱敏（含敏感请求头占位符透传与锁态供应商占位符解析）、终态按策略清理、`default_workspace_mode` 与纯 Go 零 `.git` 污染 Skill 目录外投影工具。
- [x] **可控 Git Worktree 引擎、Secret Vault Provider 解析与 Chaos Gate 12 (`internal/workspaces/gitworktree` + `cmd/agentd-hook-secret-vault` + `internal/chaos/orchestrator_controls_chaos_test.go`)**：`gitworktree` 强制校验 `allowed_workspace_roots`，支持自定义路径、外部自管 Worktree 复用（`ManagedWT=false` 永不误删）、`--detach` 无分支污染、`KEEP`/`ON_SUCCESS`/`ALWAYS` 清理策略与显式 `CleanupRunWorkspace`（含安全删分支）；`agentd-hook-secret-vault` 支持解析 `ModelProviderConfig.{api_key,headers}` 中的 `{{agentd:secret:<alias>}}` 占位符且仅在显式请求时暴露为工具环境变量；新增 Chaos Gate 12 全面验证。
- [x] **全内置驱动模型供应商与 Skill 包消费 (`internal/runtimes/{codex,claude,pi,acp,cursor}`)**：各驱动按隔离临时目录消费 `ModelProviderConfig`（`codex` 临时 `CODEX_HOME/config.toml`、`claude` `ANTHROPIC_BASE_URL/API_KEY`、`pi` 临时 `PI_CODING_AGENT_DIR/models.json`、`acp` 临时 `opencode.json` 与标准网关环境变量），绝不触碰宿主机登录态并在 `Close` 时清理；消费目录外投影 `SkillSpec`（`pi` 原生 `--skill`，其余驱动注入结构化 Skill 索引，零仓库脏文件）。
- [x] **CLI 增强、黄金 Wire 夹具 #25–#26、运维手册与零配置 Magpie 实机验收 (`internal/cli` + `testdata/wire` + `sdk/{conformance,ts,java}` + `docs/operations.md`)**：`agentd run` 补齐 worktree 控制、`--close-after-turn`、`--provider-*`、`--skill`、`--mcp` 标志，新增 `agentd workspace-cleanup` 与 `agentd cancel`；扩充三语言黄金夹具至 26 组；更新运维手册第 11 节并在隔离 `HOME` 中完成 `codex`/`claude`/`pi`/`opencode` 四驱动零手写配置直连本机 Magpie 实机验收。

---

## 十六、`v0.15.0` 交付清单（已全部完成）

- [x] **统一临时目录收口、存储 SPI、SQLite 资产台账与 `localfs` 后端 (`proto/agentd/v1` + `db/migrations/0005_*` + `internal/config` + `internal/spi` + `internal/storage/localfs` + `internal/store/sqlite`)**：新增 Profile 配置 `scratch_dir`（默认 `<data_dir>/tmp`）、`artifacts_dir`（默认 `<data_dir>/artifacts`）、`allowed_artifact_hosts`（默认空，fail-closed）与 `max_snapshot_bytes`；向后兼容新增 `ManagedArtifact`、`WorkspaceSnapshotRef`、`ArtifactTransferTarget`、`WorkspaceSpec.{snapshot_before_cleanup,restore_snapshot_id,restore_transfer,storage_driver}`、`PolicyGuardrails.{allowed_artifact_hosts,default_snapshot_before_cleanup,max_snapshot_bytes,default_storage_driver}` 与 `DaemonService.{ListManagedArtifacts,CreateWorkspaceSnapshot,RestoreWorkspaceSnapshot,ListWorkspaceSnapshots,ExportWorkspaceSnapshot,ImportWorkspaceSnapshot}`（全部严格拒绝 Scoped Run Token）；新增纯接口 `spi.ArtifactStore` / `spi.ArtifactStoreRegistry` / `spi.WorkspaceSnapshottable`、SQLite `0005` 迁移台账与零依赖 `internal/storage/localfs`（天然兼容本地盘 / NFS / 容器卷 / PVC）。
- [x] **微内核资产治理、预签名防 SSRF 传输与流式导入导出 (`internal/core` + `internal/transport` + `internal/app`)**：启动 `Reconcile` 自动清扫崩溃遗留的 `scratch_dir/{runtime-cfg,skills,staging}` 防止临时凭据滞留；`ListManagedArtifacts` 结合 SQLite 台账与真实磁盘扫描盘点全部托管目录（含自定义 `--worktree-path` 与孤儿）；扩展 `RunGC` 覆盖自定义托管 worktree、临时孤儿与过期快照；实现清理前自动快照、基于 `allowed_artifact_hosts` 白名单防 SSRF + 强制 `sha256` 校验 + 签名脱敏不落盘的平台预签名 HTTP 推拉，以及内网编排层可用的流式 Export / 分块 Import RPC，并支持 `StartRun` 按快照还原启动。
- [x] **Git Worktree 轻量快照还原与全驱动 `scratch_dir` 收口 (`internal/workspaces/gitworktree` + `internal/runtimes/{codex,pi,acp}` + `internal/pluginmgr`)**：`gitworktree` 实现 `spi.WorkspaceSnapshottable`，以临时 `GIT_INDEX_FILE` + `git bundle` 打包已提交历史及未提交/未跟踪改动（自动遵守 `.gitignore`，支持普通与 Shadow Git Worktree，防 ZipSlip 与符号链接穿越）并无损还原；将驱动临时配置、Skill 投影、Diff 索引与插件暂存目录统一收口至 Profile `scratch_dir`。
- [x] **存储运维 CLI、架构守卫扩展、Wire 夹具 #27–#28、Chaos Gate 13 与运维手册 (`internal/cli` + `internal/archtest` + `testdata/wire` + `internal/chaos` + `docs/operations.md`)**：新增 `agentd storage {list,snapshots,snapshot,import,export}`、`agentd workspace-restore` 及 `workspace-cleanup --snapshot` / `run --snapshot-before-cleanup --restore-snapshot`；`internal/archtest` 纳入 `internal/storage/*` 双向边界与安全守卫；扩充三语言黄金夹具至 28 组；新增 Chaos Gate 13 验收崩溃清扫、清理前快照回退、预签名防 SSRF/防篡改及流式导入导出，并更新运维手册第 12 节。

---

## 十七、`v0.16.0` 交付清单（已全部完成）

- [x] **全内置与外置 Runtime P0 语义一致性加固 (`internal/runtimes/{codex,claude,pi,acp,cursor,plugin}` + `internal/spi`)**：
  - `pi` 拆分轮次结束与会话关闭（空闲保活，支持多轮 `WHEN_IDLE` 与 `Compact`），并通过持久化 `SessionStoreDir` 与临时 `PI_CODING_AGENT_DIR` 解耦避免 `Close` 误删原生会话句柄文件；
  - `codex` 在 `ModelProviderConfig` 下改用 `-c` 进程内覆写（不改写宿主机 `config.toml`，同时保持 `thread/resume` 与 `thread/list` 可用）并由组合根共享 Profile `SessionStoreDir`；
  - `claude` 修正空闲关闭误判 `CANCELLED` 并尊重 `Close(ctx)` 超时，将 MCP 临时配置收口至 `ScratchDir`，对不可落实的 MCP `allowed_tools` 明确 fail-closed 拒绝（绝不静默丢弃锁定策略）；
  - `acp` 与 `cursor` 对不可应用的 `model` / `wire_api` / `headers` 显式 fail-closed 拒绝，OpenCode 区分 `openai_responses` 与 `openai_chat`，并让 ACP YAML 清单的 `envAllowlist` 与 `capabilitiesOverride.supportsResume` 真正生效；
  - `runtimes/plugin` 修正主动 `Close` 顺序为“先关远端 → 有界排空终态记录 → 再撤流”，消除关闭丢终态窗口；`spi.MaterializeSkillsIn` 保留源目录可执行脚本的属主执行位（`0700`）。
- [x] **远端安全边界、快照/GC 对账与 Docker/插件工作区清理修复 (`internal/core` + `internal/workspaces/{docker,gitworktree}` + `internal/app` + `docs/operations.md`)**：
  - `isolated_only` 强制拒绝空 `WorkspaceSpec` 绕过；
  - 本机 Profile `allowed_artifact_hosts` 明确为出网硬上限（Profile 未配置时禁止仅凭远端下发白名单放行，同时存在时取严格交集）；
  - `ListManagedArtifacts` 与 `RunGC` 纳入 `ArtifactStore` 未入账孤儿快照 blob、`gitworktree` 的 `restore-*` 托管目录，并确保 `RunGC` 尊重 `snapshot_before_cleanup` 保护（快照失败则保留工作区防丢代码）；
  - `docker.Provider` 实现标准 `spi.WorkspaceCleaner`（含归属校验），`internal/app/plugin_workspace.go` 清理失败时不提前移除会话引用，保障可重试。

---

## 十八、`v0.17.0` 交付清单（已全部完成）

- [x] **通用网关与远端执行契约及微内核 SPI (`proto/agentd/v1` + `internal/spi` + `docs/`)**：保持 100% 网关无关、VCS 无关与零业务泄漏，向后兼容追加 `FailureCode.{BUDGET_EXCEEDED,WORKSPACE_BUSY}`、`FailureDetail.{http_status,retry_after_seconds,upstream_request_id,error_type}`、`ModelProviderConfig.allow_ephemeral_api_key`、`WorkspaceSpec.write_lock_wait_seconds`、`UsageSource` / `UsageScope` 与 `UsageMetrics` 来源/口径/完整度/模型/推理/上下文占用字段；在 `internal/spi` 新增 `WorkspaceWriteKeyer`、`RepoCredentialResolver` 与通用上游 HTTP 失败分类器 `ClassifyUpstreamFailure`。
- [x] **内核锁定端点短期凭据、通用目录写租约与精准 OTel 遥测 (`internal/core` + `internal/telemetry`)**：支持锁定 `ModelProviderConfig` 在 `allow_ephemeral_api_key=true` 下安全注入每 Run 短期凭据并对未解析占位符/空凭据严格 fail-closed 拒绝；经由 `spi.WorkspaceWriteKeyer` 实现不占并发槽位的通用工作区写互斥租约；修复 `runOutcome` 用量合并与 OTel 对累计 `USAGE_REPORTED` 的重复累加 bug，并按序号去重。
- [x] **异步远端认领启动队列、私仓凭据 SPI 与工作区写锁实现 (`internal/transport` + `internal/workspaces/{localdir,gitworktree}` + `internal/config` + `internal/app`)**：将 `TunnelClient` 的 `Attach`/`Claim` 认领启动解耦到受控可取消异步队列并回传结构化 `CompleteRun` 启动失败回执（消除慢 clone 阻塞心跳与静默吞错）；`localdir` 与 `gitworktree` 实现规范路径冲突键；`gitworktree` 经由组合根消费 `spi.RepoCredentialResolver` 与可选 `repo_ca_bundle_path`（零凭据落盘/URL/argv 泄漏，fail-closed）。
- [x] **全内置驱动通用上游错误分类、诚实用量语义、黄金 Wire 夹具 #29–#30 与 Chaos Gate 14 (`internal/runtimes/*` + `testdata/wire` + `sdk/*` + `internal/chaos`)**：全部 5 个内置驱动接入通用 `spi.ClassifyUpstreamFailure` 与诚实 `UsageSource`/`UsageScope`/完整度字段，Codex 在自定义 HTTP `base_url` 下显式关闭 `supports_websockets`；扩充三语言黄金夹具至 30 组并新增 Chaos Gate 14 端到端验证。

---

## 十九、`v0.18.0` 交付清单（已全部完成）

- [x] **长任务可靠性、运行时就绪态与编排 P1 契约及持久层 (`proto/agentd/v1` + `db/migrations/0006_*` + `internal/spi` + `internal/store/sqlite` + `internal/config`)**：向后兼容追加 `FailureCode.{IDLE_TIMEOUT,INTERACTION_TIMEOUT,OUTPUT_SCHEMA_INVALID}`、`ManagedArtifactKind.{SKILL_CACHE,REPO_CACHE}`、`RuntimeAuthState` / `RuntimeQuotaWindow`、`SkillFile` / `SkillReceipt` 与 `SkillSpec.{version,bundle_transfer,files}`、`RunSpec.{idle_timeout_seconds,tool_idle_timeout_seconds,interaction_timeout_seconds,output_schema_json,strict_output_schema}`、`InteractionRequest.{timeout_seconds,expires_at,timeout_action}`、`WorkspaceDiffStats` / `StructuredOutputResult` / `RecoveryHandoff` 及 `RunGCResponse.{pruned_repo_caches,pruned_skill_caches}`；落地 SQLite `0006` 迁移、`spi.MaterializeSkillsWithOptions` 多文件内联与确定性 SHA-256 回执、`spi.WorkspaceRepoCache{Lister,Pruner}`、并行 `RuntimeRegistry.ProbeAll` 及 Profile `heartbeat_probe_level` / `heartbeat_probe_interval_seconds` / `log_file` 配置。
- [x] **微内核停滞看门狗、交互 TTL、远端 Skill 缓存同步、Diff 统计、Schema 验收与恢复交接 (`internal/core`)**：落地工具与交互感知停滞看门狗（活跃工具调用按配置切换或暂停、等待审批暂停）与交互请求级 TTL（WAL 写入截止时间，超时自动拒绝或中止）；实现 `.tar.gz`/`.zip` 远端 Skill 包防 SSRF / 防 ZipSlip / SHA-256 校验与内容寻址缓存同步、清理前结构化脱敏 `diff_stats`、纯 Go `output_schema_json` 校验与四类结构化崩溃恢复交接 `RecoveryHandoff`。
- [x] **全驱动细粒度认证状态、心跳实时就绪快照与裸仓 TTL/GC (`internal/runtimes/*` + `internal/transport/tunnel_*` + `internal/workspaces/gitworktree`)**：全部 5 个内置驱动与插件规范上报 `RuntimeAuthState`/`ProbeError`/`ProbedAt`（Codex 兼容解析 `account/read` 可选配额窗口，Cursor 如实上报 `NOT_PROBED`）；`TunnelClient.heartbeat()` 通过非阻塞后台缓存周期上报 `HeartbeatRequest.runtimes`；`gitworktree` 实现裸仓缓存盘点与 TTL/GC（严格保护仍有关联工作树的裸仓）。
- [x] **Daemon 运维 CLI、跨语言黄金 Wire 夹具 #31–#34、运维手册与 Chaos Gate 15 (`internal/cli` + `testdata/wire` + `sdk/*` + `docs/operations.md` + `internal/chaos`)**：新增 `agentd daemon status` / `logs`（含 Profile 私有 10 MiB 轮转日志）、`run`/`status`/`gc`/`runtime list` 视图增强；扩充 Go / TS / Java 三语言共享黄金夹具至 34 组；更新运维手册第 14 节并落地 Chaos Gate 15 全链路混沌验收。

---

## 二十、`v0.18.1` 交付清单（已全部完成）

- [x] **通用上游 HTTP 失败分类与 Pi 驱动补全 (`internal/spi/failure.go` + `internal/runtimes/diagnostics.go` + `internal/runtimes/pi/records.go`)**：识别 `401:`/`402:`/`429:`/`5xx:` 裸状态前缀（防端口/时间戳/行号误判），解析 `extra_fields.{error_type,request_id,status_code,retry_after}` 与通用凭证失效/限流信号，并保留 Pi 原始错误文本使 `401`/`402`/`429` 完整产出结构化 `FailureDetail`。
- [x] **Claude Code `401` 认证重试死循环快速失败收敛与 `402` 证据清理 (`internal/runtimes/claude/{protocol,session,delivery}.go`)**：在连续两次不可重试 `401 / authentication_error` 且无进展后有界结束当前轮次并回收子进程（不误杀 `429`/`503` 重试恢复与多轮会话），移除 `is_error=true` 帧上的冗余 `success` 前缀。
- [x] **CLI `--close-after-turn` 失败自动关闭与 Pi / OpenCode 零明文凭据配置 (`internal/cli/{run,watch}.go` + `internal/runtimes/{pi,acp}/provider.go` + `docs/operations.md`)**：首轮成功或失败后均关闭 keep-alive 会话并保留原始错误；Pi（`${AGENTD_PI_API_KEY}` / `${AGENTD_PI_HEADER_<N>}`）与 OpenCode（`{env:AGENTD_OPENCODE_API_KEY}` / `{env:AGENTD_OPENCODE_HEADER_<N>}` + JSON/花括号安全转义）全面改为子进程环境引用凭据，零明文密钥写入临时配置文件；在运维手册 14.6 节补充跨 CLI Token 统计口径与网关权威计费说明。

## 二十一、守护进程长期运行可靠性

- 轮询命令的远端回执与命令去重结果在同一 SQLite 事务中登记，允许终态和进程恢复后补送。只重放既有结果，不重复调用驱动。
- 宿主交互支持断开后重新读取同一条未决请求，重复提交相同命令返回已保存回执。限时请求在时限结束后不能被人工或自动钩子重新批准。见[宿主交互验收](host-interactions.md)。

- 同机不同 Profile 的监听、控制面连接、本地日志与 WAL 相互隔离。断连重连后按各自的已确认游标续传。`GetStatus` 允许回读守护进程生效的心跳探测级别，`connect` 对比期望值提示重启。详见[协议](protocol-v1.md)及[运维手册](operations.md)。

- 记录载荷先脱敏再按字段限长，按周期复用 `RunGC` 回收托管存储，`doctor --explain-config` 展示生效值和配置来源。

- TypeScript 与 Java 直连示例通过同一套回环测试验证入网、默认模型、单轮临时工作区和事件续读。直连订阅同时指定任务和流时，服务端先核对归属，防止混用不同任务的游标。详见[多语言接入指南](sdk-guide.md)。
- 运行时退出与任务完成使用独立事件。内核确认的 `RUN_TERMINAL` 是结束订阅的依据，旧数据按原序号回放到最后一条记录。

- 仓库读写授权按规范化远端、用途和过期时间隔离。只允许本机操作员向明确授权的分支推送已完成任务的既有提交。推送后回读远端 SHA，评审与合并流程留在控制面。

## 二十二、`v0.20.0` 交付验收

- 工作区命令及取消路径验收进程退出和进程组清理的时序差异。主进程已退出但仍有后代时保留未确认状态，最后一个成员离开后可在限定时间内核实回收。
- 验收多轮交互的请求标识、自动决策排队和迟到回执。宿主按不透明请求标识应答，内置驱动隔离前后两次使用相同原生编号的不同请求。自动决策按运行限制并发，原截止时间和人工处理通道保持有效。
- 任务使用托管目录时按实际路径取得独占写租约。手工清理与推送在锁内确认当前所有者，旧任务不得删除已交接的目录。准备失败时，未获得写租约的一方不得清理已有托管目录。
- 升级验收按任务记录的最新序号补读旧客户端提前结束的部分，核对原始记录及新版对驱动退出事件的展示。候选程序重启后应保持身份、历史和原有本机认证，恢复备份后用旧客户端逐条核对。
- 命令回执须跨断网、重启、租约更替和历史回收保留原始投递绑定。允许按策略回收旧任务和事件，仅延迟删除还待确认的脱敏命令结果。升级时仅继承已有队列，不重放已结算的历史命令。
- 崩溃对账须恢复已观测用量及最后一段上下文。未上报仍为未知，长流或未完成的轮次不得标为已完整计量。
- 不同任务和命令标识的生命周期操作互不阻塞。等待同一标识的启动或命令支持取消，同一目录的竞争仍按工作区写租约处理。
- 候选包与发布包以完整 Git 提交号和 SHA-256 清单关联。五个目标均校验可执行文件内的提交、系统和架构。正式发布前重新打包的归档须与通过升级测试的归档逐字节相同，沿用候选的 SPDX 物料清单。手动演练运行相同比对，不发布。
- 原生系统门禁实际启动候选守护进程。Windows 默认命名管道与认证回环 TCP 分别执行，Unix 验证本地套接字与回环。检查子进程退出及审批中断恢复，缺失或跳过关键用例均视为失败。

## 二十三、运行时互操作性验收

- 规范主会话上下文、模型切换、子任务路径与工具终态。实时与 WAL 重放使用同一口径。
- 用隔离的 CLI 回环区分 MCP 注册和实际调用，记录版本、工具回执和不支持项。
- 提供 SDK 会话观察视图，保留协商后的能力、父子归因与终态。应用层负责判定业务结果。

## 二十四、0.22.0 开发目标

- 锁定 HTTP MCP 服务可按 Run 从启动 Hook 接收独立 Bearer 凭据。验证并发隔离、未注入时拒绝启动和冷启动边界。

集中验收原生清单发现、按历史轮次分叉、MCP 证据和 SDK 观察视图。对照测试记录 CLI 版本、模型来源、平台和实际执行结果。未支持或未实测的组合独立列出。开发期间使用同一开发版本。
- 空闲会话支持经原生读回验证的推理档位切换。

## 二十五、原生协议覆盖（0.22.0-dev）

新入口通过独立 ID 显式选择。保留既有 ACP 预设和 Cursor print 驱动。按运行时分开验证原生握手、工具权限、提示、会话恢复和退出。外部 SDK 不打入主程序，不把未验证的路径列为可用。

沿用 0.22.0-dev 集中补齐 Bottega、Muse、Droid 与 Qoder 原生会话。验收分为内置驱动协议回归、官方进程握手、本地模型回环与真实推理。宿主只选择显式配置的运行时，探测不得发起推理。

OpenCode 的显式 ask 模式补充真实 CLI 回环，使用模拟模型和 MCP 服务的调用计数、工具回执验证批准、拒绝及冷恢复。仅看到 Code Mode 的 execute 事件不能视为完成审批。

## 本机宿主接入（0.22.0-dev）

个人专用进程可显式启用动态工作目录授权。新增和撤销授权不重启进程，不打断已有 Run。Go 宿主 SDK 负责连接、受控启动、就绪检查和自有子进程回收。基础清单和深探测分开调度，支持按驱动增量返回。接入验收覆盖同一进程中连续授权、重启后权限范围、并发启动和超时降级。

本机 Go SDK 增加会话入口和可运行的最小客户端。接入方只选择项目、运行时和模型，SDK 处理授权范围、首次启动、后续输入、交互应答、命令回执、事件重连与终态。验收使用隔离的个人 Profile、离线 ACP 进程和可中断的事件流。

桌面端从 GetRun 和 ListRuns 读取统一的会话活动状态，验证多轮空闲、后续输入、人工交互、停止和恢复。保持既有 RunState、WAL 和兼容客户端语义。

### 运行时服务档位
模型目录按模型报告优先服务支持。运行请求显式选择，默认不覆盖运行时设置。服务档位与推理强度独立。

活动会话在每轮结束后仍可读取最近的根级上下文用量，无需关闭运行。

交互式模型目录读取可独立于账号和配额诊断，单次和流式请求共享契约与独立的缓存范围。

### 上下文占用补齐
`GetRun` 可在事件流未上报上下文占用时通过可选 `spi.ContextUsageReader` 只读补齐真实原生窗口统计（如 DSH ACP 本地 `session_projcache`），保留既有有效用量并严格校验目录、符号链接、版本、大小、数值与当前 Run 时间窗边界（无跨 Run 全表扫描）。

### 空闲会话按轮换模
新增本机独立 RPC `DaemonService.DeliverModelInput` 与可选驱动接口 `spi.ModelInputSession`，在本地空闲且无排队、无交互的持续会话上直接切换模型并投递 `WHEN_IDLE` 输入，避免重启 CLI 进程。严格隔离暖池配置绑定、自定义/受限 `model_provider` 与远程受控会话，复用既有命令闸门、幂等、Hook、WAL echo 关联与脱敏链路，并把 `turn_model` 原子持久化到 `USER_INPUT` 事件及 `runs.interaction_policy_proto`（保留初始 `model` 与全部非模型策略字段）。

### 本地缓存模型预览
本机 `ProbeRuntimes` / `StreamRuntimeProbes` 支持显式 `PROBE_LEVEL_LOCAL` + `catalog_only` 只读模型预览（不影响 `ACCOUNT`、`UNSPECIFIED` 或既有 `MODELS` 语义）。`spi.RuntimeRegistry` 按 `(id, level, catalogOnly)` 严格隔离 `LOCAL` 与 `LOCAL + catalogOnly` 缓存，仅保留合法 `PARTIAL` 预览并受短期 TTL（15 秒）限制，避免原生缓存预览泄漏到普通 `LOCAL` 探测或远程心跳。

### 持续对话中断

增加本机 InterruptTurn。中断调用方看到的根轮次并保留已接受的排队输入。沿用原命令去重、执行锁和回执存储。保留 AbortRun 的已有行为。

排队回执可通过 USER_INPUT 的 queued 属性关联根轮次的 input_id，支持重连后还原排队消息的显示顺序。

### 新会话进程准备

本机可按需提前启动内置驱动的空进程并完成握手。只服务显式允许的全新本机隔离会话，不改变已有会话复用、远端派单、执行权限或回放行为。先覆盖内置 DSH 与 Codex。

### 本机首段正文与旧配置兼容

允许已同步的 DSH 旧配置在保持文件原样的情况下启动与准备。支持内置驱动把可见正文的临时快照交给已认证的本机宿主。正式事件、恢复与远端传输语义保持不变。

### 本机工作区写入与保留目录的回收

个人客户端可以为受管工作区明确请求并核验写入权限。审批和文件系统策略相互独立。支持手动移除已结束、仍由该会话持有且没有本地内容变化的工作树。默认策略、远端派单权限和分支均不改变。

### 本机独占对话的上下文输入

为新启动的本机对话接收有界参考文字，与用户本轮输入分别处理。保持普通输入和原生恢复路径，避免回放重复历史。

### 本机待发送输入
首批在持有本地待发送队列的驱动中实现按快照修改、撤回和相邻换位。只操作尚未开始的输入，不改写已执行的轮次，不向共享会话承诺本地队列控制能力。验收覆盖与出队并发、旧快照、重复命令和历史回放。

### 个人节点并发配置
本机操作员可读取和调整独立任务的总上限。只对未接入控制面的个人节点开放。更新与启动预留互斥，保留正在运行的任务，重启沿用已保存数值。

本机运行完成一轮后，空闲但可继续追问的会话保留在本机以便快速恢复，但不占用新的运行名额。远程控制面派发或持有租约的运行、尚未完成首轮的运行，以及正在启动、执行、存在未完成工具调用或子任务、等待用户处理、存在待投递或待落盘输入、停止中的会话继续计入并发。释放名额不会删除工作树或历史记录。
