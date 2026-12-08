# agentd 协作宪法与工程红线（AGENTS.md）

> **任何人类工程师与 AI Agent 在修改本仓库代码前，必须先完整阅读本文档。**
> `agentd` 是一个 **Apache-2.0 开源、100% 业务无关、纯原生 Go 静态单二进制（`CGO_ENABLED=0`）的通用 AI Agent 执行微内核守护进程、CLI 与多语言 SDK**。
> 绝大多数红线已由 `internal/archtest`（Go AST 自动化守卫）、`buf lint` 与 CI 强制拦截。**严禁通过放宽、跳过或注释 `internal/archtest` 来让检查通过。**
>
> **必读配套文档**：
> - [docs/ROADMAP.md](docs/ROADMAP.md)（阶段范围与严禁越界的 **Non-Goals**）
> - [docs/CONVENTIONS.md](docs/CONVENTIONS.md)（成熟框架白名单、禁用轮子/禁用库清单、编码与提交规范）
> - [docs/architecture.md](docs/architecture.md) · [docs/protocol-v1.md](docs/protocol-v1.md) · [docs/driver-spec.md](docs/driver-spec.md)

---

## 一、沟通与规格先行（Spec-Driven）

1. **先看 Spec，再写代码**：新增协议 RPC、调整 `RecordEnvelope` / 状态机语义、新增扩展 SPI 或调整 SQLite 表结构前，必须先更新 `docs/` 对应规格文档与 [docs/ROADMAP.md](docs/ROADMAP.md)。
2. **严守阶段范围**：禁止私自塞入 [docs/ROADMAP.md](docs/ROADMAP.md) 中明确列出的 **Non-Goals**（例如内置 Node.js 运行时、引入 Redis/Kafka/PostgreSQL、塞入业务控制面概念或 UI 后台）。
3. **优先使用成熟开源框架**：严禁手写已被白名单成熟框架解决的基础设施（详见 [docs/CONVENTIONS.md](docs/CONVENTIONS.md)）；严禁擅自引入黑名单依赖或 CGO 依赖。

---

## 二、不可违背的 10 条微内核与工程红线（`internal/archtest` 强制守卫）

1. **契约单一事实源（Zero Drift）**：
   - `proto/agentd/v1/*.proto` 是全部 Go / Java / TypeScript SDK 的唯一事实源，每个 `.proto` 必须声明 `go_package`、`java_package`、`java_multiple_files = true` 且通过 `buf lint`。
   - **严禁手改** `sdk/go/agentd/v1/*`、`sdk/ts/src/gen/*`、`internal/store/sqlite/sqlcgen/*`。修改 `.proto` 或 `db/` 后必须执行 `make generate` 并提交生成物。
2. **纯洁微内核（True Micro-Kernel）**：
   - `internal/spi` 是纯接口与注册表层，**严禁** import `core`、`runtimes/*`、`workspaces/*`、`transport`、`store/*`、`app`、`database/sql`、`modernc.org/sqlite`、`connectrpc.com/connect`。
   - `internal/core` 必须 **100% 与具体 Runtime、Workspace、Transport、SQL 无关**，仅依赖 `internal/spi`、Protobuf 生成类型与 Go 标准库。
   - **严禁**在 `internal/core`、`internal/transport`、`internal/store/sqlite` 中硬编码具体插件名分支（如 `switch runtimeID` 或比较 `"codex"` / `"claude"` / `"opencode"` / `"git_worktree"`），一律走 `spi.RuntimeRegistry` 与 `spi.WorkspaceRegistry` 动态派发。
3. **自治插件绝对隔离**：
   - `internal/runtimes/<A>` **严禁** import 兄弟插件 `internal/runtimes/<B>`、`internal/core`、`internal/transport`、`internal/store/*`、`database/sql`。
   - `internal/workspaces/<A>` **严禁** import 兄弟插件 `internal/workspaces/<B>`、`internal/runtimes/*`、`internal/core`、`internal/transport`、`internal/store/*`、`database/sql`。
   - 所有插件与注册表的装配**唯一收口在组合根** [internal/app/runtime.go](internal/app/runtime.go)。
4. **零控制面业务泄漏（Zero Domain Leakage）**：
   - `proto/` 与 `internal/` 中**严禁**出现 `devforge`、`workitem`、`work_item`、`release_channel`、`sprint`、`squad`、`aerok` 等特定业务平台词汇；业务关联一律通过不透明 `correlation_ref` 与 `metadata` 透传。
5. **单一持久层（Pure-Go SQLite WAL Only）**：
   - `internal/store/sqlite`（`modernc.org/sqlite` + `sqlcgen`）是唯一生产持久层；**严禁**新增并行 `MemoryStore`；**严禁**使用需要 CGO 的 `mattn/go-sqlite3`。
   - `db/migrations/` 迁移文件必须严格连续编号（`0001_...`、`0002_...`），**严禁**在 SQL 中写死 `CHECK (runtime_id IN (...))` 或 `CHECK (workspace_mode IN (...))`。
   - `db/queries/*.sql` 中所有 `:many` 查询**必须显式带 `LIMIT`**，禁止无界查询。
6. **强制安全底线（Fail-Closed & Zero Shell Injection）**：
   - 内核 `core.Redactor` 永远作为 `RecordEnvelope` 管道不可绕过的第一道 Hook，敏感凭据落盘与出网前强制脱敏。
   - `internal/runtimes/*` **严禁**通过 `sh -c` / `bash -c` / `cmd /c` 拼接执行外部命令（一律参数数组直调 `exec.Command` + `internal/procgroup` 进程组隔离回收）。
   - 外置 `hashicorp/go-plugin` 插件在配置 `plugin_sha256_allowlist` 时必须 fail-closed 强校验 SHA-256。
7. **受控并发与分阶段优雅排空**：
   - 禁止在核心服务中派生不受控的野生 `go func()`；所有长驻协程必须由 `sync.WaitGroup` + `context.CancelFunc` 跟踪，并在 `internal/app/runtime.go` 按 **停入口/隧道 → `Kernel.Shutdown` 排空 → 关外置插件 → 关 SQLite** 顺序收尾。
   - 禁止将 `context.Context` 存为结构体字段。
8. **类型纪律与体量上限**：
   - `internal/spi`、`internal/core`、`internal/transport` **严禁使用 `map[string]any`**，一律强类型结构体。
   - 非测试 `.go` 文件上限 **450 行**（`internal/runtimes/*` 协议驱动文件上限 **900 行**）；**严禁**按迭代命名杂物文件（如 `v1_*.go`、`phase2_*.go`、`temp_*.go`）。
9. **纯静态单二进制与 Clean-Room 许可红线**：
   - 全仓严禁 `import "C"`（必须始终保持 `CGO_ENABLED=0` 可交叉编译 macOS / Linux / Windows）。
   - 全仓采用 **Apache-2.0**；**严禁**复制粘贴任何带商业嵌入/第三方托管限制条款仓库（如 `multica` 源码与测试夹具）的代码，所有 Driver 必须对照上游公开协议与 Apache-2.0 规范做 **Clean-Room 独立实现**。
10. **提交前全量门禁（Definition of Done）**：
    - 任何改动完成前，必须全部通过：
      ```bash
      make lint-proto
      make generate
      make test      # Go (-race 含 internal/archtest) + TS SDK typecheck + Java 17 Maven 编译
      make build     # CGO_ENABLED=0 静态二进制编译验证
      ```

---

## 三、标准扩展 Playbooks（新增能力必按此路线）

### Playbook A：新增内置 Runtime 协议族（如 `myproto`）
1. 新建 `internal/runtimes/<family>/driver.go` 实现 `spi.RuntimeDriver` 与 `spi.RuntimeSession`（配合 `internal/procgroup` 进程组回收与 `req.Host` 动态密钥注册）。
2. 在 [internal/app/runtime.go](internal/app/runtime.go) 加 **1 行** `reg.MustRegister(<family>.New(...))`。
3. 编写对应单测。**零改动 `internal/core`、`internal/transport`、`internal/store/sqlite` 与 SQL 迁移。**

### Playbook B：新增 Workspace / 沙箱 Provider（如 `docker`、`devcontainer`、`microvm`）
1. 新建 `internal/workspaces/<driver>/provider.go` 实现 `spi.WorkspaceProvider`。
2. 在 [internal/app/runtime.go](internal/app/runtime.go) 加 **1 行** `reg.MustRegister(<driver>.New(...))`。
3. 如需新模式枚举，先在 `proto/agentd/v1/common.proto` 追加枚举值并运行 `make generate`。**零改动 `internal/core` 与 SQL 迁移。**

### Playbook C：零代码接入新 ACP Agent
- 直接在 `~/.agentd/runtimes.d/<name>.yaml` 编写 `RuntimeManifest`（`protocolFamily: acp`），无需修改一行 Go 代码。

### Playbook D：编写多语言外置插件（Go / TS-Node / Python / Rust）
- 驱动插件：实现 `agentd.v1.DriverPluginService`（握手 `AGENTD_DRIVER_PLUGIN=agentd-v1-driver-spi`），放至 `~/.agentd/plugins/agentd-driver-<name>`。
- 工作区插件：实现 `agentd.v1.WorkspacePluginService`（握手 `AGENTD_WORKSPACE_PLUGIN=agentd-v1-workspace-spi`），放至 `~/.agentd/plugins/agentd-workspace-<name>`。
- 生命周期钩子插件：实现 `agentd.v1.HookPluginService`（握手 `AGENTD_HOOK_PLUGIN=agentd-v1-hook-spi`），放至 `~/.agentd/plugins/agentd-hook-<name>`；或编写轻量声明式 `~/.agentd/hooks.d/<name>.yaml`。所有插件均需实现标准 `grpc.health.v1.Health` 并声明 `api_version = "1"`。

### Playbook E：接入可观测性 / 审计 / 策略拦截
- 生命周期监听订阅 `spi.EventBus`；逐条记录检查实现 `spi.RecordHook` 并在 [internal/app/runtime.go](internal/app/runtime.go) 传入 `core.NewKernel(...)`（内核脱敏始终先执行）。
