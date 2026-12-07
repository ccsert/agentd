# agentd 工程规范与开发约定（CONVENTIONS）

> 本文件作为 [AGENTS.md](../AGENTS.md) 的执行细则，明确「允许用的成熟框架」、「禁止造的轮子与禁用依赖」以及 Go / Protobuf / SQLite / SDK / Git 规范。

---

## 1. 成熟开源框架白名单（优先复用，严禁重复造轮子）

| 领域 | 指定成熟框架 | 严禁替代做法 |
|---|---|---|
| Protobuf 契约与生成 | `buf`（锁定在 `tools/go.mod`）+ `protoc-gen-go` + `protoc-gen-connect-go` + `protoc-gen-go-grpc` + `@bufbuild/protoc-gen-es` + Maven `protobuf-maven-plugin` | 禁止手写 DTO、禁止强依赖云端 BSR 导致离线无法生成 |
| RPC 服务端与客户端 | `connectrpc.com/connect`（Go）+ `grpc-java`（Java）+ `@connectrpc/connect`（TS） | 禁止为长轮询/Web 再手写第二套裸 JSON HTTP 协议 |
| ACP 协议族 | `github.com/coder/acp-go-sdk`（Apache-2.0） | 禁止手写 ACP JSON-RPC 2.0 握手与帧编解码 |
| Host MCP Server | `github.com/modelcontextprotocol/go-sdk`（官方 SDK） | 禁止手写 MCP Streamable HTTP / stdio 协议 |
| 进程外多语言插件 | `github.com/hashicorp/go-plugin`（gRPC 模式） | 禁止自研跨进程插件握手、健康检查与生命周期协议 |
| 本机持久化与 WAL | `modernc.org/sqlite`（纯 Go WAL）+ `sqlc` | 禁止手写 JSONL 文件 WAL / 自定义崩溃恢复；禁止 CGO `mattn/go-sqlite3`；禁止重型 ORM |
| CLI 与多源配置 | `github.com/spf13/cobra` + `github.com/knadh/koanf/v2` | 禁止引入带全局状态的 `spf13/viper` |
| OS 守护进程自启 | `github.com/kardianos/service` | 禁止手搓三端 `plist` / `systemd` / Windows 注册表模板（除非 `kardianos/service` 确有缺口并经评审） |
| 本机凭据安全存储 | `github.com/zalando/go-keyring`（无桌面环境自动降级 `0600` 文件） | 禁止明文把令牌写进 `config.yaml` 或环境变量日志 |
| 退避重连与并发 | `github.com/cenkalti/backoff/v4` + `golang.org/x/sync/errgroup` | 禁止手写无抖动 `for { time.Sleep(...) }` 重连死循环 |
| 日志与主键 | Go 标准库 `log/slog` + `github.com/google/uuid`（优先 `uuid.NewV7()`） | 禁止引入多余第三方日志框架（如 logrus/zerolog）或非标准 UUID |

---

## 2. 禁用依赖与禁用模式黑名单（由 `internal/archtest` 自动拦截）

以下依赖一旦出现在 `go.mod` 中，CI 将直接失败：
- `github.com/mattn/go-sqlite3`（破坏 `CGO_ENABLED=0` 跨平台静态构建）
- `github.com/spf13/viper`（全局状态污染 + 依赖臃肿，统一用 `koanf/v2`）
- `github.com/multica-ai/multica`（受商业嵌入/托管附加许可证限制，严禁引入或抄袭代码）
- `gorm.io/gorm`（黑盒 ORM，统一用 `sqlc` + 原生 SQL）
- `github.com/redis/go-redis`、`github.com/segmentio/kafka-go`、`github.com/gin-gonic/gin`、`github.com/labstack/echo`（违背零外部中间件与 `connect-go` 标准）

---

## 3. Go 编码规范

1. **Go 版本与工具链**：Go 1.26+；所有代码生成工具统一通过 `go tool -modfile=tools/go.mod` 管理，绝不污染主 `go.mod`。
2. **上下文传播**：所有 I/O、Kernel、Store、Driver、Workspace 方法第一个参数必须为 `ctx context.Context`；**严禁**在任何 `struct` 中存储 `context.Context` 字段。
3. **错误处理**：
   - 使用 `fmt.Errorf("action: %w", err)` 保留错误链；
   - 向上暴露到协议层的失败必须映射为 `agentdv1.FailureCode` + `FailureDetail`，禁止迫使控制面用正则解析 stderr 字符串。
4. **并发与资源清理**：
   - 任何启动子进程的代码必须调用 `procgroup.Configure(cmd)`，并在退出/取消路径调用 `procgroup.Terminate(cmd, grace)` 回报明确的 `CleanupState`；
   - 所有后台协程必须纳入 `sync.WaitGroup` 管理并响应 `ctx.Done()`。
5. **文件体量与命名**：
   - 非测试 `.go` 文件不超过 **450 行**（`internal/runtimes/*` 协议实现不超过 **900 行**）；
   - 按稳定职责命名（`driver.go`、`session.go`、`protocol.go`、`kernel.go`、`stream.go`），禁止 `v1_*.go`、`phase2_*.go`、`helper2.go` 等临时命名。
6. **单测要求**：
   - 单元测试使用 `t.TempDir()` 与真实 `sqlite.Open(...)` 验证持久层与状态机，避免手造脆弱的全局 `MemoryStore`；
   - 运行时协议测试采用假子进程（fake stdio binary / pipe）覆盖正常流、中断、崩溃、Steer 竞态与恶意大帧截断。

---

## 4. Protobuf (`proto/agentd/v1`) 演进纪律

1. 每个 `.proto` 必须声明：
   ```protobuf
   option go_package = "agentd.dev/agentd/sdk/go/agentd/v1;agentdv1";
   option java_multiple_files = true;
   option java_outer_classname = "<Name>Proto";
   option java_package = "dev.agentd.v1";
   ```
2. 已发布字段**永不复用字段号、永不修改字段类型**；废弃字段必须标记 `reserved`。
3. 所有枚举必须以 `<ENUM_NAME>_UNSPECIFIED = 0` 作为零值，并通过 `make lint-proto`（Buf STANDARD）。
4. 修改 `.proto` 后必须执行 `make generate && make test` 验证 Go / TypeScript / Java 三端同时编译通过。

---

## 5. SQLite WAL (`db/`) 纪律

1. 迁移文件严格按 `0001_<name>.sql`、`0002_<name>.sql` 递增，语句必须幂等（`CREATE TABLE IF NOT EXISTS` / `CREATE INDEX IF NOT EXISTS`）。
2. `db/queries/*.sql` 中所有 `:many` 查询必须显式带 `LIMIT ?`，防止大表全量加载 OOM。
3. 严禁把具体 runtime ID 或 workspace mode 枚举写死在 SQL `CHECK (...)` 中。

---

## 6. 版本管理与 Pre-1.0 锁定规则

1. **单一版本事实源**：仓库根目录 [`VERSION`](../VERSION) 是唯一版本事实源，通过 `scripts/version` 自动同步到 `internal/version/version.go`、`sdk/ts/package.json`、`sdk/java/pom.xml`、`examples/java-direct-client/pom.xml` 与 `make build` 的 `-ldflags`。
2. **自动升级命令**：
   - `make version-check`：校验版本一致性（已纳入 `make verify` 与 `internal/archtest`）；
   - `make version-bump PART=patch|minor|dev|release`：自动递增版本号并同步全部清单；
   - `make version-sync`：按 `VERSION` 强制对齐全部清单。
3. **Pre-1.0 强保护**：在用户明确确认发布 GA 前，版本号**严禁升级至 `>= 1.0.0`**（`scripts/version` 与 `internal/archtest.TestVersionConsistencyAndPre1Guard` 均会硬拦截 `major >= 1`）。

---

## 7. Git 提交与 PR 检查清单

- 提交信息遵循 Conventional Commits：`feat(codex): ...`、`fix(sqlite): ...`、`proto(v1): ...`、`docs(arch): ...`、`test(chaos): ...`。
- 单次 PR 聚焦单一主题；修改 `.proto` 或 `db/` 必须附带 `make generate` 生成物。
- PR 合并前自检：
  1. 是否引入了 `internal/archtest` 例外或删减？——**必须为否**。
  2. 是否跑通 `make verify && make build`（含 `lint-proto`、`version-check`、`check-drift`、`test`）？——**必须为是**。
  3. 是否存在未跟踪的 `go func()` 或未通过 `procgroup` 回收的子进程？——**必须为否**。
