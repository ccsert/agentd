# agentd 协议与多语言 SDK 规格说明书（`agentd.v1`）

> **唯一事实源**：[`proto/agentd/v1/`](../proto/agentd/v1)  
> **工具链**：Buf v2（`buf lint` + `buf breaking`）+ `protovalidate`  
> **生成目标**：Go (`connect-go`)、Java (`grpc-java`)、TypeScript (`connect-es` / `protobuf-es`)

---

## 1. 协议分层：三组清晰分离的 gRPC / Connect 服务

`agentd.v1` 将通信契约拆分为三组职责正交的服务，均由同一套 Protobuf 消息模型支撑：

| 服务 | 文件 | 方向与传输 | 消费方 |
|---|---|---|---|
| **`ControlPlaneService`** | [`control_plane.proto`](../proto/agentd/v1/control_plane.proto) | `agentd` → 控制面（主动出站 HTTP/2 Connect/gRPC，支持 HTTP/1.1 长轮询兜底） | DevForge、Java/Spring Boot 平台、任意第三方控制面 |
| **`DaemonService`** | [`daemon.proto`](../proto/agentd/v1/daemon.proto) | 本机客户端 → `agentd`（UDS / Named Pipe / Loopback HTTP+Bearer） | `agentd` CLI、本地脚本、桌面 IDE/应用 |
| **`DriverPluginService`** | [`driver_plugin.proto`](../proto/agentd/v1/driver_plugin.proto) | `agentd` → 外置插件进程（`hashicorp/go-plugin` 本地 gRPC） | 社区/第三方非内置 Driver（Go/TS/Python/Rust，如可选 OAR Bridge） |

### 多协议零代理互通
- Go 服务端与客户端采用 **`connect-go`**，同一个 HTTP handler 同时原生处理 **Connect（HTTP/1.1 + HTTP/2 JSON/Binary）**、**标准 gRPC（HTTP/2）** 与 **gRPC-Web**。
- Java / Spring Boot 控制面直接使用标准 **`grpc-java`** 即可无代理双向流对接 `agentd`。
- TypeScript / Web / Node 客户端使用 **`@connectrpc/connect`** + **`@bufbuild/protobuf`**，可直连后端或本地 Loopback。

---

## 2. 无损单流模型：`RecordEnvelope`

严格采用「**控制帧与原生帧共用同一单调序号，投影不损原始证据**」原则（参考 OAR Apache-2.0 Record Stream 规范）：

```text
RecordEnvelope {
  stream_id          : string       // 单次底层 Runtime 进程打开的唯一流 ID
  seq                : uint64       // 流内严格从 1 开始单调递增，幂等键 = (stream_id, seq)
  observed_at        : Timestamp    // agentd 观测时间（UTC）
  session_id         : string       // 逻辑会话 ID
  run_id             : string       // 逻辑运行 ID
  turn_id            : string       // 逻辑轮次 ID（如已进入 Turn）
  native_session_id  : string       // 底层 CLI 原生会话句柄（可选）
  agent_path         : []string     // 空数组 = 根 Agent；["call_123", ...] = 子代理归因路径
  span_id            : string       // 工具调用 / 子步骤关联 ID（可选）
  redacted           : bool         // 是否已触发密钥脱敏改写
  payload            : oneof {
    control_event    : ControlEvent // 生命周期、输入投递回执、能力声明、用量、终态、错误
    semantic_event   : SemanticEvent// 标准化投影：思考/文本增量、工具调用/结果、子代理边、审批请求
    native_frame     : NativeFrame  // 原始脱敏后的原生线协议帧（JSON/Bytes），供审计与高保真回放
  }
}
```

### 关键不变量
1. **幂等写入**：控制面按 `(stream_id, seq)` 主键/唯一索引执行 `INSERT ... ON CONFLICT DO NOTHING`，并返回已连续落盘的最大 `acked_seq`。
2. **Resume != Replay**：底层 CLI 原生 `resume` 只保证模型上下文续接，不保证重放历史事件；完整历史回放永远由 `agentd` WAL 与控制面持久化流负责，重开进程开启新 `stream_id` 并通过 `parent_stream_id` 串联。
3. **归因诚实性**：Runtime 无法可靠区分父子代理时，能力快照声明 `ATTRIBUTION_TIER_OPAQUE`，绝不靠正则猜文本伪造 `agent_path`。

---

## 3. 诚实能力声明与 `Deliver` 投递原语

### 3.1 分层探测（`ProbeLevel`）
避免一次探测引发意外联网或启动重型进程：
- `PROBE_LEVEL_LOCAL`：仅探测本机可执行文件是否存在、版本号与静态能力基线（零联网、低延迟）。
- `PROBE_LEVEL_ACCOUNT`：检查本机 CLI 登录/认证态与账号配额（可能联网或刷新令牌，需显式请求）。
- `PROBE_LEVEL_MODELS`：拉取可用模型与 effort/reasoning 选项列表（可能拉起短时子进程）。

### 3.2 显式 `Deliver` 模式（取代模糊的 `send`）
调用方向正在运行或空闲的会话发送新消息（包括**跨同事接管后的发言**）时，必须显式声明 `DeliveryMode` 与 `sender_actor`（不透明发言人标识与元数据）：

| `DeliveryMode` | 精确语义 | 明确回执状态 |
|---|---|---|
| `DELIVERY_MODE_NOW` | 尝试通过原生 `steer` 立即注入当前运行中的 Turn；若底层不支持 `steer` 或当前无活跃 Turn，**直接诚实拒绝**而不静默降级 | `INJECTED` / `REJECTED_UNSUPPORTED` / `REJECTED_NO_ACTIVE_TURN` |
| `DELIVERY_MODE_AFTER_TURN` | 若忙碌则排入下一轮队列，空闲时立即开启新 Turn；标注队列是原生持久化还是 `agentd` 本地 WAL 托管 | `STARTED` / `QUEUED_NATIVE` / `QUEUED_LOCAL_WAL` |
| `DELIVERY_MODE_WHEN_IDLE` | 仅当会话空闲时开启新 Turn，忙碌直接返回 `REJECTED_BUSY` | `STARTED` / `REJECTED_BUSY` |
| `DELIVERY_MODE_INTERRUPT` | 先发送原生 `abort` 并等待原生 Turn 终态证据（或超时回退），确认结束后再开启新 Turn | `INTERRUPTED_AND_STARTED` / `ABORT_PENDING` / `FAILED` |

---

## 4. 错误分类契约（Error Taxonomy）

所有 Run 失败与控制拒绝必须附带结构化 `FailureDetail`，使控制面无需用正则匹配 stderr 即可决定是否自动重试或提示人工介入：

- `FAILURE_CODE_RUNTIME_NOT_INSTALLED` / `FAILURE_CODE_UNSUPPORTED_OPTION`（永久配置错误，不重试）
- `FAILURE_CODE_AUTH_EXPIRED` / `FAILURE_CODE_RATE_LIMITED`（凭据或配额问题，支持退避或提示刷新）
- `FAILURE_CODE_RESUME_REJECTED`（底层给出明确正向拒绝证据，会话句柄失效，控制面可提示保留工作区新建会话）
- `FAILURE_CODE_RESUME_UNSAFE`（原进程在中途异常损坏，禁止盲目自动续接）
- `FAILURE_CODE_LEASE_EXPIRED` / `FAILURE_CODE_FENCING_REJECTED`（租约失效，立即停写并进入对账）
- `FAILURE_CODE_WORKSPACE_ERROR`（Git 克隆/Worktree 冲突/路径越界）
- `FAILURE_CODE_CANCELLED` / `FAILURE_CODE_TIMEOUT` / `FAILURE_CODE_PROCESS_CRASHED`

---

## 5. 多语言 SDK 兼容测试要求

Go、Java、TypeScript 三套生成 SDK 均纳入同一仓库与 CI 门禁：
1. **零漂移门禁**：`make check-drift` 执行 `buf lint` + `buf generate`，要求生成目录无未提交差异。
2. **向后兼容门禁**：版本演进启用 `buf breaking --against '.git#branch=main'`，禁止破坏已发布字段号与类型。
3. **跨语言编译与 Fixture 校验**：
   - Go：`go test -race ./...`
   - TypeScript：`pnpm --dir sdk/ts typecheck`
   - Java：`mvn -f sdk/java/pom.xml test-compile`
