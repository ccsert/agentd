# agentd 多语言 SDK 与控制面接入指南

`agentd` 以 [`proto/agentd/v1`](../proto/agentd/v1) 为唯一契约事实源，官方生成 **Go (`connect-go`)**、**TypeScript (`@agentd/sdk`)** 与 **Java 17+ (`dev.agentd:agentd-sdk-java`)** 三套强类型 SDK，并在 CI 中通过 37 组共享黄金 Wire 夹具（`testdata/wire/`）验证二进制 Protobuf 和 ProtoJSON 的跨语言互通。

---

## 1. 选择接入方式

| 场景 | 调用的服务 | 典型消费方 |
|---|---|---|
| **本机直连（Local Direct）** | `agentd.v1.DaemonService` | 本地编排壳、桌面 IDE、CI 脚本、Go/TS/Java 本机应用 |
| **构建远程控制面（Control Plane）** | 实现 `agentd.v1.ControlPlaneService` | 研发协作平台、团队调度中心、多机编排服务 |
| **编写外置插件（Polyglot Plugin）** | 实现 `DriverPluginService` / `WorkspacePluginService` / `HookPluginService` | 自定义 Agent SDK 驱动、容器/MicroVM 沙箱、企业合规钩子（详见 [`examples/plugins/README.md`](../examples/plugins/README.md)） |

---

## 2. 本机直连快速接入（`DaemonService`）

Go 桌面应用可从 [本机会话 SDK](../sdk/go/local/README.md) 和 [最小对话客户端](../examples/go-local-chat/main.go) 开始。SDK 按 Profile 连接私有端点，负责本机凭据、项目准入、输入投递和事件续读。使用该入口时可以跳过下文的 TCP 监听和手动凭据配置。

先启动本机守护进程（若需使用 TypeScript/Java TCP 客户端，请绑定回环地址）：

```bash
agentd daemon run --local --listen 127.0.0.1:17420 --local-auth
```

获取当前 Profile 的本机 Bearer Token：

```bash
export AGENTD_LOCAL_TOKEN="$(cat ~/.agentd/profiles/default/daemon.token)"
```

所有直连请求在开启 `local_auth: true` 时需携带 HTTP Header：

```text
Authorization: Bearer <AGENTD_LOCAL_TOKEN>
```

### 2.1 Go (`sdk/go/agentd/v1`)

`sdk/go/agentd/v1` 基于 `connectrpc.com/connect`，同时支持 Connect（HTTP/1.1 & HTTP/2）、标准 gRPC 以及通过自定义 `http.Transport` 直连 Unix Domain Socket / Windows Named Pipe：

```go
package main

import (
	"context"
	"fmt"
	"net/http"
	"os"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
)

func main() {
	client := agentdv1connect.NewDaemonServiceClient(
		http.DefaultClient,
		"http://127.0.0.1:17420",
	)

	req := connect.NewRequest(&agentdv1.GetStatusRequest{})
	req.Header().Set("Authorization", "Bearer "+os.Getenv("AGENTD_LOCAL_TOKEN"))

	resp, err := client.GetStatus(context.Background(), req)
	if err != nil {
		panic(err)
	}
	machine := resp.Msg.GetMachine()
	fmt.Printf("machine=%s version=%s active_runs=%d\n",
		machine.GetMachineId(), machine.GetAgentdVersion(), resp.Msg.GetActiveRunCount())
}
```

完整 Go 客户端示例见 [`examples/minimal-control-plane/go-direct-client`](../examples/minimal-control-plane/go-direct-client)。

### 2.2 TypeScript (`sdk/ts` · `@agentd/sdk`)

```bash
pnpm --dir sdk/ts install --frozen-lockfile
pnpm --dir sdk/ts build
```

将 `AGENTD_RUN_ID` 设为已有 Run 的 ID。恢复应用上次处理的位置时，将 `AGENTD_AFTER_SEQ` 设为已处理的最后一个序号：

```ts
import { createConnectTransport } from "@connectrpc/connect-web";
import {
  createAgentdClient,
  createBearerAuthInterceptor,
  extractTextDelta,
} from "../../sdk/ts/dist/index.js";

const runId = process.env.AGENTD_RUN_ID;
const token = process.env.AGENTD_LOCAL_TOKEN;
if (!runId || !token) throw new Error("Set AGENTD_RUN_ID and AGENTD_LOCAL_TOKEN");
const client = createAgentdClient(createConnectTransport({
  baseUrl: "http://127.0.0.1:17420",
  interceptors: [createBearerAuthInterceptor(token)],
}));

for await (const record of client.subscribeEventsWithResume({
  runId,
  afterSeq: BigInt(process.env.AGENTD_AFTER_SEQ ?? "0"),
  follow: true,
}, { signal: AbortSignal.timeout(60_000), maxRetries: 5 })) {
  const text = extractTextDelta(record);
  if (text !== undefined) process.stdout.write(text);
}
```

`createBearerAuthInterceptor` 也支持每次 RPC 取值的同步或异步函数，并保留调用方显式设置的 `Authorization`。原有 `createDaemonClient` 可以直接传给导出的 `subscribeEventsWithResume(client, request, options)`。订阅遇到暂时性传输错误时从最后交付的序号恢复，过滤重复记录，在收到 Run 终态或服务端正常结束时退出。可通过 `AbortSignal` 取消订阅。

完整示例（含 `run`、`events`、`steer`、`compact`、`fork`、`sessions`、`diff`、`merge-check`、`siblings`）见 [`examples/ts-direct-client/README.md`](../examples/ts-direct-client/README.md)。

### 2.3 Java 17+ (`sdk/java` · `dev.agentd:agentd-sdk-java`)

先将本地 SDK 安装到 Maven 本地仓库：

```bash
mvn -f sdk/java/pom.xml -B install -DskipTests
```

`agentd` 支持标准 HTTP/2 gRPC。运行示例的应用需要 gRPC 传输依赖，仓库的 Java 直连客户端已配置 `grpc-netty-shaded`。沿用上面的环境变量，使用 `try` 自动关闭订阅。

```java
import dev.agentd.sdk.AgentdClients;
import dev.agentd.sdk.BearerAuthClientInterceptor;
import dev.agentd.sdk.ResumableEventStream;
import dev.agentd.v1.SemanticEventKind;
import dev.agentd.v1.SubscribeEventsRequest;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;

class WatchRun {
    public static void main(String[] args) {
        String runId = System.getenv("AGENTD_RUN_ID");
        String token = System.getenv("AGENTD_LOCAL_TOKEN");
        if (runId == null || token == null) {
            throw new IllegalArgumentException("Set AGENTD_RUN_ID and AGENTD_LOCAL_TOKEN");
        }
        long afterSeq = Long.parseUnsignedLong(System.getenv().getOrDefault("AGENTD_AFTER_SEQ", "0"));
        ManagedChannel channel = ManagedChannelBuilder.forAddress("127.0.0.1", 17420)
                .usePlaintext().build();
        try {
            var daemon = AgentdClients.blockingDaemon(channel)
                    .withInterceptors(new BearerAuthClientInterceptor(token));
            var request = SubscribeEventsRequest.newBuilder()
                    .setRunId(runId).setAfterSeq(afterSeq).setFollow(true).build();
            try (var events = new ResumableEventStream(daemon, request)) {
                while (events.hasNext()) {
                    var event = events.next().getSemanticEvent();
                    if (event.getKind() == SemanticEventKind.SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA) {
                        System.out.print(event.getText());
                    }
                }
            }
        } finally {
            channel.shutdownNow();
        }
    }
}
```

`AgentdClients.blockingDaemon(channel, token)` 可以直接挂载相同拦截器，也支持传入 `Supplier<String>`。`ResumableEventStream` 默认按指数退避重连最多五次，可以通过 `Options` 调整。调用 `close()` 会取消当前 RPC，也会结束退避等待。收到交互请求后，可用 `AgentdClients.answerInteraction(daemon, event, commandId, answer)` 提交操作员的应答。

完整 Java 17 示例见 [`examples/java-direct-client/README.md`](../examples/java-direct-client/README.md)。

---

### 2.4 直连示例的共同命令

| 命令 | 行为 |
| --- | --- |
| `enroll` | 向 `AGENTD_CONTROL_PLANE_URL` 调用一次 `ControlPlaneService.EnrollMachine`。使用环境变量 `AGENTD_ENROLL_TOKEN` 中的一次性测试令牌。示例仅输出控制面分配的机器编号，退出时丢弃机器凭据。持久绑定 Profile 请直接使用 `agentd connect`，两个流程各自需要独立的入网令牌。 |
| `models` | 通过本机 `ProbeRuntimes` 读取模型目录及 `default_model`。默认模型为空表示驱动未报告。 |
| `once <runtime> <prompt>` | 使用 `close_after_turn=true` 和独立的 `WORKSPACE_MODE_EPHEMERAL` 目录。要指定模型时设置 `AGENTD_MODEL`。任务结束后清理目录，事件仍可从 WAL 续读。 |
| `events <run-id> <stream-id> <after-seq>` | 从该流最后已处理的十进制序号之后读取现有事件，读完即退出。从头回放传 `0`。保存任务编号、流编号和序号三者，切换事件流时重新定位。 |

运行 `make test-direct-clients` 可在本地验收两个客户端。先安装 Go、Node 24、pnpm、Java 17 和 Maven，并在仓库根目录运行 `pnpm --dir sdk/ts install --frozen-lockfile`。测试使用当前源码构建的 SDK、回环端口和临时 SQLite 数据库，控制面与模型驱动使用固定测试数据。两个客户端会交叉续读对方创建的事件流，另行检查中断重连、重复记录和超过 JavaScript 安全整数范围的序号。无需真实入网令牌或模型账号。

### 编排方的上下文与 Token 上限

本机用 `ProbeRuntimes(PROBE_LEVEL_MODELS)` 获取 `RuntimeDescriptor.default_model`、`models[].context_window` 和 `quota_windows`。远端控制面从配置了 `heartbeat_probe_level: models` 的节点接收 `HeartbeatRequest.runtimes`。

运行中用 `SubscribeEvents` 或 `PushEvents` 读取使用量事件里的 `UsageMetrics.context_window_tokens` 和 `context_used_tokens`。终态汇总可由本机 `GetRun` 或远端 `CompleteRun` 获取。模型或网关目录可以补充缺失的运行前上限。实时上下文占用以事件报告为准。各 Runtime 支持情况见 [编排方运行时上下文指南](runtime-compatibility.md#runtime-context-and-token-limits)。

## 3. 实现自定义控制面（`ControlPlaneService`）

任何 Go、Java/Spring Boot 或 TypeScript 服务端只要实现 `proto/agentd/v1/control_plane.proto` 中的 `ControlPlaneService`，即可直接接入任意数量的 `agentd` 宿主机（零入站端口暴露）：

1. **双传输兼容**：优先支持 HTTP/2 双向流 `Attach`；若部署在仅支持 HTTP/1.1 的反向代理后，同时实现 `ClaimRuns` + `PushEvents` + `PollCommands` + `Heartbeat`，`agentd` 会在握手失败时自动平滑降级。
2. **必须遵守的分布式不变量**：
   - **幂等事件写入**：按 `(stream_id, seq)` 去重落盘，并在 `PushEventsResponse` / `PushLocalEventsResponse` 中返回已连续确认的最大 `acked_seq`。
   - **Lease Fencing**：对平台派发的 Run（`lease_epoch > 0`），严格拒绝 `lease_epoch < current_lease_epoch` 的迟到写入；对本地同步的 Run（`SyncLocalRun` / `PushLocalEvents`，`lease_epoch = 0`），不施加 Lease Fencing。
   - **认领对账**：根据 `Attach` / `ClaimRuns` 请求中的 `held_run_ids` 识别网络丢响应导致的孤儿认领，决定重派或通过 `release_run_ids` 释放。
   - **能力与策略下发**：通过 `SyncCapabilityBundle` 下发版本化 `CapabilityBundle` 与 `PolicyGuardrails`，并在心跳响应中带回最新 `capability_bundle_version` 触发宿主机按需拉取。

参考实现请直接阅读 [`examples/minimal-control-plane`](../examples/minimal-control-plane/README.md)。

## Go 控制面套件与现场诊断

Go 控制面可通过 `sdk/go/cpkit` 嵌入轮询协议处理器。套件负责心跳、Bundle、租约、命令回执、连续 WAL 和交互投影，状态与确认游标保存在内存中。重启会更换租约 epoch。接入方负责机器鉴权、TLS、凭据发放和任务编排。需要持久事件确认时，需提供持久化协议后端。参见 [Go 包说明](../sdk/go/cpkit/README.md)。

依据节点的 `RuntimeCapabilities` 与 `refused_options` 选择逐 Run 审批、MCP 工具白名单和用户配置模式。`ListRuntimeSessions` 依赖驱动的原生会话发现能力。`ListRuns` 读取守护进程的 Run 记录。参见[兼容性矩阵](runtime-compatibility.md)。

`ProbeRuntimes` 尽力报告安装、登录与上游原生模型目录。统一限流、路由、日志与 `allowed_models` 建议由外部模型或 MCP 网关执行。

### 从事件恢复界面状态

TypeScript 的 `observeRun(records)` 接收单条事件流按序排列的记录，包括重连重复段。返回最后序号、缺页标记、协商能力、待处理交互、根上下文、工具及子会话。传入混合流时抛错。断点后的局部历史可能缺少早期能力和活动，发现 `hasGap` 时应回补缺失记录再计算。只以根 RUN_TERMINAL 判定结束。上下文未知字段保持 undefined。工具成功只表示外层调用结束，嵌套 MCP 需要独立回执。

```ts
import { observeRun, type RecordEnvelope } from "@agentd/sdk";

function inspect(records: RecordEnvelope[]) {
  const view = observeRun(records);
  return { pending: view.pending, steer: view.capabilities?.supportsSteer,
    tools: view.tools, children: view.children, context: view.context, terminal: view.terminal };
}
```

### 开发版的运行时适配

- 三端生成客户端支持 GetRuntimeInventory 与 SetReasoningEffort。使用 ForkRun 前，对来源运行时执行 ProbeRuntimes，只有 supports_fork_anchor 为真才传入 fork_anchor。旧协议可能忽略未知字段。
- TS 的 `observeRun` 同时提供 turns、sessionTree、gaps、capabilityHistory、phase 与 failure。按轮工具记录与 forkAnchor 位于 turns。sessionTree.unlinked 保留缺少父边或成环的子任务。按 `diagnoseRun(view, { nowMs: Date.now(), stallAfterMs: 60000 })` 获取建议。pending、缺页和排空分开处理，SDK 不主动中断或重发。
- Go 的 `agentd.dev/agentd/sdk/go/responsebridge` 为只接受扁平函数名的模型网关提供可选适配。每个请求调用 `FlattenRequest(body, aliases)`，别名表以 Tool{Namespace, Name} 为键。只有当前请求实际声明且被显式选择的成员才会转换。对该次响应使用返回对象的 RestoreSSELine 或 RestoreResponse；每行须含一个完整事件，错误时停止转发，禁止跨请求复用。工具权限仍由运行时与 MCP 服务校验。
