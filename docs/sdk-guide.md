# agentd 多语言 SDK 与控制面接入指南

`agentd` 以 [`proto/agentd/v1`](../proto/agentd/v1) 为唯一契约事实源，官方生成 **Go (`connect-go`)**、**TypeScript (`@agentd/sdk`)** 与 **Java 17+ (`dev.agentd:agentd-sdk-java`)** 三套强类型 SDK，并在 CI 中通过 36 组共享黄金 Wire 夹具（`testdata/wire/`）验证二进制 Protobuf 和 ProtoJSON 的跨语言互通。

---

## 1. 选择接入方式

| 场景 | 调用的服务 | 典型消费方 |
|---|---|---|
| **本机直连（Local Direct）** | `agentd.v1.DaemonService` | 本地编排壳、桌面 IDE、CI 脚本、Go/TS/Java 本机应用 |
| **构建远程控制面（Control Plane）** | 实现 `agentd.v1.ControlPlaneService` | 研发协作平台、团队调度中心、多机编排服务 |
| **编写外置插件（Polyglot Plugin）** | 实现 `DriverPluginService` / `WorkspacePluginService` / `HookPluginService` | 自定义 Agent SDK 驱动、容器/MicroVM 沙箱、企业合规钩子（详见 [`examples/plugins/README.md`](../examples/plugins/README.md)） |

---

## 2. 本机直连快速接入（`DaemonService`）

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

使用 `@connectrpc/connect` + `@connectrpc/connect-web`（或 `@connectrpc/connect-node`）调用：

```ts
import { createClient } from "@connectrpc/connect";
import { createConnectTransport } from "@connectrpc/connect-web";
import { DaemonService } from "../../sdk/ts/dist/index.js";

const token = process.env.AGENTD_LOCAL_TOKEN ?? "";
const transport = createConnectTransport({
  baseUrl: process.env.AGENTD_ADDR ?? process.env.AGENTD_ENDPOINT ?? "http://127.0.0.1:17420",
  interceptors: token
    ? [
        (next) => (req) => {
          req.header.set("Authorization", `Bearer ${token}`);
          return next(req);
        },
      ]
    : [],
});

const client = createClient(DaemonService, transport);
const status = await client.getStatus({});
console.log(status.machine?.machineId, status.machine?.agentdVersion, status.activeRunCount);
```

完整示例（含 `run`、`watch`、`steer`、`compact`、`fork`、`sessions`、`diff`、`merge-check`、`siblings`）见 [`examples/ts-direct-client/README.md`](../examples/ts-direct-client/README.md)。

### 2.3 Java 17+ (`sdk/java` · `dev.agentd:agentd-sdk-java`)

先将本地 SDK 安装到 Maven 本地仓库：

```bash
mvn -f sdk/java/pom.xml -B install -DskipTests
```

`agentd` 的 `connect-go` 单端口原生兼容标准 HTTP/2 `grpc-java`：

```java
import dev.agentd.v1.DaemonServiceGrpc;
import dev.agentd.v1.GetStatusRequest;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.stub.MetadataUtils;

ManagedChannel channel = ManagedChannelBuilder
    .forAddress("127.0.0.1", 17420)
    .usePlaintext()
    .build();

Metadata headers = new Metadata();
headers.put(
    Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER),
    "Bearer " + System.getenv("AGENTD_LOCAL_TOKEN")
);

DaemonServiceGrpc.DaemonServiceBlockingStub stub =
    DaemonServiceGrpc.newBlockingStub(channel)
        .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers));

var status = stub.getStatus(GetStatusRequest.getDefaultInstance());
System.out.println(status.getMachine().getMachineId() + " " + status.getMachine().getAgentdVersion());
channel.shutdownNow();
```

完整 Java 17 示例见 [`examples/java-direct-client/README.md`](../examples/java-direct-client/README.md)。

---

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
