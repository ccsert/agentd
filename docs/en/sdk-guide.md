# Go, TypeScript, and Java SDKs

The SDKs are generated from [`proto/agentd/v1`](../../proto/agentd/v1). The 36 shared [wire fixtures](../../testdata/wire) verify binary Protobuf and ProtoJSON interoperability across Go, TypeScript, and Java 17.

| Integration | Service | Examples |
|---|---|---|
| Local CLI, desktop application, or orchestrator | Call `DaemonService` | [TypeScript](../../examples/ts-direct-client/README.md), [Java](../../examples/java-direct-client/README.md) |
| Remote orchestrator | Implement `ControlPlaneService` | [Minimal control plane](../../examples/minimal-control-plane/README.md) |
| External runtime, workspace, or hook | Implement `DriverPluginService`, `WorkspacePluginService`, or `HookPluginService` | [Plugin templates](../../examples/plugins/README.md) |

## Connect to the local daemon

Start the daemon on a loopback TCP endpoint for these samples. In the client terminal, read the bearer token for the same Profile. Keep this token out of source files and client logs.

```bash
agentd daemon run --local --listen 127.0.0.1:17420 --local-auth
```

```bash
export AGENTD_LOCAL_TOKEN="$(cat ~/.agentd/profiles/default/daemon.token)"
```

All requests use `Authorization: Bearer <token>` when local auth is enabled. On the same port, the daemon supports Connect over HTTP/1.1 and HTTP/2, standard HTTP/2 gRPC, and gRPC-Web.

### Go

The generated package lives at `agentd.dev/agentd/sdk/go/agentd/v1`. Use `connect-go` on TCP, or provide a custom HTTP dialer for a Unix domain socket or Windows named pipe.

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
	client := agentdv1connect.NewDaemonServiceClient(http.DefaultClient, "http://127.0.0.1:17420")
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

The repository includes a [minimal Go direct client](../../examples/minimal-control-plane/go-direct-client).

### TypeScript

Install and build the `@agentd/sdk` package from this checkout. From a sibling client package, import the built SDK as shown, or use the package name when you have added it as a dependency.

```bash
pnpm --dir sdk/ts install --frozen-lockfile
pnpm --dir sdk/ts build
```

```ts
import { createConnectTransport } from "@connectrpc/connect-web";
import { createDaemonClient } from "../../sdk/ts/dist/index.js";

const token = process.env.AGENTD_LOCAL_TOKEN ?? "";
const addr = process.env.AGENTD_ADDR ?? process.env.AGENTD_ENDPOINT ?? "127.0.0.1:17420";
const client = createDaemonClient(createConnectTransport({
  baseUrl: addr.includes("://") ? addr : "http://" + addr,
  interceptors: [(next) => (request) => {
    request.header.set("Authorization", "Bearer " + token);
    return next(request);
  }],
}));

const status = await client.getStatus({});
console.log(status.machine?.machineId, status.machine?.agentdVersion, status.activeRunCount);
```

The [TypeScript direct client](../../examples/ts-direct-client/README.md) demonstrates status, session discovery, forking, workspace inspection, and Run streaming.

### Java 17+

Install `dev.agentd:agentd-sdk-java` into your local Maven repository and add it to the client project. The bundled example POM pins the version from this checkout.

```bash
mvn -f sdk/java/pom.xml -B install -DskipTests
```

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

try {
    var daemon = DaemonServiceGrpc.newBlockingStub(channel)
        .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers));
    var status = daemon.getStatus(GetStatusRequest.getDefaultInstance());
    System.out.println(status.getMachine().getMachineId() + " " + status.getMachine().getAgentdVersion());
} finally {
    channel.shutdownNow();
}
```

See the [runnable Java example](../../examples/java-direct-client/README.md) for Maven commands and Run control.

### Runtime context and token limits for orchestrators

Use `ProbeRuntimes(PROBE_LEVEL_MODELS)` locally for `RuntimeDescriptor.default_model`, `models[].context_window`, and `quota_windows`. Remote control planes receive these fields in `HeartbeatRequest.runtimes` from nodes configured with `heartbeat_probe_level: models`.

Use `SubscribeEvents` or `PushEvents` to read `UsageMetrics.context_window_tokens` and `context_used_tokens` from live usage events. Read the terminal summary from local `GetRun` or remote `CompleteRun`. A gateway model catalog can fill gaps in pre-run limits. Live occupancy comes from reported events. See the [orchestrator runtime context guide](runtime-compatibility.md#runtime-context-and-token-limits) for per-runtime support.

## Implement a remote control plane

Implement the [`ControlPlaneService` contract](../../proto/agentd/v1/control_plane.proto) in your chosen language. The daemon initiates outbound connections. Support the HTTP/2 bidirectional `Attach` RPC and the HTTP/1.1 fallback RPCs, including `ClaimRuns`, `PushEvents`, `PollCommands`, and `Heartbeat`, when there may be a proxy without HTTP/2 streaming.

1. Persist records idempotently by `(stream_id, seq)`. Return the highest **contiguous** persisted `acked_seq` from `PushEvents` or `PushLocalEvents`.
2. Fence leased Run writes with the current `lease_epoch` and reject stale epochs. `SyncLocalRun` and `PushLocalEvents` are local-origin sync with epoch zero, outside the remote lease.
3. Reconcile `held_run_ids` when reconnecting or claiming. Return `release_run_ids` for assignments the host must release.
4. Serve versioned `CapabilityBundle` and `PolicyGuardrails` through `SyncCapabilityBundle`, and advertise the active bundle version on heartbeat.
5. Use `SubscribeEvents` to replay a Run from a persisted cursor. Keep the Run, session, and stream IDs distinct when the native process is reopened.

The [reference control plane](../../examples/minimal-control-plane/README.md) exercises both transports. See the [protocol specification](protocol-v1.md) for delivery receipts and lease semantics.

## Go control-plane kit and diagnostics

Embed the polling protocol handler from `sdk/go/cpkit` in a Go control plane. The kit handles heartbeats, bundles, leases, command acknowledgments, contiguous WAL, and interaction projection. It keeps state and acknowledgment cursors in memory. Restarting it changes the lease epoch. The integrating application owns machine authentication, TLS, credential issuance, and orchestration. Durable event acknowledgments require a durable protocol backend. See the [Go package guide](../../sdk/go/cpkit/README.md).

Use the machine's `RuntimeCapabilities` and `refused_options` to choose per-Run approvals, MCP tool allowlists, and user configuration modes. `ListRuntimeSessions` depends on the driver's native session discovery support. `ListRuns` reads the daemon's Run records. See the [compatibility matrix](runtime-compatibility.md).

`ProbeRuntimes` gives best-effort evidence of installation, login, and upstream native model catalogs. Use an external model or MCP gateway to enforce shared rate limits, routing, logging, and `allowed_models`.
