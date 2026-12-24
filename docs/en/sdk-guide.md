# Go, TypeScript, and Java SDKs

The SDKs are generated from [`proto/agentd/v1`](../../proto/agentd/v1). The 37 shared [wire fixtures](../../testdata/wire) verify binary Protobuf and ProtoJSON interoperability across Go, TypeScript, and Java 17.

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

The generated package lives at `agentd.dev/agentd/sdk/go/agentd/v1` (**5 services / 78 RPCs**). Use `connect-go` on TCP, or provide a custom HTTP dialer for a Unix domain socket or Windows named pipe.

For desktop applications, start with the higher-level [local host & session SDK (`sdk/go/local`)](../../sdk/go/local/README.md) and the [minimal chat client](../../examples/go-local-chat/main.go). `EnsureLocal` manages private sockets, authentication, and Profile-scoped startup; `Grant` manages dynamic workspace grants; `NewSession` / `Resume` / `Send` / `Events` / `PendingInteractions` / `Activity` / `SetReasoningEffort` handle multi-turn local sessions.

For low-level direct calls:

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

Set `AGENTD_RUN_ID` to an existing Run ID. To resume after restarting your application, set `AGENTD_AFTER_SEQ` to the last sequence your application processed.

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

`createBearerAuthInterceptor` also accepts a synchronous or asynchronous token supplier evaluated per RPC and preserves an explicit `Authorization` header. An existing `createDaemonClient` client can use the exported `subscribeEventsWithResume(client, request, options)` directly. The subscription reconnects after transient transport failures from the last delivered sequence, skips repeats, and ends on a terminal record or normal end of stream. Pass an `AbortSignal` to cancel it.

The [TypeScript direct client](../../examples/ts-direct-client/README.md) demonstrates status, session discovery, forking, workspace inspection, and Run streaming.

### Java 17+

Install `dev.agentd:agentd-sdk-java` into your local Maven repository and add it to the client project. The bundled example POM pins the version from this checkout.

```bash
mvn -f sdk/java/pom.xml -B install -DskipTests
```

The application needs a gRPC transport. The bundled Java direct client already includes `grpc-netty-shaded`. Use the same environment variables and a try-with-resources block to close the subscription.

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

`AgentdClients.blockingDaemon(channel, token)` attaches the same interceptor and also accepts a `Supplier<String>`. `ResumableEventStream` defaults to five reconnects with exponential backoff. Pass `Options` to change the policy. Calling `close()` cancels the current RPC and wakes any pending backoff. When an interaction arrives, use `AgentdClients.answerInteraction(daemon, event, commandId, answer)` to submit the operator's response.

See the [runnable Java example](../../examples/java-direct-client/README.md) for Maven commands and Run control.

### Commands shared by both examples

| Command | Behavior |
| --- | --- |
| `enroll` | Call `ControlPlaneService.EnrollMachine` at `AGENTD_CONTROL_PLANE_URL` with a single-use test token from `AGENTD_ENROLL_TOKEN`. The example prints the assigned machine ID and discards the machine credential. Use `agentd connect` to persist a Profile. Each flow needs its own token. |
| `models` | Probe the local model catalog. An empty `default_model` means the driver did not report a default. |
| `once <runtime> <prompt>` | Set `close_after_turn=true` and request a fresh `WORKSPACE_MODE_EPHEMERAL` directory. Set `AGENTD_MODEL` to select a model. After cleanup the WAL remains available for replay. |
| `events <run-id> <stream-id> <after-seq>` | Read existing events after the last processed decimal sequence and exit. Start at `0` for a full replay. Store the Run ID, stream ID and sequence together. |

With Go, Node 24, pnpm, Java 17 and Maven installed, run `pnpm --dir sdk/ts install --frozen-lockfile` and `make test-direct-clients` from the repository root. The suite builds both SDKs from this checkout. It uses loopback, temporary SQLite storage, a fixture control plane and an isolated runtime driver. The clients replay each other's streams. Additional cases cover reconnects, duplicate records and sequence numbers beyond the JavaScript safe integer range. No live enrollment token or model account is needed.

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

## Go control-plane kit, TypeScript observers, and diagnostics

Embed the polling protocol handler from `sdk/go/cpkit` in a Go control plane. The kit handles heartbeats (tracking `ActiveRunCount` and `Labels`), bundles, leases, command acknowledgments, contiguous WAL, and interaction projection. It keeps state and acknowledgment cursors in memory. Restarting it changes the lease epoch. The integrating application owns machine authentication, TLS, credential issuance, and orchestration. Durable event acknowledgments require a durable protocol backend. See the [Go package guide](../../sdk/go/cpkit/README.md).

| `cpkit` area | Methods |
| --- | --- |
| Fleet & Run snapshots | `Machines()`, `Machine(id)`, `Machine.Online(now, staleAfter)`, `Machine.NodeResources`, `SelectSandboxMachine(req)`, `ListRuns()`, `GetRun(runID)` |
| Interactive commands | `StartRun`, `DeliverInput`, `AbortTurn`, `WithdrawInput`, `CompactSession`, `AnswerInteraction`, `CancelRun` |
| Event consumption | `WatchRun`, `ReadRunEvents(runID, afterIndex, limit)`, `WaitRunEvents(ctx, runID, afterIndex, limit)` |
| Policy bundles | `SetBundle(machineID, bundle)` (empty entries with a newer version clear cached bundles), `Bundle(machineID)` (deep copy of effective bundle, falling back to default `""`, or `nil`) |

Use the machine's `RuntimeCapabilities` and `refused_options` to choose per-Run approvals, MCP tool allowlists, and user configuration modes. `ListRuntimeSessions` depends on the driver's native session discovery support. `ListRuns` reads the daemon's Run records. See the [compatibility matrix](runtime-compatibility.md).

`ProbeRuntimes` gives best-effort evidence of installation, login, and upstream native model catalogs. Use an external model or MCP gateway to enforce shared rate limits, routing, logging, and `allowed_models`.

### Reconstructing UI state in TypeScript

`@agentd/sdk` exports `observeRun(records)` and `diagnoseRun(view, { nowMs, stallAfterMs })`. `observeRun` accepts ordered records from one stream (including reconnect duplicates) and returns the last sequence, `hasGap` / `gaps`, negotiated capabilities and `capabilityHistory`, pending interactions, root context, tools, `turns` (with `forkAnchor`), `sessionTree` (`unlinked` preserves missing parents or cycles), `phase`, and `failure`. Only a root `RUN_TERMINAL` ends a Run.

```ts
import { diagnoseRun, observeRun, type RecordEnvelope } from "@agentd/sdk";

function inspect(records: RecordEnvelope[]) {
  const view = observeRun(records);
  const advice = diagnoseRun(view, { nowMs: Date.now(), stallAfterMs: 60_000 });
  return {
    pending: view.pending,
    turns: view.turns,
    sessionTree: view.sessionTree,
    context: view.context,
    terminal: view.terminal,
    advice,
  };
}
```

### Advanced SDK & RPC patterns

| Use case | API / package | Notes |
| --- | --- | --- |
| Desktop host & dynamic grants | `sdk/go/local` | `EnsureLocal`, `Grant`, `Discover`/`Models`, `NewSession`, `Activity` |
| High-level sandbox session facades | `sdk/go/session` · TS `runTurn` / `createSession` · Java `AgentSession` | Encapsulate `StartRun`, resumable streaming, automatic `native_session_handle` cold resume across containers, `extra_mounts`, and single-URL unified gateway auto-adaptation |
| Resource-aware sandbox node scheduling | `sdk/go/cpkit` (`SelectSandboxMachine`) | Pick the best online host using heartbeat `NodeResources`, container slot headroom, available memory, and OCI runtime allowlists |
| Native inventory & anchored fork | `GetRuntimeInventory` / `ForkRun` (`fork_anchor`) | Per-section completeness; check `supports_fork_anchor` before forking |
| Live effort & idle model switch | `SetReasoningEffort` / `DeliverModelInput` | Switch effort or `TurnModelOptions` on idle sessions without restarting |
| Turn-scoped interrupt & queue edits | `InterruptTurn` / `UpdateQueuedInput` | Keep queued inputs on interrupt; edit/withdraw/move under dequeue lock |
| Pre-warming & live preview | `PrepareRuntime` / `include_assistant_preview` | Opt-in empty-directory warmup; Redactor-filtered preview text |
| Fast UI catalog reads | `ProbeRuntimes` / `StreamRuntimeProbes` (`catalog_only`) | Skip auth/quota at `MODELS`; short-TTL `PARTIAL` preview at `LOCAL` |
| Personal concurrency limit | `SetLocalConcurrency` | Persist `max_concurrent_runs` (1–64) live on standalone personal Profiles |
| Flat tool-name gateway adapter | `sdk/go/responsebridge` | Per-request `FlattenRequest` and `RestoreSSELine` / `RestoreResponse` |
