# System architecture

agentd is a general-purpose, pure-Go execution microkernel. The daemon and CLI ship as one `CGO_ENABLED=0` binary for macOS and Linux on amd64 and arm64, and Windows on amd64. Go, TypeScript, and Java clients share the [`agentd.v1` Protobuf contract](../../proto/agentd/v1). Integrators carry their own identifiers in opaque `correlation_ref` and `metadata` fields.

## Microkernel boundaries

| Layer | Responsibility |
|---|---|
| `internal/spi` | Interfaces and registries for runtimes, workspaces, storage, events, record hooks, and host services. |
| `internal/core` | Run and turn state, delivery, the mandatory Redactor, watchdogs, and recovery. Uses the SPI, generated messages, and the Go standard library. |
| `internal/runtimes`, `internal/workspaces`, `internal/storage` | Isolated adapters for 12 built-in Runtime protocol families (20 IDs), workspaces (`localdir`, `ephemeral`, `gitworktree`, `docker`, `plugin`), and artifacts (`localfs`). They dispatch through registries. |
| `internal/store/sqlite` | The sole production implementation of `spi.Store`. SQLite WAL (migrations `0001`–`0012`) persists records, state, interaction projections, sync cursors, command outbox, and terminal outbox. |
| `internal/transport` | Local Connect/gRPC handlers and the outbound tunnel client. |
| `internal/events`, `internal/telemetry` | In-process events and optional OpenTelemetry metrics and traces. |
| `internal/hooks`, `internal/pluginmgr`, `internal/vault` | Lifecycle hook adapters, plugin installation and Profile state, and named credential storage. |
| `internal/procgroup`, `internal/mcpbroker` | OS-specific process-tree cleanup and the loopback Host MCP Broker. |
| `internal/app` | The composition root. It assembles registries, acquires the single-instance `daemon.lock`, wires optional `--workspace-grants` and periodic `autoGC` scheduling, and manages staged plugin reload and shutdown. |
| `internal/cli` | Cobra commands that call the local SDK or application layer. |
| `internal/archtest` | Go AST checks for dependencies, typing rules, isolation, and other architecture constraints. |

Read [AGENTS.md](../../AGENTS.md) for extension playbooks and [engineering conventions](../CONVENTIONS.md) for the framework and dependency rules.

`spi.Store` composes Run, event WAL, interaction projection, hybrid sync, idempotency, and artifact inventory interfaces. Appending a WAL record and updating the interaction projection still share a single transaction. Skill sync, snapshot management, and workspace diff and merge each have a dedicated collaborator.

## Frameworks

| Responsibility | Framework or library |
|---|---|
| Contract, generation, and validation | Protobuf, Buf v2, and `protovalidate` |
| RPC | `connect-go`, `grpc-java`, and the TypeScript Connect and Protobuf packages |
| ACP and MCP | `acp-go-sdk` and the official MCP Go SDK |
| External plugins | `hashicorp/go-plugin` in local gRPC mode |
| Durable state | Pure-Go `modernc.org/sqlite`, WAL journaling, and `sqlc` |
| CLI and configuration | Cobra and `koanf/v2` |
| OS services and credentials | `kardianos/service` and `go-keyring` |
| Operations and release | `log/slog`, `backoff/v4`, optional OpenTelemetry, and GoReleaser |

Built-in drivers are independent implementations of public Runtime protocols. See the [runtime driver specification](driver-spec.md) for support and extension points.

## Connection topologies

| Topology | Client path | Ownership and synchronization |
|---|---|---|
| Local direct | CLI or SDK → `DaemonService` via Unix socket, Windows named pipe, or TCP with a per-Profile bearer token. | The local client owns the Run. It can work without a control plane. |
| Outbound tunnel | agentd → `ControlPlaneService`; `Attach` over HTTP/2 or HTTP/1.1 claim, push, poll, and heartbeat calls. | The control plane manages dispatch, lease authority, and authenticated cross-host routing. The daemon initiates the connection. |
| Local-first hybrid | Local clients use `DaemonService` while the same daemon keeps an outbound connection. | Local Runs use `lease_epoch = 0` and can continue during a network outage. Eligible metadata or credential-redacted records sync from SQLite. Remote Runs use leased authority and independent isolation policy. |
| Heartbeat-only | Explicitly enabled via `agentd connect --heartbeat-only` or `heartbeat_only: true` and negotiated on enrollment and every registration. | Sends only unary heartbeats with runtime readiness and aggregate occupancy (plus optional bundle sync when mutually confirmed). Disables `Attach`, remote dispatch, leases, and local Run uploads. |

Local Runs remain `LOCAL_ONLY` unless the local client explicitly enables collaboration. Sharing requires `full_redacted` and policy approval. `metadata_usage` exposes metadata and usage without the conversation. `off` disables local Run sync. The Profile and control-plane guardrails cap the maximum effective sync level. Remote dispatch defaults to isolated workspaces, and a remote concurrency cap can reserve execution slots for local work.

Capability policy is layered in priority order: hard guardrails, per-Run overrides from the local orchestrator, control-plane defaults, and Profile defaults. The daemon caches the current versioned bundle for offline use and protects locked entries from overrides. Dynamic tools may be exposed to the Runtime by the local-only Host MCP Broker.

## Durable state, concurrency, and recovery

Each `machine_id` identifies a Profile instance across restarts. `session_id` belongs to a logical conversation and can refer to a native session handle. `run_id` identifies an execution attempt. A native process opens its own `stream_id`, and records within that stream have strictly increasing `seq` values starting at 1. `parent_stream_id` connects streams opened during native resume. `command_id` deduplicates commands, while `input_id` tracks a logical input.

Concurrency accounting starts when workspace or driver preparation begins. The total cap covers both local and remote Runs in startup or execution, counting each Run once. **Idle resident session capacity release**: once a local multi-turn Run finishes a turn and parks in `IDLE`, it releases `active_run_count` and startup admission slots. Remote leased Runs, Runs that have not finished their first turn, Runs with open tool calls or child tasks, and starting/generating/queued/waiting/stopping Runs continue to hold capacity. Waking an idle session re-checks admission under the same limit. Personal standalone Profiles can persist and apply concurrency changes (1–64) live via `SetLocalConcurrency` without terminating active Runs.

Lifecycle locks are keyed per Run ID and deduplication locks per Command ID, avoiding cross-Run contention. Fallback polling keeps commands and acknowledgements ordered per Run while handling up to 8 different Runs concurrently. Lease renewals run in an independent pool of up to 8 workers, and sync queues process up to 4 concurrent requests per queue.

1. The runtime driver emits lossless envelopes. The mandatory Redactor masks recognized and registered secrets before they can be persisted, observed by downstream record hooks, or sent to clients.
2. SQLite commits events keyed by `(stream_id, seq)` and persists command deduplication, Run state, and terminal reporting state. Local subscribers can replay and follow by cursor.
3. The tunnel publishes only eligible events and advances `acked_seq` on contiguous acknowledgements. A lost response can lead to retransmission, so control-plane writes are idempotent.
4. `held_run_ids` reconciles a claim whose response was lost. A stale `lease_epoch` fences late event and terminal writes for remotely dispatched Runs. Local sync uses its own revisions and cursors, outside remote lease fencing. Tunnel polling and `cpkit` skip already-acknowledged terminal Runs (`IsTerminalAcked`) to prevent retroactive fencing on reconnect.
5. The durable `terminal_outbox` retries terminal state across daemon restarts, with quarantine handling for permanent rejection. Process cleanup state records confirmed, timed-out, or unknown cleanup independently of the last completed turn.
6. On startup, the daemon reconciles interrupted Runs and can emit a `RecoveryHandoff` describing the last known session, workspace, and side effects. The watchdog differentiates application inactivity, an active tool budget, and time spent waiting for interaction.
7. Migrations `0008` through `0012` harden state persistence: `0008_run_interactions` projects pending interactions transactionally, `0009_local_stream_rejection_recovery` records permanent local stream rejection reasons and shields unacknowledged records from GC, `0010_command_ack_outbox` and `0011_command_delivery` persist redacted polling command receipts and original lease bindings across restarts, and `0012_local_sync_retry` persists exponential retry backoff per metadata revision.

Native resume restores runtime conversation context. Historical replay comes from the durable record stream. An alternate host can use synchronized records and workspace artifacts for a deliberate handoff.

## Phased shutdown

On SIGTERM, the composition root stops the local listener and outbound tunnel, then calls `Kernel.Shutdown` to stop active sessions and drain record pumps. It closes external plugin processes after the kernel drains and closes SQLite last. The daemon tracks long-running workers with cancel functions and wait groups. The [operations guide](operations.md#system-services-and-logs) covers the corresponding OS service lifecycle.

## Security boundaries

- A Profile separates configuration, SQLite, endpoint, logs, workspaces, and credential namespaces. An OS user, container, or VM provides the process and filesystem security boundary. For hostile workloads, run the daemon and its Runtime inside that boundary.
- Local paths are checked against allowed roots after symlink resolution. Managed linked and Shadow Git worktrees support concurrent Runs with separate checkouts and explicit merge/apply. Workspace write leases serialize conflicting writers.

**Docker in-container isolation boundary (`WORKSPACE_MODE_DOCKER`).** `WORKSPACE_MODE_DOCKER` (`agentd run --docker-image`) retires the legacy host-runtime companion container model and executes adapted Runtime CLIs and all descendant processes inside a hardened non-root container via `spi.SandboxExecutor` (`docker exec -i`) for `codex`, `claude`, `dsh-native`, `pi`, and `acp`; unadapted drivers fail closed with `FAILURE_CODE_UNSUPPORTED_OPTION`. Containers enforce `--cap-drop=ALL`, `--security-opt=no-new-privileges:true`, default read-only rootfs, memory/CPU/PID limits, and operator-configured network allowlists (`bridge` by default, custom Docker networks, or `none`; `container:*` is forbidden). Each container mounts the validated workspace, per-Run staging (`/run/agentd/{cfg,skills:ro,tmp}`), an isolated scoped session store (`/run/agentd/session`), and allowlisted team `extra_mounts`, with pluggable OCI runtimes (`runc` / `runsc` / `kata`). See the [container-isolated runtime execution specification](sandbox-execution.md).
- Built-in drivers start child processes with argument vectors. On Unix, process groups support a graceful signal followed by forced group cleanup. Windows uses Job Objects to collect descendants.
- Runtime credentials remain scoped to the host or are injected through the child process boundary. The Redactor filters serialized records by value and structured key, with named placeholders for registered Vault secrets. The Vault's protected local credential store is separate from record and provider configuration files.
- For an external binary, a nonempty SHA-256 allowlist fails closed on missing or mismatched entries. The main local bearer token authorizes privileged calls. Scoped Run tokens limit same-group calls and are revoked at terminal cleanup.

The repository's chaos suite covers lost claim responses, stale lease writes, reconnect replay, crash recovery, delivery races, descendant cleanup, Profile isolation, hybrid sync, and later plugin, credential, storage, and long-Run recovery cases. See the [protocol specification](protocol-v1.md) and [operations guide](operations.md).

## Desktop host, dynamic grants, and low-latency local sessions

- **Local host lifecycle and dynamic grants**: A desktop host using [`sdk/go/local`](../../sdk/go/local/README.md) attaches to an existing private daemon or spawns one dedicated to its Profile (`daemon run --local --local-auth --listen auto --workspace-grants`). It stops only child processes it created and determines readiness via authenticated `GetStatus(skip_runtime_probe=true)`. Dynamic workspace grants apply only to explicitly enabled personal local-only services; temporary grants expire on exit while persistent grants live in SQLite per Profile and canonical real path.
- **Unified `SessionActivity` and turn-scoped interrupts**: The kernel computes `SessionActivity` (`SessionPhase` plus `can_send`, `can_interrupt`, `is_generating`) from the same root turn progress, queue, pending interactions, and stop state for both `GetRun` and `ListRuns`. Subagent turn events never mutate the root phase. `InterruptTurn` verifies the exact stream and persisted root turn boundary before interrupting the driver without withdrawing queued inputs.
- **Pre-warmed process preparation (`PrepareRuntime`)**: Isolated per kernel and driver (at most 1 per driver and 2 total, 90 s idle TTL), pre-warmed processes only complete initialization in a private empty directory and are consumed strictly by compatible ordinary local new sessions after policy, workspace, hook, and grant checks.
- **Live redacted assistant preview**: Via optional `spi.AssistantPreviewSource`, authenticated local operators can opt in to replaceable in-flight answer previews filtered by the mandatory `Redactor`. Temporary previews never enter the WAL, event bus, or remote control plane.
- **Bounded prior context and lock-synchronized input queues**: Private local new sessions accept `RunSpec.prior_context` (up to 16 KiB) synthesized only at the driver boundary while keeping the semantic `USER_INPUT` record clean. For driver-owned queues, optional `spi.InputQueueSession.WithInputQueue` allows snapshot inspection and atomic edit/withdraw/reorder (`UpdateQueuedInput`) under the exact dequeue lock.
