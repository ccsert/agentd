# agentd.v1 protocol specification

The [Protobuf source](../../proto/agentd/v1) defines messages, RPCs, and wire compatibility. The [SDK guide](sdk-guide.md) describes generated packages and connection setup.

## Service boundaries

`agentd.v1` defines **5 services and 78 RPCs** (see the generated [Protobuf RPC Reference](protocol-reference.md) for every method and message type):

| Service | RPCs | Direction and transport |
|---|---|---|
| [`DaemonService`](../../proto/agentd/v1/daemon.proto) (with [`local_host.proto`](../../proto/agentd/v1/local_host.proto) messages) | 44 | A local CLI, desktop host (`sdk/go/local`), or SDK calls the daemon via a platform socket or TCP and authenticates with the Profile bearer token. |
| [`ControlPlaneService`](../../proto/agentd/v1/control_plane.proto) | 13 | The daemon calls a control plane (`sdk/go/cpkit` or custom service) over an outbound connection. Prefer bidirectional HTTP/2 `Attach`; HTTP/1.1 supports fallback claim, heartbeat, command polling, and event pushes. |
| [`DriverPluginService`](../../proto/agentd/v1/driver_plugin.proto) | 11 | The daemon calls an external Runtime driver via local gRPC. |
| [`HookPluginService`](../../proto/agentd/v1/hook_plugin.proto) | 6 | The daemon calls external lifecycle hooks. |
| [`WorkspacePluginService`](../../proto/agentd/v1/workspace_plugin.proto) | 4 | The daemon calls external workspace providers for preparation, inspection, and cleanup. |

The local server accepts Connect, gRPC, and gRPC-Web. External plugin services use `hashicorp/go-plugin` with gRPC and a standard health service. See [driver and extension integration](driver-spec.md) for handshake and capability requirements.

## Machine enrollment

`ControlPlaneService.EnrollMachine` is an additive unary RPC. The client sends a one-time `enrollment_token`, a `machine` descriptor, a `requested_machine_id`, and an optional `display_name`. The control plane validates and atomically consumes the short-lived enrollment token, then returns `machine_id` and a non-empty machine-scoped `control_plane_token`. Subsequent control plane calls use the machine token as a Bearer credential. Clients with a pre-issued machine token can continue to use `RegisterMachine`.

Response field 3, `control_plane_endpoint`, is an optional override. If omitted, empty, or blank after trimming, the CLI keeps the command-line URL it validated and normalized before calling `EnrollMachine`. A non-empty value must be an HTTP(S) base URL with a host. It may include a path and must be free of user information, query strings, fragments, and embedded whitespace. A valid URL overrides the original endpoint after trailing slashes are removed. An invalid non-empty value makes the CLI reject the response before writing the new credential, publishing the Profile configuration, or saving the machine binding.

The response can recommend `recommended_local_sync_mode` and `recommended_remote_dispatch_mode`. Explicit CLI flags take precedence. The CLI can cache a versioned initial `capability_bundle`. The daemon uses the heartbeat interval and lease TTL from registration. Heartbeat-only enrollment requires explicit server confirmation. See [integration modes and machine enrollment](integration-modes.md).

## Unified RecordEnvelope stream

| Field | Meaning |
|---|---|
| `stream_id`, `seq` | Unique native process stream and a sequence strictly increasing from 1. Together they are the idempotency key. |
| `observed_at` | Observation time recorded by agentd. |
| `session_id`, `run_id`, `turn_id` | Logical conversation, execution attempt, and current turn when known. |
| `native_session_id` | Optional upstream session handle. |
| `agent_path`, `span_id` | Child-agent attribution and optional tool or operation span. An empty agent path represents the root. |
| `redacted` | Indicates that credential redaction changed the record. |
| `payload` | Exactly one of `control_event`, `semantic_event`, and `native_frame`. |

Control events describe lifecycle transitions, delivery, usage, and failures. Semantic events give a normalized view of text, reasoning, tools, interactions, and user inputs. Native frames preserve the upstream protocol evidence alongside the projection. All three share one sequence. Preserve upstream frames after mandatory credential redaction, and declare opaque attribution when the native evidence cannot identify a child agent.

After redaction, the daemon bounds oversized streamed `NativeFrame.raw_json` and `SemanticEvent.{arguments_json,result_json,text}` fields before writing them to the WAL and publishing them to subscribers. JSON previews are valid objects with `truncated`, `original_bytes`, and `preview`. The byte count is measured after redaction. Truncating a native frame sets `NativeFrame.truncated`. Control events and structured terminal summaries follow their existing processing rules.

The daemon records initial prompts, accepted subsequent input, and resolved interactions in the WAL, with idempotent handling for logical input and interaction IDs. `SubscribeEvents` replays after a cursor and can follow live events. Consumers acknowledge only the highest contiguous sequence they have persisted. Native resume can preserve context without replaying any historical records. A reopened process has a new stream tied to its predecessor by `parent_stream_id`.

For direct subscriptions, `after_seq` is the last processed sequence on the specified stream. Only later records are delivered. A Run ID alone selects its current stream. A stream ID alone selects that stream. When both are supplied, the daemon verifies stream ownership before delivering any record and returns `NOT_FOUND` for a nonexistent pair. Run-scoped tokens retain their collaboration and lifetime checks.

The kernel records a driver's terminal signal as `RUNTIME_ENDED` (12) with its reported state, usage and failure. A child runtime ending does not stop the root Run. After draining records and checking cleanup, the kernel atomically commits the final Run state and a single `RUN_TERMINAL`. Subscribers reading older WALs receive earlier terminal signals as `RUNTIME_ENDED` at their original sequence numbers. The stored records are unchanged.

## Lease fencing and hybrid sync

Remote Runs have `lease_epoch > 0`. Control-plane event and terminal writes carry the Run's lease reference. Reject a stale epoch and reconcile held claims on reconnect using `held_run_ids` and `release_run_ids`. Maintain idempotent command identity and event keys. The terminal outbox retries final state. It carries explicit process cleanup evidence, which is separate from a completed turn.

An interaction's `request_id` identifies one decision within its run stream. Clients return it unchanged. Drivers map reused native IDs to different host IDs. After resolution the daemon ignores repeat notifications with that ID. Historical WAL records retain their original sequence numbers.

Local Runs have `lease_epoch = 0`. `SyncLocalRun` reports eligible metadata and `PushLocalEvents` carries WAL frames for `FULL_REDACTED` Runs. `OFF` disables upload, and `METADATA_USAGE` limits it to metadata, status, usage, and a terminal summary. Delayed acknowledgements advance only the revision or cursor acknowledged. A local Run starts `LOCAL_ONLY` and accepts remote collaboration only when explicitly `SHARED` with full redacted sync and policy approval. The actor of an input is carried as an opaque `ActorRef`.

The daemon can send snapshots for different local runs concurrently, with at most one `SyncLocalRun` request in flight per run. Rejected snapshots and transport errors leave the revision pending. Each revision retains its own retry deadline across reconnects. A late rejection cannot delay a newer revision.

Local WAL upload starts after the control plane first accepts `SyncLocalRun`. That first acknowledgement can resume streams with a recorded `not_found` reason. A new capability bundle that permits shared collaboration and full redacted sync can resume active streams with a recorded `permission_denied` reason.

SQLite migration `0009_local_stream_rejection_recovery.sql` adds a rejection reason. Existing rejection flags and cursors retain their meaning, and the reason remains empty for legacy rejections. Metadata acknowledgements and general capability updates preserve those flags. Unacknowledged events in these full-redacted local streams remain available for local replay and are protected from GC. Uploading them again requires explicit authorization for the stream.

`SyncCapabilityBundle` distributes the current defaults and hard policy. Heartbeats advertise bundle changes. The daemon keeps the last accepted bundle for offline application. Per-Run overlays may customize permitted values while locked entries, hard policy, and host artifact allowlists remain enforced.

## Delivery modes and capability probes

| Mode | Contract |
|---|---|
| `NOW` | Inject into the active turn when supported. Replies distinguish successful injection, no active turn, and unsupported steer. |
| `AFTER_TURN` | Start now when idle, or queue for the next turn with a receipt that distinguishes native and local WAL queues. |
| `WHEN_IDLE` | Start only when idle and return busy if a turn is active. |
| `INTERRUPT` | Abort the current turn, wait for terminal evidence, then start another turn. The receipt can report pending abort or failure. |

Supply `command_id` for command idempotency, `input_id` for logical input attribution, and the applicable actor reference. Withdrawal applies only to an input still queued. `CompactRun`, `ForkRun`, and `ListRuntimeSessions` expose native features conditionally. `InputPart` can carry text, an image, or a file reference. A runtime reports unsupported capabilities explicitly.

- `LOCAL` checks installed binaries, version information, and local capability baselines.
- `ACCOUNT` checks authentication and may report quota or contact services.
- `MODELS` can start a bounded probe to discover models and effort options.

Drivers advertise `RuntimeAuthState`, `probed_at`, and a redacted `probe_error`, where applicable. `RUNTIME_AUTH_STATE_NOT_PROBED = 1` covers local-only probes and missing executables. `RUNTIME_AUTH_STATE_UNKNOWN = 5` means a deep handshake succeeded without conclusive authentication evidence. A catalog or advertised login methods alone cannot confirm login. Existing enum numbers remain compatible.

Cold tunnel registration only runs a `LOCAL` probe. When the same process reconnects to the same control plane, `RegisterMachine.machine.runtimes` and the first heartbeat may reuse successful in-memory results from the current heartbeat level (`account` or `models`) within the refresh interval. Each installed runtime must match the local inventory by ID, source, protocol family, version, and executable path. Reuse preserves `probed_at`, the refresh deadline, and any unknown authentication state. Removal, explicit sign-out, probe failure, expiry, or a level change prevents reuse.

Heartbeat probes publish each driver independently. The next heartbeat can include a completed catalog while other drivers are still probing. Re-registration cancels unfinished probes and fences late results from the old connection. Each cached descriptor retains its original timestamp and expiry.

When a catalog expires before reconnection, an idle node without run leases may re-probe previously healthy, unchanged drivers at the configured heartbeat level. All checks share a four-second budget and the registry concurrency limit. Only fresh results are eligible. Timeouts, failures, sign-out, and missing models fall back to local inventory until heartbeat probing. Cold starts and nodes with active runs do not wait for these checks.

When a new capability bundle permits full local synchronization and shared collaboration, active local streams that opted into full sync can retry from the existing acknowledgment watermark. Terminal streams and runs configured for metadata-only or no sync retain their original handling.

## Error taxonomy and recovery

| Representative `FailureCode` suffix | Caller action |
|---|---|
| `RUNTIME_NOT_INSTALLED`, `UNSUPPORTED_OPTION` | Fix runtime installation or requested options. |
| `AUTH_EXPIRED`, `BUDGET_EXCEEDED`, `RATE_LIMITED` | Renew credentials, check the quota ledger, or back off if transient. |
| `POLICY_REJECTED`, `HOOK_REJECTED`, `COLLABORATION_DISABLED` | Check caller authority, Run sharing, and applied policy or hook decisions. |
| `WORKSPACE_BUSY`, `WORKSPACE_ERROR` | Respect the workspace write lease and inspect the workspace or Git error. Busy responses can be retryable. |
| `RESUME_REJECTED`, `RESUME_UNSAFE` | Use explicit native refusal or recovery evidence to decide whether to start a new session. |
| `LEASE_EXPIRED`, `FENCING_REJECTED` | Stop writing under the stale lease and reconcile state. |
| `TIMEOUT`, `IDLE_TIMEOUT`, `PROCESS_CRASHED`, `CANCELLED` | Inspect terminal classification, cleanup evidence, and any recovery handoff. |

`FailureDetail` provides structured causes and retryability, with optional upstream HTTP status, request ID, error type, and retry delay. A `RecoveryHandoff` is a payload associated with interrupted Runs and terminal sync. Its classifications distinguish clean retry, resumable session, dirty workspace, and unknown side effects. An interaction receipt can also carry an explicit expiry and timeout action. Clients should use these fields to choose recovery behavior.

## Workspaces, plugin lifecycle, and usage

`WorkspaceSpec` carries provider routing, managed Worktree options, one optional workspace write-lease wait budget, and snapshot restoration. `GetRunDiff`, `CheckMergeWorkspaces`, and `ApplyWorkspaceMerge` support review and explicit merge apply. A checked tree SHA and idempotency key protect retry and apply behavior. Snapshot export is server-streaming. Snapshot import sends chunks using successive unary requests. Archive transfer requires configured hosts and digest checks.

`ListPlugins` and `ReloadPlugins` surface plugin generations and drain state. Typed plugin options separate credentials from ordinary values. Lifecycle patch messages allow constrained settings and named redaction registration. The daemon revalidates effective policy after applying a patch. `ModelProviderConfig` describes modern provider endpoints and wire modes generically. A locked provider permits a per-Run ephemeral key only when explicitly authorized. Remote Skill content is fetched under host and digest restrictions, with receipts in `applied_skills`.

`UsageMetrics` identify source and whether samples are cumulative or delta. Completeness, model, provider, and caching semantics matter when aggregating. A gateway-authoritative value and a runtime report can describe the same operation. Keep the original source and avoid double counting.

Reconciliation follows the saved WAL cursor across all pages, matching tool and interaction IDs. Unknown usage stays absent. A later root turn or an incomplete scan invalidates a prior completeness claim. Open approvals survive as historical evidence in the handoff and cannot be answered after termination. Missing records and exhausted tracking limits require reconciliation before retry.

## Wire compatibility

The optional `GetStatusResponse.heartbeat_probe_level` field reports the policy loaded by the running process. A present `PROBE_LEVEL_UNSPECIFIED` means heartbeat probes are disabled. Older daemons omit this field. Requesting `skip_runtime_probe` still returns this policy.

Use additive changes to published messages and enum values, and preserve released field numbers and semantics. [Buf](../../buf.yaml) enforces lint and breaking-change checks. `make check-drift` regenerates client and store code and checks for differences. The 37 shared golden [wire fixtures](../../testdata/wire) exercise generated Go, TypeScript, and Java SDKs against common binary Protobuf and ProtoJSON data, including the `EnrollMachine` request and response. Run `make verify` before changing the contract.

- `RunSpec.warm_idle_seconds = 34` defaults to zero and accepts 0–600 seconds. With `close_after_turn`, a successful local-directory session can be reused by a new Run with the same logical session, native handle and startup configuration. Each Run has a separate WAL and terminal state.
- An empty `approval_mode` preserves driver defaults. Explicit `auto` uses native nonblocking execution or automatic approvals within upstream permissions. `unattended` declines requests that require approval or an answer. `ask` defaults to host interaction and declines if host questions are explicitly disabled. `auto` can retain host questions with `user_questions_mode=host`. `unattended` takes precedence. Drivers reject explicit policies they cannot enforce with `UNSUPPORTED_OPTION`. Use `auto` to retain the previous Codex non-interactive approval behavior.
- `auto_safe` approves one eligible locked MCP request only when the structured callback proves its origin and any tool restriction is satisfied. Other requests go to the host by default or with `user_questions_mode=host`. Explicit `user_questions_mode=unattended` instead emits a warning and `INTERACTION_RESOLVED` on denial.
- The current stream projects interaction request IDs in the WAL transaction. A Run stays `WAITING_INTERACTION` until the last pending request resolves. Duplicate or unmatched events and older streams cannot clear other requests. A terminal state takes precedence. Expiry sends a denial. An undeliverable denial or `abort_run` produces `INTERACTION_TIMEOUT` with `failure.details.request_id`.
- `RuntimeCapabilities` adds `supported_approval_modes`, `supports_mcp_allowed_tools`, and `supports_user_config_exclude`. Older peers may omit the declarations. `GetRun` adds up to 128 current pending interaction IDs, kinds, and deadlines with a truncation indicator, plus the applied per-Run approval and user configuration modes.

- Withdrawal applies to input still queued in the driver before dispatch. Codex, Claude, and ACP implement it. ACP withdrawal happens in agentd. Native listing depends on the driver implementation and effective capabilities. For the Claude driver without native listing, `ListRuntimeSessions` returns `Unimplemented`.
- Codex, Claude, Pi, and ACP implement all four explicit approval modes. Codex, Claude, and Pi can enforce per-server `McpServerSpec.allowed_tools`. Claude requires `user_configuration_mode=exclude` and unambiguous naming. Pi covers direct calls and codemode. Claude and Pi implement `exclude`. See the [compatibility matrix](runtime-compatibility.md) for driver constraints and tested versions.
- SQLite migration `0008_run_interactions.sql` adds a nullable applied interaction policy column to Runs and a projection table and sequence index for pending interactions. Existing Runs, event streams, and cursors remain readable after upgrade. Older Runs can have no policy value. To roll back a release, restore the complete pre-upgrade Profile backup before starting the older binary.

The pool holds up to four processes and evicts the least recently parked entry. A persistent `LOCAL_DIR` and a driver with warm support are required. Per-Run workspaces, forks, process-environment credentials, temporary model credentials, and MCP configurations that cannot be bridged use cold startup. Start the next Run with a new `run_id`, the same `session_id`, and the preceding `native_session_handle`. Startup configuration or skill content changes cause a cold start. A parked Run finishes with `CLEANUP_STATE_DEFERRED` and releases its lease. Idle expiry, eviction, drain, and shutdown close the retained process and temporary projections.

Locked tool-only HTTP MCP servers can use a per-session loopback bridge. The process gets a loopback URL and random local bearer token. Each Run establishes a fresh upstream MCP session with its own endpoint and bearer token. Terminal handling revokes credentials and cancels in-flight calls. A changed tool catalog falls back to cold startup. The bridge supports tool discovery and invocation.
- `GetStatus` adds the bound local endpoint and an optional local authentication status. Older daemons may omit them. Diagnostics can set `GetStatusRequest.skip_runtime_probe` and probe selected runtimes via `ProbeRuntimes`.
- `CompleteRunRequest.no_event_stream` marks a failed remote startup that produced no event stream. Its completion can be delivered without a terminal WAL frame.

## Publish one managed commit

`DaemonService.PushRunWorkspace` requires local operator authentication. A Run token cannot invoke it. The request carries `run_id`, `expected_head_sha`, `target_ref`, and a Profile `repo_credentials_ref`. The daemon verifies the completed Run's retained workspace, original repository and commit. It pushes one explicit branch without forcing the update. Success returns `target_ref`, `head_sha` and an independently read `remote_sha`. If confirmation fails, check the remote before retrying. Review and merge remain control plane operations.

## Native protocols

ProtocolFamily adds QWEN (7), DSH (8) and KIMI (9). The original ACP IDs and the external Cursor SDK bridge report ACP. Preserve unknown enum values when forwarding messages.

ProtocolFamily adds BOTTEGA (10), MUSE (11), DROID (12), and QODER (13). Existing wire numbers are unchanged.

## Heartbeat-only registration

A client requesting this mode sets `MachineDescriptor.heartbeat_only` (field 11) at enrollment and every registration. Both responses must include `heartbeat_only` in `server_capabilities`. Reject missing confirmation before saving credentials or starting a tunnel. Servers must check the mode before consuming a token and reject dispatch for these machines. The default remains false. A server advertisement alone never changes the client mode. Heartbeat-only connections require a machine credential and reject endpoint changes and HTTP redirects.

Only unary heartbeats with machine inventory and aggregate occupancy are sent. No held Run IDs, Attach, task sync, command polling or lease traffic are allowed. An additional `sync_capability_bundle` capability enables initial bundle delivery at enrollment or bundle sync at registration. Re-registration repeats negotiation. `GetStatus.machine` reports the active mode.

## Terminal patch preview and verified local merge

- **Managed worktree terminal patch preview**: Remote Runs may explicitly opt in per Run to receive a redacted patch preview (capped at 32 KiB) captured before managed worktree cleanup and delivered with terminal reporting. Local `GetRunDiff` and local sync boundaries remain unchanged.
- **Verified local Git worktree write-back**: `ApplyWorkspaceMerge` supports both Shadow Git original directories and newly created local managed Git worktrees. For local managed worktrees, it verifies shared base commit, unmoved source branch and HEAD, clean working tree and index, directory authorization, and `expected_merged_tree_sha`, then writes regular files with preserved permissions and a rollback journal without staging, committing, or moving refs. Externally reused worktrees, remote clones, restored snapshots, and legacy unbound worktrees are rejected.

## Runtime inventory, anchored fork, effort, and service tiers

- **`GetRuntimeInventory`**: Queries a runtime's native `skills`, `commands`, `mcp_servers`, and `tools` catalogs independently, reporting `AVAILABLE`, `PARTIAL`, `FAILED`, or `UNSUPPORTED` per section (at most 512 entries per section). Optional `cwd` must be within authorized roots. Never invokes inference or returns secrets.
- **Anchored fork (`fork_anchor`)**: Root `TURN_ENDED` events may carry an opaque `fork_anchor`. When `RuntimeCapabilities.supports_fork_anchor` is true, `ForkRun.override_spec.fork_anchor` forks strictly through that root turn. Unsupported or unknown anchors return an explicit error. Direct forks record `metadata["parent_run_id"]`.
- **Live reasoning effort (`SetReasoningEffort`)**: Changes reasoning effort on an idle session for drivers declaring `supports_live_effort`. Succeeds only when runtime readback matches, returning `effective_reasoning_effort`.
- **Optional service tier**: Check both `RuntimeCapabilities.supports_priority` and `ModelDescriptor.supports_priority` before setting `RunSpec.service_tier = "priority"`. Read back the requested tier from `GetRun.interaction_policy.service_tier`.
- **Active-run root usage and subagent attribution**: Active `GetRun` and `ListRuns` return the latest persisted root context usage (`context_used_tokens`, `context_window_tokens`), ignoring child-agent samples. `SUBAGENT_LINKED` links child sessions with optional `parent_session_id` and lifecycle status attributes; child exits never terminate the root Run.

## Desktop host APIs and local interactive controls

- **Dynamic workspace grants**: Enabled only under `daemon run --local --local-auth --listen auto --workspace-grants` on a personal Profile. `GetStatus.workspace_grants_enabled` advertises availability, and `process_id` lets a desktop host verify its spawned child. `CheckWorkspaceAccess`, `GrantWorkspaceAccess`, `ListWorkspaceGrants`, and `RevokeWorkspaceAccess` require local admin authentication. Denied starts return `FailedPrecondition` with `FAILURE_CODE_WORKSPACE_ACCESS_DENIED`.
- **Streaming and cached probes**: `ProbeRuntimes` accepts `max_age_seconds` (capped at 60 s; `0` forces refresh). `StreamRuntimeProbes` yields descriptors as each driver finishes without cancelling already-delivered results. Both support `catalog_only` on explicit `PROBE_LEVEL_LOCAL` and `PROBE_LEVEL_MODELS` requests; see [model discovery](model-catalog.md#fast-ui-catalog-reads-catalog-only).
- **`SessionActivity` action hints**: `GetRunResponse` and `RunSummary` include optional `activity` with `SessionPhase` (`IDLE`, `STARTING`, `GENERATING`, `WAITING_APPROVAL`, `WAITING_INPUT`, `STOPPING`, `RECOVERING`, `FAILED`, `CLOSED`) and UI hints (`can_send`, `can_interrupt`, `is_generating`).
- **Idle-session model switching (`DeliverModelInput`)**: Local admin RPC that switches `TurnModelOptions` (`model`, `reasoning_effort`, `service_tier`) on an idle `RUN_ORIGIN_LOCAL` session with `DELIVERY_MODE_WHEN_IDLE` without restarting the CLI process. Persists `turn_model` atomically inside `runs.interaction_policy_proto` on acceptance and attaches it to the corresponding `USER_INPUT` event while keeping `GetRunResponse.model` as the initial model. Unsupported drivers return `DELIVERY_STATUS_REJECTED_UNSUPPORTED` before sending input.
- **Turn-scoped interruption (`InterruptTurn`)**: Accepts `run_id`, `command_id`, `stream_id`, and `after_seq`, interrupts only the persisted root turn boundary while preserving queued inputs, and rejects stale turns, pending interactions, or unsafe queue states. Never falls back to `AbortRun` or `CancelRun`.
- **Pre-warmed processes & sandbox provisioning (`PrepareRuntime`)**: With `runtime_id` alone, schedules an isolated empty-directory handshake (at most 1 per driver, 2 total, 90 s idle TTL), consumed only when a compatible local `StartRunRequest` sets `allow_prepared_process = true`. With optional `container_image`, `container_runtime`, `count`, `ttl_seconds`, and `pull_if_missing` (also dispatchable remotely via `CommandEnvelope.prepare_runtime`), pre-pulls allowlisted sandbox images and starts bounded-TTL standby containers under `max_sandbox_containers`.
- **Container sandbox & node telemetry (`ContainerSandboxSpec` / `NodeResources`)**: `WorkspaceSpec.sandbox` configures non-root in-container execution (`container_runtime`, `limits` with `optional bool read_only_rootfs`, `extra_mounts`, `PER_RUN` / `PER_SESSION`, `idle_ttl_seconds`, `sandbox_scope_id`, `force_new_container`); `PolicyGuardrails` adds `require_isolated_runtime_for_remote` and image/runtime allowlists; `CapabilityBundle` adds `sandbox_images`; `HeartbeatRequest` and `GetStatusResponse` report host `NodeResources`. See [container-isolated execution](sandbox-execution.md).
- **Live assistant preview**: Authenticated local operators owning a local-only Run may set `GetRunRequest.include_assistant_preview` and `SubscribeEventsRequest.after_assistant_preview_revision` to read Redactor-filtered replaceable preview text without writing to WAL or remote sync.
- **Scoped workspace write and guarded cleanup**: `RunSpec.require_workspace_write` requires `supports_workspace_write` and confirms write policy before the first message. `CleanupRunWorkspaceRequest.require_unchanged` forbids force removal, branch deletion, or touching plain directories; `GetRunResponse.guarded_cleanup_supported` and `WorkspaceSummary.removed` expose eligibility and state.
- **Bounded `prior_context`**: Up to 16 KiB of reference text for new private local Runs, synthesized only at the driver boundary while keeping semantic `USER_INPUT` records clean.
- **Input queue editing (`UpdateQueuedInput`)**: Reads a versioned queue snapshot from `GetRun` and applies one atomic action (edit text, withdraw, move up/down) under the driver dequeue lock. Records redacted corrections correlated by `input_id`.
- **Local concurrency limit and idle capacity release**: `SetLocalConcurrency` updates and persists `max_concurrent_runs` (1–64) atomically on personal standalone Profiles (checked against `expected_max_concurrent_runs`; locked if overridden by environment). Idle resident local sessions release `active_run_count` and startup admission slots until woken by a follow-up turn; remote leased Runs, incomplete first turns, active tools/subagents, and pending/queued/waiting/stopping Runs continue holding capacity.

## Structured output, anti-fencing, and ephemeral MCP tokens

- **Structured output validation**: Codex forwards native `outputSchema` in `turn/start`. The kernel validates candidate JSON fragments against `output_schema_json` and picks a schema-valid result, failing with `FAILURE_CODE_OUTPUT_SCHEMA_INVALID` under `strict_output_schema = true` when none match.
- **Terminal anti-fencing (`IsTerminalAcked`)**: Tunnel polling skips Runs whose terminal state is already acknowledged locally, preventing retroactive fencing across reconnects or lease boundaries; `cpkit` likewise guards a machine's own completed Runs from fencing on subsequent `ClaimRuns`.
- **Ephemeral HTTP MCP bearer tokens**: Locked HTTP MCP servers opted in via `allow_ephemeral_bearer_token` may receive per-Run bearer tokens through `BeforeStartRun` patch field `mcp_bearer_tokens`. Tokens stay in memory, never pass to downstream hooks, and are registered with the `Redactor`.
