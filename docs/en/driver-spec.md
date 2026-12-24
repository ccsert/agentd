# Runtime drivers and extension specification

agentd v0.22.0 provides twelve built-in protocol families and twenty built-in Runtime registrations. Register more ACP-compatible CLIs with YAML or implement a gRPC plugin in Go, TypeScript, Python, or Rust. Each driver advertises what its actual native protocol and installed version can do. See the [Runtime compatibility matrix](runtime-compatibility.md) for live-verified vs. protocol-simulated coverage across OS targets.

## Driver and session primitives

- `Probe` reports local installation and version, capabilities, and optional account and model discovery at `LOCAL`, `ACCOUNT`, or `MODELS` depth.
- `OpenSession` creates or resumes an isolated session and returns its native handle, effective capabilities, and stream identity. Unsupported options and incompatible resume requirements fail explicitly before executing the request.
- A Go session that also discards queued turns on abort implements the optional `spi.QueueReportingSession`. Its `AbortWithQueueReport(ctx, reason)` returns the number of queued turns actually removed, even if interruption of the active turn later fails. The kernel releases only those reservations. Codex discards queued inputs on abort. ACP and Claude keep them queued.
- Each distinct interaction in a run stream needs a unique host request ID. Reuse the ID for a repeat notification of the same pending request. Drivers and plugins map reused native IDs to fresh host IDs and report the host ID on resolution.
- `Deliver` implements `NOW`, `AFTER_TURN`, `WHEN_IDLE`, and `INTERRUPT` with explicit receipts. `Abort` stops the active turn. `Withdraw` operates on queued input. `AnswerInteraction` handles questions and authorization requests.
- `Events` projects control and semantic events while retaining native frames in one lossless stream. Closing a session reports process cleanup separately from turn completion.
- Native compaction, session discovery, and forking are capability-gated. A driver reports only the attribution tier supported by native evidence.

Run each session in a dedicated native process. Use explicit arguments, host-approved environment, and the `procgroup` abstraction to reap descendants. Process-level `HOME`, working directory, credentials, or MCP tools must remain scoped to the intended session.

## Built-in protocol families

| Family | Native transport | Capabilities and runtime coverage |
|---|---|---|
| `codex` | Codex app-server JSON-RPC over stdio | Native thread start, resume, fork, list, and compaction. Multimodal turns, steer, nested attribution, and account and model probes. |
| `claude` | Claude Code bidirectional stream-json over stdio | Resume and fork, multimodal content, control messages for account/model discovery, permissions, steering, cancellation, and compaction where supported. |
| `pi` | Pi `--mode rpc` over stdio | `get_state`, `get_available_models`, and offline `auth check` probes, plus prompt, steer, follow-up, abort, compact, native fork and listing, and preserved native frames. An idle turn leaves the session available for another turn. |
| `cursor` | Cursor Agent `-p --output-format stream-json --stream-partial-output` | Native resume and model selection, incremental text and tool events, and process-group cleanup. Auth probe reports `NOT_PROBED` when reliable auth evidence is unavailable. |
| `dsh` | DSH SDK JSON-RPC over stdio | `dsh-native` handles native child sessions, approval, usage and workspace-scoped resume. |
| `qwen` | Qwen Code SDK stream-json | `qwen-native` handles resume, interruption, queued input, permissions, HTTP and stdio MCP. |
| `kimi` | KAP over HTTP and WebSocket | `kimi-native` runs isolated, explicitly automatic text sessions against an OpenAI Chat provider. |
| `bottega` | serve over JSON Lines | [Bottega](bottega.md) supports resume, steering and cancellation. |
| `droid` | exec over stream-jsonrpc | [Factory Droid](droid.md) checks permissions before sending text. |
| `muse` | serve over MSP JSON-RPC | [Muse Code](muse.md) supports resume and fork at a turn. |
| `qoder` | --sdk daemon v2 | [Qoder](qoder.md) separates the private handshake from turn events. |
| `acp` | Agent Client Protocol, JSON-RPC over stdio | OpenCode, Antigravity, Gemini CLI, Qwen Code, Kimi, Grok, DeepSeek Harness, Devin, and CodeBuddy presets, plus declarative third-party ACP clients. Withdraws locally queued input. Account and model discovery, fork, list, resume, and multimodal content depend on the handshake and preset adapters. |

## Register a Runtime with runtimes.d

Put a YAML file in `~/.agentd/runtimes.d/` or the Profile's `runtimes_dir`. The manifest selects an executable and its actual ACP subcommand and arguments.

```yaml
apiVersion: agentd.dev/v1
kind: RuntimeManifest
metadata:
  id: custom-acp
  displayName: Custom ACP Agent
spec:
  protocolFamily: acp
  executable: my-agent
  args: ["acp"]
  versionArgs: ["--version"]
  envAllowlist:
    - MY_AGENT_API_KEY
  capabilitiesOverride:
    supportsResume: true
    supportsSteer: false
    attributionTier: opaque
```

Confirm the capabilities and auth state with `agentd runtime list --level local` and, when appropriate, `--level account` or `--level models`. Use only overrides that match actual behavior. See [manifest examples](../../examples/runtimes.d/README.md).

## External gRPC plugin SPIs

Plugins implement the standard `grpc.health.v1.Health` service, declare `api_version = "1"`, and complete the `hashicorp/go-plugin` handshake. Install them in the Profile's `plugins_dir`. Use a SHA-256 allowlist to approve installed binaries and control activation with the Profile's plugin lifecycle.

| Kind | Binary prefix | Cookie environment | Contract |
|---|---|---|---|
| Runtime driver | `agentd-driver-` | `AGENTD_DRIVER_PLUGIN=agentd-v1-driver-spi` | [`DriverPluginService`](../../proto/agentd/v1/driver_plugin.proto) |
| Workspace | `agentd-workspace-` | `AGENTD_WORKSPACE_PLUGIN=agentd-v1-workspace-spi` | [`WorkspacePluginService`](../../proto/agentd/v1/workspace_plugin.proto) |
| Lifecycle hook | `agentd-hook-` | `AGENTD_HOOK_PLUGIN=agentd-v1-hook-spi` | [`HookPluginService`](../../proto/agentd/v1/hook_plugin.proto) |

Driver plugins can implement `CompactPluginSession` and `ListPluginSessions`. The host detects older plugins without these RPCs. Workspace plugins route via `WORKSPACE_MODE_PLUGIN` and `WorkspaceSpec.plugin_driver`, with options in `WorkspaceSpec.plugin_options`. They prepare workspaces and may implement final-state inspection and cleanup. External failures are bounded by the adapter and process boundary.

The [plugin examples](../../examples/plugins/README.md) cover templates and language-specific dependencies. `PluginOptionSchema` defines types, enum values, defaults, and required options. Plain settings are Profile-scoped, while secret values live in the credential store and enter the approved plugin environment as `AGENTD_PLUGIN_OPT_*`. The daemon registers those secrets for redaction. On reload, the application stages and verifies an incoming generation, swaps registry entries, and drains existing references before closing the old generation.

## Lifecycle hooks and hooks.d

Use a persistent hook plugin or register a declarative hook in `~/.agentd/hooks.d/*.yaml`. Declarative hooks declare an executable, argument array, stage, timeout, and failure policy. The daemon sends a bounded ProtoJSON request on stdin and reads the bounded response on stdout. Hooks execute as scoped child processes.

| Stage | Default behavior and purpose |
|---|---|
| `BeforeStartRun` | Fail closed. Admit or patch the Run. The daemon revalidates hard policy after the patch and registers new secrets for the Redactor. |
| `AfterWorkspacePrepare` | Fail closed. Prepare environment or metadata. A rejected workspace is rolled back when a cleanup provider exists. |
| `BeforeDeliverInput` | Fail closed. Review or amend subsequent input. |
| `EvaluateInteraction` | Fail open. Evaluate the interaction asynchronously, auto-answer when allowed, or forward to a human or control plane. |
| `AfterRunCompleted` | Fail open. Perform final metadata and archival work after terminal persistence and before workspace cleanup. |

The [official Secret Vault hook](../../cmd/agentd-hook-secret-vault/README.md) resolves authorized credential placeholders, annotates the prompt with environment names when configured, injects values into the child environment, and supplies named placeholders for record redaction. The standalone Profile vault keeps protected values separate from its metadata index.

## Model providers, Skills, and native session state

`ModelProviderConfig` describes provider identity, wire API and base URL, model defaults, headers, and a Run-scoped credential. Drivers apply supported overrides within the session and leave the host's normal sign-in and CLI configuration intact.

| Family | Provider configuration |
|---|---|
| Codex | Per-process `-c` overrides in the managed home use environment references for credentials and headers. Without a persistent session store, a temporary `0600` TOML file references the API key in the environment and contains any custom header values. |
| Claude | Child environment such as `ANTHROPIC_BASE_URL` and `ANTHROPIC_API_KEY`. Temporary MCP configuration is scoped to scratch storage. |
| Pi | A temporary `PI_CODING_AGENT_DIR` holds configuration with environment references like `${AGENTD_PI_API_KEY}` and `${AGENTD_PI_HEADER_<N>}`. Use a Pi version that supports those references. The native session store lives separately. |
| ACP / OpenCode | Generated temporary configuration and inline overrides use `{env:AGENTD_OPENCODE_API_KEY}` and matching header environment references. |
| Other runtimes | Only accept provider fields and credential transports that the driver can apply. Explicitly reject unsupported model, wire API, or header overrides. |

Drivers clean up their temporary provider configuration when the session closes. When the Vault hook supplies a key, the host resolves the placeholder before launch and applies named redaction to output. The Run scope also applies to Skill and MCP injection. Skill packages are validated, projected outside the checkout, and cleaned up when the session closes. Remote bundles require an allowed host and a digest. Conditional MCP injection respects the runtime's supported transports and available tool restrictions.

## Workspace adapters and same-group visibility

The linked and Shadow Git providers support separate checkouts, safe merge previews, diffing uncommitted changes, and explicit optimistic merge apply. Shadow Git stores its baseline outside the original directory. `WorkspaceSpec` controls the target, detached HEAD, ownership, cleanup policy, and a bounded writer wait. The provider preserves externally managed worktrees and uses a recovery journal when applying shadow changes.

Enable same-group visibility explicitly within policy. The daemon can expose scoped Host MCP Broker tools or issue a short-lived `AGENTD_RUN_TOKEN` for the supported local calls. Return data is redacted and a terminal Run's token is revoked.

`spi.ArtifactStore` routes snapshot storage through the registry. The default `localfs` backend persists archives by snapshot key under the Profile's artifact root and records their SHA-256 digests. `WorkspaceSnapshottable` provides portable Git bundle and file snapshots, including eligible uncommitted files, with bounded export/import and authorized restores. Startup reconciles ephemeral files under `scratch_dir` while durable native session state stays in the session store.

## Readiness and upstream failures through v0.19.0

`RuntimeAuthState` distinguishes `AUTHENTICATED`, `UNAUTHENTICATED`, `NOT_PROBED`, `UNKNOWN`, and `PROBE_FAILED`. The readiness descriptor can include `probed_at`, a sanitized `probe_error`, and Runtime-provided `quota_windows`. The runtime registry bounds parallel probes and gives each started driver a separate deadline. Heartbeats read the asynchronous cache, which debounces short-lived failures and empty catalogs. Built-in ACP presets prefer available native discovery results and fall back to handshake metadata. ACP continues to provide the session, multi-turn input, cancel, and MCP APIs.

Codex bounds startup and account lookup separately at 12 and 10 seconds. If `account/read` fails after the handshake, `codex login status` can confirm local login. The paginated model catalog, quota lookup, and configuration read have 6-, 3-, and 2-second budgets. Model discovery reads the catalog and configured selection first and reserves time for cleanup. When the remaining deadline cannot accommodate a separate quota lookup, the driver keeps any windows from the account response and leaves the optional lookup to a later probe. Up to three Runtime probes run concurrently. Each driver gets 40 seconds after acquiring a slot, subject to the caller's deadline. A single transient failure, loss of authentication evidence, or empty catalog keeps the previous heartbeat snapshot. Explicit authentication results take effect immediately.

The drivers use structured upstream failure classification so the control plane can respond to authorization expiry, exhausted budget, policy rejection, transient rate limits, and server errors. Preserve the observed HTTP status, upstream request ID, retry delay, and error type where available. Claude Code converges quickly after two consecutive non-retryable `401` or authentication failures without stream progress, then collects the child process. Transient `429` and `503` retain recovery behavior. Usage reports preserve source, scope, and completeness for accounting.

See [the protocol](protocol-v1.md) for errors and delivery receipts or [operations](operations.md) for deployment workflows.

## Approval capabilities and temporary files

The Codex, Claude, Pi, and ACP drivers support `auto`, `ask`, `unattended`, and `auto_safe`. The agentd Cursor driver launches print mode using the explicit executable `cursor-agent` and accepts `auto` or the default behavior.

- Codex runs, probes, and lists sessions using the respective native and managed `CODEX_HOME` / `CODEX_SQLITE_HOME` views. Host approval verifies `approvalsReviewer=user`. Codex configuration enforces per-server `allowed_tools`. Automatic MCP elicitation approval requires a verified registration, a locked server with no per-tool restriction, and an explicitly empty form. Injected providers use `OPENAI_RESPONSES`. Version `0.175.0` rejects `wire_api="chat"` and offers no startup mode that disables all user configuration while preserving the original session storage view, so the driver rejects `exclude`.
- Claude per-server `allowed_tools` requires `exclude` and unique, unambiguous names. Before the first turn the driver checks effective `permissions.ask` via `get_settings`, and registration provenance and raw tool names via `mcp_status`. Approval uses structured tool names. The account probe recognizes API-key-only configuration via `ANTHROPIC_API_KEY`. The model probe maps `get_context_usage` to the applied model verified by `get_settings`. The current driver does not implement `ListSessions`.
- Pi uses managed configuration and the embedded `managed.ts` extension for approvals, host questions, `exclude`, stdio MCP, and Streamable HTTP MCP. Per-server `allowed_tools` covers direct calls and codemode. `ListSessions` pages through persistent native sessions, and fork invokes `--fork`. Offline `auth check` reporting `ready` confirms local credential availability only.
- ACP permissions use structured tool names. The driver supports withdrawing input that is still in the agentd queue. Native capabilities depend on the handshake and preset adapters. OpenCode 2.5.1 discovery uses `--standalone models`, `debug config`, and `auth list --format json`. Provider injection writes V2 `providers` configuration with a V1 fallback. Connection records provide local credential evidence. The generic driver cannot enforce per-server `allowed_tools` and has no per-Run `exclude` implementation. For `antigravity`, session listing filters by `cwd`. For `gemini`, `gemini --list-sessions` supplies UUIDs usable with `session/load` when the ACP listing RPC is absent.

See the [compatibility matrix](runtime-compatibility.md) for tested CLI versions and verification scope.

Claude honors a writable absolute temporary path from the child environment. If it cannot create files there or the path is missing, the driver creates a private directory under Profile scratch and cleans it after process-group exit.

## Repository access and publication

A repository resolver receives a normalized remote, a purpose and, for writes, the full destination branch. The workspace provider independently validates the returned grant and checks its expiration for every network operation. Run credentials are consumed during preparation. The runtime gets neither the repository entry nor its reference. A managed cache is bound to its original normalized remote through an opaque digest in the daemon's inventory. See [configuration](configuration.md) for the grant format and [CLI reference](cli-reference.md) for operator actions.

### Managed directory ownership

A provider can return the write key at the end of preparation. The kernel acquires that lease before taking ownership. If another Run holds it, the failed startup must leave the managed directory intact. Cleanup and publication check the inventory owner, session, provider and path under the workspace lease. An older Run cannot remove a directory that has been handed to another Run.

Transfer the session directory only after runtime startup and metadata persistence. A failed reuse keeps the previous owner and files. Record an unowned directory for later collection even when cancellation follows creation immediately.

The manifest option `spec.capabilitiesOverride.disableMcp` rejects required MCP servers before startup and skips optional servers. It also restricts negotiated capabilities. The optional Cursor SDK adapter uses this setting.

## OpenCode host approvals

In explicit ask mode, each injected HTTP MCP tools/call requires a one-time host decision before forwarding, including on resume. The loopback adapter exposes only tools even when an upstream gateway also advertises prompts, resources or completions. Discovery needs no decision. A required gateway that cannot be guarded fails startup. CLI-native actions, local reads and stdio still depend on the upstream permission callbacks. The adapter preserves local permissions and leaves other approval modes unchanged.

## Optional runtime SPIs and v0.22+ driver behaviors

| Optional SPI | Purpose and key invariants |
|---|---|
| `spi.RuntimeInventoryReader` | Independently lists native Skills, commands, MCP servers, and tools (`GetRuntimeInventory`) with explicit per-section states (`AVAILABLE`, `PARTIAL`, `FAILED`, `UNSUPPORTED`). Never runs inference or exposes secrets. |
| `spi.EffortSession` | Applies `SetReasoningEffort(ctx, level)` serially on an idle long-lived session and confirms via readback. Rejects unsupported levels or busy sessions without reopening the session. |
| `spi.ContextUsageReader` | Read-only fallback used during `GetRun` to fill missing `context_used_tokens` / `context_window_tokens` from the driver's verified local cache (e.g. DSH session snapshots), scoped strictly to the Run's time window and never overwriting existing samples. |
| `spi.ModelInputSession` | Delivers a `WHEN_IDLE` turn with explicit `TurnModelOptions` (`DeliverModelInput`) without restarting the process. Must return `DELIVERY_STATUS_REJECTED_UNSUPPORTED` before sending any message if unsupported. |
| `spi.TurnInterruptSession` | Interrupts only the observed root `turn_id` (`InterruptTurn`) while preserving queued inputs (implemented by Codex, ACP, and Qwen). |
| `spi.ProcessPreparer` | Initializes an isolated empty process ahead of `OpenSession` (`PrepareRuntime`). Never creates a native session or submits input. DSH applies a 600 ms default-catalog request cap and defers legacy `settings.yaml` migration until real startup. |
| `spi.AssistantPreviewSource` | Streams replaceable, Redactor-filtered in-flight assistant answer previews (DSH `agent/assistant-stream`) without entering WAL or remote sync. |
| `spi.InputQueueSession` | Exposes snapshots and atomic single-action edits, withdrawals, or moves (`UpdateQueuedInput`) under the exact driver dequeue lock. |
| `spi.SandboxExecutor` / `SupportsSandboxExecution` | Optional execution boundary attached to `spi.OpenRequest.Sandbox` by container workspace providers (`docker`), providing `Workdir()`, `ResolveStaging(kind)`, and `StartProcess(ctx, spec)` with secret-safe `-e KEY` env forwarding. Adapted drivers opt in via `SupportsSandboxExecution() == true`; unadapted drivers fail closed with `FAILURE_CODE_UNSUPPORTED_OPTION`. |
| `spi.SandboxProvisioner` / `spi.SandboxIdleReclaimer` | Optional workspace provider interfaces for allowlisted image pulls and bounded standby slots (`Provision`), digest-cached in-container probing (`ProbeImageRuntimes`), startup orphan reaping (`ReapOrphans`), telemetry (`SandboxMetrics`), periodic idle eviction (`ReclaimIdle`), and shutdown teardown (`CloseSandboxes`). |

Additional driver guarantees:

- **ACP explicit host denial**: When the host explicitly denies without specifying an option, ACP prefers `reject_once` and falls back to cancel rather than picking a permanent denial. Timeouts are marked on context via `spi.InteractionTimedOut` without changing wire fields.
- **Codex turn options and shutdown**: `serviceTiers` exposes `priority` (with `additionalSpeedTiers` compatibility for `fast`) and sends `serviceTier` only when requested. `turn/start` forwards native `outputSchema`. `require_workspace_write` confirms `workspace-write` before sending the first prompt. Shutdown closes `stdin` before terminating the process group and waits briefly after `SIGKILL` to prevent spurious `CLEANUP_STATE_TIMEOUT`. Both Codex and DSH preserve native child model metadata.
- **Verified local Git merge write-back**: For newly created managed local Git worktrees, `ApplyWorkspaceMerge` checks shared base, unmoved source branch and HEAD, clean working tree and index, directory authorization, and `expected_merged_tree_sha`, then writes regular files with preserved permissions and a rollback journal without staging, committing, or moving refs.
- **Bounded `prior_context`**: Synthesized as reference text immediately before the current user input only at the driver boundary; semantic `USER_INPUT` records preserve the user's original text and `input_id`.
