# Changelog

All notable changes to `agentd` are documented in this file.

`agentd` is currently in **Pre-1.0 (`0.x.y`)**. During Pre-1.0, `agentd.v1` Protobuf contracts evolve strictly in a backward-compatible manner (enforced by `buf breaking` in CI), while minor versions introduce new capabilities and hardening milestones.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

---

## [0.22.0] - 2026-12-21

### Added
- Discover native skills, commands, MCP servers and tools with explicit per-section completeness.
- Fork supported Codex and Claude sessions at a verified root turn. Read back Pi reasoning effort on idle sessions.
- Add TypeScript session trees, turn groups and diagnostics, and an opt-in Go Responses namespace adapter.
- Exercise two pinned CLI sets with isolated model and MCP fixtures.
- Add built-in isolated `dsh`, `kimi` and `qwen` drivers, an optional Cursor SDK bridge, and native session integrations for `bottega`, `droid`, `muse` and `qoder`.
- Add opt-in lightweight node registration and heartbeat-only connection mode (`feature/heartbeat-only`).
- Add desktop host and local session SDK with dynamic directory authorization, tiered runtime probing, and unified session/turn status and action hints.
- Extend `sdk/go/cpkit` with `DeliverInput`, cursor-based `ReadRunEvents`, `WaitRunEvents`, `AbortTurn`, and confirmed completion state for polling consumers.
- Support live session model switching, local catalog previews, live answer previews, turn-scoped interruption preserving queued inputs, persisted personal concurrency limits, Codex priority service tiers, native Codex `outputSchema` forwarding in `turn/start`, verified local Git merges without moving refs or staging changes, per-run ephemeral bearer tokens for opted-in locked HTTP MCP services, and persisted root usage exposure for active runs.

### Changed
- Separate model discovery from account and quota diagnostics, reuse usable partial catalogs, prepare one-shot local processes, bound DSH catalog waits, and keep bounded prior context separate from current user input.
- Manage pending local inputs under the driver dequeue lock and preserve synchronized DSH settings.

### Fixed
- Harden structured JSON output extraction (`output_schema.go`) with multi-candidate schema-valid selection, avoid fencing a machine's own completed runs in `cpkit`, and guard already-acked terminal runs (`IsTerminalAcked`) against retroactive fencing in the tunnel poller.
- Harden Codex process shutdown by closing stdin before process-group termination and waiting briefly after `SIGKILL` to prevent `CLEANUP_STATE_TIMEOUT`.
- Release node capacity for idle resident sessions, preserve native child model metadata, confirm scoped Codex writes and guard retained worktree removal, preserve one-time ACP host denial without cancelling the turn, isolate macOS login keyring from temporary `HOME` and unattended profiles, enforce host decisions before OpenCode injected HTTP MCP tool calls, accept tool catalogs on multi-capability approval endpoints, recover missing context usage from verified DSH session snapshots, and initialize inventory scratch space on first use.

## [0.21.0] - 2026-12-14

### Fixed
- Keep child usage out of root summaries and invalidate stale context on provider or model changes, including crash replay.
- Preserve pending ACP tool arguments on completion, close cancelled tools and suppress repeated completion notifications.
- Reconstruct nested Claude paths and negotiate background child updates for OpenCode 2.3+ on the v2 line.

### Added
- Expose immediate fork provenance, TypeScript run views and opt-in managed MCP loopback checks for Codex and OpenCode.
- Guide Code Mode discovery and distinguish projected skill files from native tool registration.

## [0.20.0] - 2026-12-13

### Added
- Report model catalog availability separately from account readiness. Publish completed probes independently and refresh stale catalogs when idle nodes reconnect.
- Report the active heartbeat probe level so operators can tell when a running daemon needs to restart after a configuration change.
- Support opt-in redacted patch previews of up to 32 KiB for managed worktrees. Authenticated local operators can use `agentd workspace-push` to publish a completed run's commit to a permitted branch and verify the resulting remote SHA.

### Changed
- Count workspace preparation and runtime startup against node capacity. Renew leases independently of slow uploads on other runs. Preserve ordered command acknowledgements across polling and Attach reconnects.
- Reuse ephemeral workspaces only on explicit session opt-in. Keep the previous owner's files if startup fails, and verify current ownership before cleanup and push.
- Distinguish driver exit (`RUNTIME_ENDED`) from the single final `RUN_TERMINAL` in live streams and legacy replay. Historical payloads and sequence numbers remain intact.
- Keep the model display name for configured DSH defaults. Exercise installed drivers through isolated loopback fixtures.

### Fixed
- Give separate host IDs to approvals when native IDs are recycled. Replayed records cannot reopen a settled approval. Queue concurrent evaluations per run and cancel obsolete hooks when the host answers. Sensitive questions still require a human response.
- Isolate credential tests from the system keyring and inherited master keys to prevent macOS Keychain prompts during test runs.
- Keep local snapshots, event uploads and terminal reports moving when unrelated runs stall. Persist per-revision retry deadlines across restarts.
- Interrupt blocked input and approval calls on cancellation. Discard expired queued commands and close pending approvals when their native turn ends.
- Isolate lifecycle locks by run ID and deduplication locks by command ID. Waiting to start a run or process a duplicate command respects cancellation.
- Reconstruct interrupted runs from the entire WAL, including observed usage, outstanding decisions and tool identities. Preserve unknown usage when the driver provided no sample.
- Preserve the original polling destination and lease when a command is delivered again. Reclaim expired run history without losing pending command receipts.
- End an ACP handshake promptly when the launcher exits but a descendant keeps the output pipe open. Allow a final response to drain before cleanup.
- Recheck Unix process groups after the leader exits. Confirm cleanup only when the operating system reports that the isolated group is gone.

### Release verification
- Bind the five release archives to the tested commit and checksum manifest. Require exact archive matches and reuse the reviewed SPDX files on publication.
- Exercise the default local transport as well as authenticated TCP during crash recovery. Check descendant exit on Windows and require all release tests to run.

### Upgrade notes
- Upgrade the controller first. Repository credentials require an explicit remote, permitted operations and expiry. Reissue legacy grants before dispatching authenticated work.
- Back up the stopped Profile before applying migrations `0010_command_ack_outbox`, `0011_command_delivery` and `0012_local_sync_retry`. See [upgrade and rollback](docs/en/operations.md#pre-10-upgrades-and-releases) for archive checks and local rehearsals.

## [0.19.0] - 2026-12-11

### Added
- Discover models and authentication through the native CLIs for OpenCode, Gemini, Kimi, Antigravity, and Grok with ACP fallback. Add the built-in DeepSeek Harness (`dsh`) runtime and report `RUNTIME_AUTH_STATE_UNKNOWN` when the probe cannot establish authentication state.
- Add per-Run approval modes and structured `RecoveryHandoff` facts for completed, failed, and recovered Runs. `auto_safe` lets supported drivers approve eligible locked MCP operations once and routes other requests to the host.
- Reuse eligible Codex, Claude, and ACP sessions through `warm_idle_seconds`. Parked Runs release their workspace leases and report `CLEANUP_STATE_DEFERRED`. Locked HTTP MCP tools use Run-scoped upstream sessions and credentials.
- Add `agentd diag <run_id>` with optional JSON output for redacted Run diagnostics.
- Add periodic storage maintenance with configurable retention, and use `agentd doctor --explain-config` to report effective settings and their sources.

### Fixed
- Harden ACP model selection and startup error reporting, allow up to 15 seconds for native session resume within the startup budget, and preserve structured failures when reporting rejected Run claims.
- Honor delivery modes across active and idle turns, and bound concurrent runtime probes. Resume syncing active local WAL streams when a capability policy update permits it.
- Deduplicate daemon log output when the foreground stream already points at the log file. If Windows blocks rename because the file is in use, publish a complete backup before truncating in place so later writes and `daemon logs -f` can continue.
- Preserve Windows named-pipe connections when the HTTP server aborts a pending read between requests, so subsequent event subscriptions keep a live request context.
- Register local Runs before uploading their events. Preserve unacknowledged history during garbage collection. Existing streams with an unknown rejection reason stay available for local replay and require explicit authorization before upload.
- Apply Git ignore rules consistently when creating Shadow Git snapshots, including character classes and multibyte filenames.

### Changed
- Update Go dependencies to pflag 1.1.0 and x/sys 0.51.0, and build the TypeScript SDK with TypeScript 7.0.2.
- Generate and run the Java SDK with Protobuf 4.36.2. Build its tests with Maven Surefire 3.6.1 and JUnit Jupiter 6.1.3.
- Update the release workflow to `goreleaser-action` v7 and the Syft installer action v0.24.4.
- Store newly written Vault secrets and sensitive plugin options as authenticated ciphertext. For rollback, restore the complete pre-upgrade Profile and its key material before starting the old binary.
- Batch eligible WAL writes, wake tunnel sync when records arrive, and bound large record fields after redaction.
- Update `golang.org/x/net` to v0.64.0 and require a candidate vulnerability scan and archive upgrade and rollback tests before publication.

---

## [0.18.2] - 2026-12-09

### Added
- Expose `default_model` and `is_default` in runtime discovery. Parse upstream model context limits where reported by Codex, Claude, and ACP. The bilingual `watch`, `chat`, `status`, and `runtime list --level models` views show the available context usage or limits.
- Report Codex quota windows from `account/rateLimits/read` when account readiness is confirmed and `account/read` supplies no quota data.
- Prepare a fresh ephemeral work directory for eligible remote runs without a repository and clean it up with the run lifecycle.

### Fixed
- Read Grok model metadata through ACP extensions and derive ACP authentication status from account evidence. Handle Codex MCP form and URL elicitation, including fieldless approval for policy-locked MCP servers.
- Honor `close_after_turn` for eligible remote runs. Persist permanent local stream rejections and stop retrying rejected streams.
- Harden the `connect` daemon lifecycle and scope keychain credentials to each Profile's `data_dir`.
- Give Codex model discovery a 15-second probe budget, with individual timeouts for model listing, quota, and configuration reads. Allow 20 seconds for a heartbeat refresh and debounce transient probe failures and empty catalogs. Render `probe_failed` as a red failure in both CLI languages, with the Chinese label `探测失败`.

### Documentation
- Document how orchestrators discover model context limits, track current occupancy, and use source-attributed gateway metadata when runtime limits are unavailable.

---

## [0.18.1] - 2026-12-09

### Added
- **One-step control-plane enrollment**: Added `ControlPlaneService.EnrollMachine`, `agentd connect` / `agentd disconnect` (with `--enroll-token`, `--machine-token`, `--install-service`, atomic candidate validation, and OS keychain/0600 credential storage), `examples/minimal-control-plane` enrollment support, and cross-language golden wire fixtures #35–#36.
- **Bilingual & colored terminal UX**: Added global `--lang auto|zh|en` (`AGENTD_LANG` + automatic `LC_ALL`/`LC_MESSAGES`/`LANG` detection), `--color auto|always|never` (`NO_COLOR`/`CLICOLOR_FORCE`/`TERM=dumb`/TTY-aware, never coloring `--json`), grouped bilingual Cobra `--help`, CJK + ANSI display-width aligned tables, 10 actionable bilingual error recovery hints, and upgraded interactive `agentd chat` / `watch` rendering (banner, TTY prompt, `/help`, `/detach`, `--keep-alive`, dimmed reasoning, colored tool badges, and copy-pasteable approval prompts).
- **Bilingual VitePress documentation site & Runtime Compatibility Matrix**: Published Chinese-first (`/`) + English (`/en/`) GitHub Pages docs site with auto-generated Protobuf RPC reference (5 services / 65 RPCs), `docs/integration-modes.md`, `docs/runtime-compatibility.md` (`Verified` / `Simulated` / `Experimental` / `Unsupported` matrix), and formalized `internal/core` boundary guidelines in `docs/ROADMAP.md`.

### Fixed
- **Per-profile single-instance daemon lock (`daemon.lock`)**: Acquire a cross-platform non-blocking exclusive profile lock before opening SQLite, running crash reconciliation, or sweeping scratch directories so accidentally starting a second `agentd daemon run` on an active profile fails fast without corrupting live runs.
- **Codex host-login preservation**: Preserve host `CODEX_HOME` (`~/.codex`) when `ModelProviderConfig.base_url` is unset, instead of unconditionally overriding it with an empty profile directory.
- **Interactive `agentd chat` reliability**: Enable `IUTF8` on macOS/Linux canonical TTYs and sanitize stray invalid UTF-8 bytes so CJK/emoji Backspace never triggers Protobuf marshal errors; close chat-created runs cleanly on exit (`complete_if_idle=true`) to immediately release workspace write leases unless `--keep-alive` or `/detach` is used.
- **CLI ergonomics & error hygiene**: Deduplicate stderr error output, silence `Usage:` dumps on runtime errors while preserving usage for syntax/flag errors, reject missing explicit `--config` files and unknown `runtime list --level` values, fix `daemon logs -f` in-place truncation marker race, and allow direct `fork` on local Git worktree runs.
- **Upstream HTTP failure classification**: Recognize bare `401:` / `402:` / `429:` / `5xx:` prefixes (avoiding false matches on ports, timestamps, or line numbers), parse `extra_fields.{error_type,request_id,status_code,retry_after}`, and preserve raw Pi error payloads so structured `FailureDetail` is consistently populated.
- **Claude Code `401` retry loop**: Converge fast-fail after consecutive non-retryable `401 / authentication_error` responses without progress while preserving retry recovery for `429`/`503`; remove redundant `success` prefix on `is_error=true` frames.
- **CLI `--close-after-turn`**: Ensure keep-alive sessions are closed cleanly even when the initial turn fails, while preserving the original error.

### Security
- **Zero-plaintext provider configs**: Switch Pi (`${AGENTD_PI_API_KEY}`, `${AGENTD_PI_HEADER_<N>}`) and OpenCode (`{env:AGENTD_OPENCODE_API_KEY}`, `{env:AGENTD_OPENCODE_HEADER_<N>}`) temporary provider configs to subprocess environment references so API keys and auth headers are never written in plaintext to temporary config files.
- **Dependency security & terminal sanitization**: Upgrade OpenTelemetry SDK to `v1.48.0` and Go toolchain to `1.26.12` (resolving `govulncheck` advisories), and strip untrusted ANSI escape sequences from runtime/peer strings before CLI styling.

### Documentation
- Sync bilingual CLI flags and examples (`--worktree-cleanup`, `compact --instructions`, `siblings --run-id`, `diff --patch`, Shadow Git merge scope, snapshot export semantics, Vault hook prerequisites) and document cross-runtime token accounting semantics and authoritative gateway billing in `docs/operations.md` (§14.6).

---

## [0.18.0] - 2026-12-08

### Added
- **Stall watchdog & interaction TTL**: Tool- and interaction-aware idle watchdog (`idle_timeout_seconds`, `tool_idle_timeout_seconds`) and per-request interaction TTL (`interaction_timeout_seconds`, `expires_at`, `timeout_action`) with `FAILURE_CODE_IDLE_TIMEOUT` and `FAILURE_CODE_INTERACTION_TIMEOUT`.
- **Live runtime readiness in heartbeats**: Fine-grained `RuntimeAuthState`, `ProbedAt`, and optional `RuntimeQuotaWindow` across all built-in drivers, parallelized `RuntimeRegistry.ProbeAll`, and non-blocking cached runtime readiness snapshots in `TunnelClient.heartbeat()`.
- **Remote multi-file Skill bundles & receipts**: Content-addressed `.tar.gz`/`.zip` Skill bundle download (SSRF/ZipSlip/SHA-256 verified) plus inline multi-file `SkillSpec.files` and `applied_skills` receipts.
- **Orchestrator P1 primitives**: Pre-cleanup structured `diff_stats`, optional `output_schema_json` / `strict_output_schema` validation (`FAILURE_CODE_OUTPUT_SCHEMA_INVALID`), and 4-category structured crash `RecoveryHandoff`.
- **Daemon ops & cache GC**: `agentd daemon status`, `agentd daemon logs` with 10 MiB rotating profile logs, bare-repo and Skill cache accounting/GC (`pruned_repo_caches`, `pruned_skill_caches`), wire fixtures #31–#34, and Chaos Gate 15.

---

## [0.17.0] - 2026-12-08

### Added
- **Generic gateway compatibility**: `FAILURE_CODE_BUDGET_EXCEEDED`, `FAILURE_CODE_WORKSPACE_BUSY`, structured HTTP failure metadata (`http_status`, `retry_after_seconds`, `upstream_request_id`, `error_type`), locked-endpoint ephemeral `api_key` injection (`allow_ephemeral_api_key`), and honest usage semantics (`UsageSource`, `UsageScope`, `complete`, `model_id`, `provider_id`, `reasoning_tokens`, context window metrics).
- **Generic workspace write leases & private repo credentials**: Canonical path write-exclusion lease (`spi.WorkspaceWriteKeyer`, `write_lock_wait_seconds`), asynchronous cancellable remote claim startup queue, `spi.RepoCredentialResolver`, and optional `repo_ca_bundle_path`.
- **Verification**: Cross-language golden wire fixtures #29–#30 and Chaos Gate 14.

### Fixed
- Eliminate duplicate OTel cumulative token counting and unify `runOutcome` usage aggregation.

---

## [0.16.0] - 2026-12-08

### Fixed & Hardened
- **Runtime P0 semantic parity**: Pi multi-turn keep-alive with persistent `SessionStoreDir`; Codex `-c` runtime provider overrides without mutating host `config.toml`; Claude idle-close cancellation fix, `ScratchDir` MCP config isolation, and fail-closed `allowed_tools`; ACP/Cursor strict validation of unsupported provider overrides and active YAML `envAllowlist` / `supportsResume`; plugin `Close` drain ordering; executable permission preservation (`0700`) for materialized Skill scripts.
- **Security & GC hardening**: Close `isolated_only` empty `WorkspaceSpec` bypass; enforce profile `allowed_artifact_hosts` as a hard egress ceiling; include orphan snapshot blobs and `restore-*` directories in artifact inventory/GC; respect `snapshot_before_cleanup` during GC; implement `spi.WorkspaceCleaner` for `docker` and retry-safe cleanup for workspace plugins.

---

## [0.15.0] - 2026-12-08

### Added
- **Unified scratch & artifacts ledger**: Profile-private `scratch_dir` / `artifacts_dir`, SQLite `0005` managed artifacts & snapshots ledger, `spi.ArtifactStore` + zero-dependency `localfs` backend, and crash-leftover scratch cleanup on startup.
- **Workspace snapshots & transfer**: Lightweight `.tar.gz` Git Worktree snapshots (`git bundle` + uncommitted/untracked changes respecting `.gitignore`), pre-cleanup snapshots, SSRF- and SHA-256-verified presigned HTTP transfer, streaming `ExportWorkspaceSnapshot` / chunked `ImportWorkspaceSnapshot` RPCs, `agentd storage` & `agentd workspace-restore` CLI, wire fixtures #27–#28, and Chaos Gate 13.

---

## [0.14.0] - 2026-12-08

### Added
- **Orchestrator-controllable Git Worktrees**: `worktree_path`, `reuse_existing_worktree`, `detach_head`, `WorktreeCleanupPolicy` (`KEEP` / `ON_SUCCESS` / `ALWAYS`), `delete_branch_on_cleanup`, `CleanupRunWorkspace`, `CancelRun` (`complete_if_idle`), `resolved_workdir`, and profile `default_workspace_mode`.
- **Unified model provider & Skill injection**: Structured `ModelProviderConfig` (`OPENAI_CHAT`, `OPENAI_RESPONSES`, `ANTHROPIC_MESSAGES`) with Vault placeholder resolution across built-in drivers (never mutating host login state) and out-of-repo `SkillSpec` projection.
- **CLI & verification**: `agentd run --skill/--mcp/--provider-*`, `agentd workspace-cleanup`, `agentd cancel`, wire fixtures #25–#26, and Chaos Gate 12.

---

## [0.13.0] - 2026-12-08

### Added
- **Reusable Secret Vault & named placeholder redaction**: `internal/vault` profile secret store, `core.Redactor` named placeholder mapping (`{{agentd:secret:<name>}}`), dangerous env-var denylist, and runtime/host allowlists.
- **Official `agentd-hook-secret-vault` plugin**: First-party out-of-process `HookPluginService` binary (`cmd/agentd-hook-secret-vault`) injecting authorized secrets across process boundaries while keeping model prompts plaintext-free.
- **CLI & verification**: `agentd secret` command group (`set`, `list`, `inspect`, `reveal`, `rotate`, `rm`, `tokenize`, `export-magpie`), `run/steer --secret/--auto-vault-secrets`, `watch --reveal-secrets`, wire fixtures #23–#24, and Chaos Gate 11.

---

## [0.12.0] - 2026-12-08

### Added
- **Plugin lifecycle operations**: `DaemonService.{ListPlugins,ReloadPlugins}`, typed `PluginOptionSchema` (with secret options isolated in `credentials.Store`), offline atomic install/upgrade/rollback (`internal/pluginmgr`) with strict install vs. allowlist separation, and per-plugin reference-counted Stage-then-Swap drain-safe hot reload.
- **CLI & verification**: `agentd plugin {list,inspect,verify,install,rollback,enable,disable,remove,options,reload}`, wire fixtures #20–#22, and Chaos Gate 10.

---

## [0.11.0] - 2026-12-08

### Security & Reliability
- Default-on `local_auth`, rejection of unauthenticated non-loopback TCP, `remote_dispatch_mode` defaulting to `isolated_only`, immediate Scoped Run Token revocation before terminal state, and unified `Redactor` enforcement on all egress paths.
- Non-blocking cancellable `Kernel.Shutdown`, zero-drop `Subscribe` WAL catch-up, crash-recoverable shadow worktree write-back with permission preservation, safe `-b` branch creation, and strict plugin `api_version = "1"` enforcement.
- Dedicated `ApplyWorkspaceMerge`, `RunGC`, `WatchDaemonEvents` sequence cursors, idempotency keys, Chaos Gate 9, macOS/Windows native CI matrix, and wire fixture #19.

---

## [0.10.0] - 2026-12-08

### Added
- **Parallel local & shadow worktrees**: Local Git linked worktrees, out-of-directory Shadow Git snapshots for non-Git directories (zero `.git` pollution), uncommitted diff inspection (`GetRunDiff`), and `git merge-tree` 3-way conflict detection (`CheckMergeWorkspaces`).
- **Scoped sibling awareness**: `workspace_group`, `AgentVisibility`, `ListSiblingRuns`, per-run loopback Host MCP Broker (`internal/mcpbroker`), short-lived Scoped Run Tokens, `agentd diff`/`merge-check`/`siblings`, and wire fixtures #16–#18.

---

## [0.9.0] - 2026-12-07

### Added
- **Pluggable lifecycle hooks & external workspace plugins**: `HookPluginService` (`agentd-hook-*`), declarative ProtoJSON stdio hooks (`~/.agentd/hooks.d/*.yaml`), `WorkspacePluginService` (`agentd-workspace-*`, `WORKSPACE_MODE_PLUGIN`), and `DriverPluginService` parity (`CompactPluginSession`, `ListPluginSessions`), plus plugin templates and wire fixtures #13–#15.

---

## [0.8.0] - 2026-12-07

### Added
- **Session fork & discovery**: `ForkRun`, `RunSpec.fork_session`, `ListRuntimeSessions`, `agentd fork`, and `agentd sessions`.
- **Multimodal drivers & Cursor family**: Multimodal `InputPart` across `acp`, `claude`, `codex`, and `pi`; built-in `qwen` ACP preset; Clean-Room `cursor` protocol family; and wire fixtures #8–#12.

---

## [0.7.0] - 2026-12-07

### Added
- **Runtime expansion & OAR primitives**: Built-in `gemini` ACP preset, Clean-Room `pi` (`--mode rpc`) protocol family, `CompactRun`, multimodal `InputPart`, conditional `McpServerSpec` injection, Git terminal `branch`/`head_sha` inspection, `agentd doctor`, `agentd compact`, and `examples/runtimes.d` templates.

---

## [0.6.0] - 2026-12-07

### Added
- **Cross-language wire conformance & release automation**: Single `VERSION` source of truth with Pre-1.0 guard, 7 shared Go/TS/Java golden wire fixtures, `buf breaking` CI gate, GoReleaser v2 5-platform `CGO_ENABLED=0` releases with SPDX SBOM + Homebrew/Scoop manifests, and Chaos Gate 8.

---

## [0.5.0] - 2026-12-07

### Added
- **Local-first hybrid sync & capability injection**: `RunOrigin`, `CollaborationMode`, `LocalSyncMode` (`off` / `metadata_usage` / `full_redacted`), `SyncLocalRun` / `PushLocalEvents`, `CapabilityBundle` / `PolicyGuardrails` 4-layer deterministic merge with offline SQLite cache, `ListRuns` / `WatchDaemonEvents` / `SetRunCollaboration` / `GetEffectiveCapabilities`, and `agentd runs`/`share`/`capabilities`/`events`.

---

## [0.4.0] - 2026-12-07

### Added
- **Pluggable sandboxes & polyglot plugin kit**: `WORKSPACE_MODE_DOCKER` (`internal/workspaces/docker`, default `network_mode=none`), hardened `hashicorp/go-plugin` loader with Go/TS/Python/`oar-bridge` templates, and opt-in profile-private OpenTelemetry (OTLP/HTTP) exporter.

---

## [0.3.0] - 2026-12-07

### Added
- **Chaos acceptance & cross-platform hardening**: 7 automated chaos gates (`internal/chaos`), `Kernel.ReconcileInterruptedRuns` startup reconciliation, pure-Go Windows Job Object process-tree reaping, Unix Domain Socket / Windows Named Pipe local transport, and per-profile high-entropy local Bearer tokens.

---

## [0.2.0] - 2026-12-07

### Added
- **Live protocol families & durable sync loop**: Clean-Room `codex` and `claude` drivers, deepened `acp` driver, SQLite WAL durable uploader and `terminal_outbox` worker, HTTP/2 `Attach` with HTTP/1.1 polling fallback, local direct CLI (`status`, `run`, `watch`, `steer`, `abort`, `withdraw`, `answer`, `chat`), and Go/TS/Java direct client examples.

---

## [0.1.0] - 2026-12-07

### Added
- Initial micro-kernel foundation: `proto/agentd/v1` contract, Buf-generated Go/TS SDKs and Maven Java 17 gRPC SDK, pure `spi` + `core` micro-kernel, `modernc.org/sqlite` WAL store (`sqlc`), universal `acp` driver, Host MCP Broker, `go-plugin` loader, Multi-Profile isolation, `minimal-control-plane`, and `internal/archtest` AST guardrails.
