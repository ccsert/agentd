# Changelog

All notable changes to `agentd` are documented in this file.

`agentd` is currently in **Pre-1.0 (`0.x.y`)**. During Pre-1.0, `agentd.v1` Protobuf contracts evolve strictly in a backward-compatible manner (enforced by `buf breaking` in CI), while minor versions introduce new capabilities and hardening milestones.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

---

## [0.18.1] - 2026-12-08

### Fixed
- **Upstream HTTP failure classification**: Recognize bare `401:` / `402:` / `429:` / `5xx:` prefixes (avoiding false matches on ports, timestamps, or line numbers), parse `extra_fields.{error_type,request_id,status_code,retry_after}`, and preserve raw Pi error payloads so structured `FailureDetail` is consistently populated.
- **Claude Code `401` retry loop**: Converge fast-fail after consecutive non-retryable `401 / authentication_error` responses without progress while preserving retry recovery for `429`/`503`; remove redundant `success` prefix on `is_error=true` frames.
- **CLI `--close-after-turn`**: Ensure keep-alive sessions are closed cleanly even when the initial turn fails, while preserving the original error.

### Security
- **Zero-plaintext provider configs**: Switch Pi (`${AGENTD_PI_API_KEY}`, `${AGENTD_PI_HEADER_<N>}`) and OpenCode (`{env:AGENTD_OPENCODE_API_KEY}`, `{env:AGENTD_OPENCODE_HEADER_<N>}`) temporary provider configs to subprocess environment references so API keys and auth headers are never written in plaintext to temporary config files.

### Documentation
- Document cross-runtime token accounting semantics and authoritative gateway billing in `docs/operations.md` (§14.6).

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
