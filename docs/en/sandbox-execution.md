# Container-Isolated Runtime Execution Specification (`WORKSPACE_MODE_DOCKER`)

> **Status**: Implemented (additive `v0.22.0+` extension; strictly `buf breaking`-compatible and compliant with [AGENTS.md](../../AGENTS.md) micro-kernel guardrails).
>
> **Goal**: Upgrade `WORKSPACE_MODE_DOCKER` to true **in-container runtime execution** (retiring the legacy host-runtime companion container behavior), enabling a single `agentd` binary to provide real multi-user container isolation, personal + team shared directory mounts, cross-container session cold resume, active runtime/sandbox provisioning, and node resource reporting without adding a separate orchestrator service.

---

## 1. Retiring Legacy Companion Mode

In `v0.4.0`, `WORKSPACE_MODE_DOCKER` started a `sleep infinity` companion container while built-in runtimes still executed on the host—leaving the runtime process outside the container boundary.

Under this specification (pre-1.0 contract convergence):

- **Legacy companion mode is removed**: selecting `WORKSPACE_MODE_DOCKER` always executes the Runtime CLI and all descendant processes **inside a non-root container** with resource limits, validated mounts, optional OCI sandbox runtime (`runc` / `runsc` / `kata`), and deterministic container teardown.
- **Zero wire-breaking change**: `WORKSPACE_MODE_DOCKER = 3` and existing `container_image`, `container_workdir`, and `network_mode` fields remain wire-compatible.
- **Fail-closed enforcement**: unadapted runtime drivers return `FAILURE_CODE_UNSUPPORTED_OPTION` when `WORKSPACE_MODE_DOCKER` is requested and never fall back silently to host execution.

---

## 2. Micro-Kernel SPI Seam (`internal/spi` & `internal/core`)

Neither `internal/spi` nor `internal/core` imports Docker or hardcodes `"docker"`:

- **`spi.SandboxExecutor`** (optionally attached to `spi.OpenRequest.Sandbox` by the workspace provider):
  - `Workdir() string`: canonical in-container working path (default `/workspace`).
  - `ResolveStaging(kind)`: maps per-run host staging subdirectories (`cfg`, `skills`, `session`, `tmp`) to in-container paths.
  - `StartProcess(ctx, spec)`: launches the runtime inside the container (`docker exec -i`) with stdio pipes and passes secrets through process environment references (`-e KEY`, never in CLI argv).
- **`spi.SandboxProvisioner`**: supports bounded image pulls/standby containers, digest-cached in-container runtime probing, and startup orphan container reaping during `Kernel.ReconcileInterruptedRuns`.
- When `req.Sandbox == nil` (`LOCAL_DIR` / `GIT_WORKTREE` / `EPHEMERAL`), built-in drivers keep their existing `exec.CommandContext` + `internal/procgroup` path unchanged.

---

## 3. Backward-Compatible Protocol Additions (`proto/agentd/v1`)

1. **`ContainerSandboxSpec`** (added to `WorkspaceSpec`):
   - `container_runtime`: optional OCI runtime (`runc`, `runsc` gVisor, `kata`), validated against the profile allowlist.
   - `limits`: `memory_mb`, `cpus`, `pids_limit`, `optional bool read_only_rootfs` (defaults to `true` when omitted; explicit `false` opts into a writable rootfs; requests exceeding profile ceilings fail closed).
   - `extra_mounts`: repeated `{host_path, container_path, read_only}` for composing personal workspaces with shared team directories.
   - `lifecycle_mode`: `PER_RUN` (default, removed immediately on terminal state) or `PER_SESSION` (reused across turns and automatically reclaimed after `idle_ttl_seconds`).
   - `sandbox_scope_id`: optional opaque isolation key partitioning persistent `SessionStoreDir` across users/scopes.
   - `force_new_container`: forces a fresh container and runtime instance.
2. **Guardrails & Dynamic Sandbox Profiles**:
   - `PolicyGuardrails`: `require_isolated_runtime_for_remote`, `allowed_container_images`, `allowed_container_runtimes`.
   - `CapabilityBundle`: optional `sandbox_images` declarations subject to local operator allowlists.
3. **Active Provisioning & Node Resource Telemetry**:
   - Extend `PrepareRuntime` and add a control-plane `PrepareRuntimeCommand` (reusing `CommandEnvelope`) for bounded image pulls, standby containers, or pre-warmed runtime instances with TTL.
   - Add `NodeResources` to `HeartbeatRequest` and `GetStatusResponse` (host memory total/available, CPU count, active/max sandbox containers, supported OCI runtimes).

---

## 4. Per-Run Staging, Isolated Sessions & Target Drivers

1. **Pre-allocated Per-Run Staging**: Before starting a container, `agentd` prepares `<scratch_dir>/sandboxes/<run_id>/{cfg,skills,tmp}` and mounts it at `/run/agentd/{cfg,skills:ro,tmp}` so skills and driver configs generated during startup are visible without exposing the global `scratch_dir`.
2. **Isolated `SessionStoreDir`**: Global profile `sessions/` is never mounted into an isolated container. `agentd` mounts `<data_dir>/sandbox-sessions/<scope_hash>/` (keyed by `sandbox_scope_id` or `session_id`) at `/run/agentd/session`. Because the in-container working directory stays canonical (`/workspace`), cold `resume` across recreated containers avoids host path drift.
3. **Initial Target Drivers (fail-closed for others)**:
   - **`codex`**: `CODEX_HOME` / `CODEX_SQLITE_HOME` → `/run/agentd/session/codex`; disables nested bubblewrap inside the outer hardened container and automatically elevates non-`auto` approval policies to `untrusted` (`approvalsReviewer=user`) so host approval callbacks remain enforced.
   - **`claude`**: `CLAUDE_CONFIG_DIR` → `/run/agentd/session/claude`, `TMPDIR` → `/run/agentd/tmp`.
   - **`dsh-native`**: `DSH_HOME` → `/run/agentd/session/dsh-native/<hash(/workspace)>`.
   - **`pi`**: `PI_CODING_AGENT_DIR` → `/run/agentd/cfg/pi`, session dir → `/run/agentd/session/pi` (with bidirectional host/container handle mapping for cross-container cold `resume` and `fork_session`).
   - **`acp`** (`opencode`, `dsh`, `gemini`, `qwen`, etc.): `HOME` / `XDG_DATA_HOME` / `XDG_STATE_HOME` / `DSH_HOME` / `GEMINI_CLI_HOME` → `/run/agentd/session/acp`, `XDG_CONFIG_HOME` → `/run/agentd/cfg/acp`.
   - Unadapted drivers return `FAILURE_CODE_UNSUPPORTED_OPTION` when `WORKSPACE_MODE_DOCKER` is requested. `codex`, `claude`, `pi`, and `opencode` (ACP) have been verified end-to-end on real Docker (macOS and Linux x86_64); `dsh-native` is covered by sandbox protocol unit tests.

---

## 5. Networking & Security Baseline

- **Flexible Networking, Proxy Mirroring & Corporate CA**: `WORKSPACE_MODE_DOCKER` supports operator-configured `sandbox.default_network` (default `bridge`) and `sandbox.allowed_networks` (`bridge`, custom named Docker networks, or `none`), optional `allow_host_gateway` (`host.docker.internal:host-gateway`), dual-case `sandbox.proxy_env` mirroring (`HTTP_PROXY`/`http_proxy`, `HTTPS_PROXY`/`https_proxy`, `NO_PROXY`/`no_proxy`), and read-only `sandbox.ca_bundle_path` mounts at `/run/agentd/certs/ca-bundle.crt` injecting `SSL_CERT_FILE`, `NODE_EXTRA_CA_CERTS`, `GIT_SSL_CAINFO`, `CURL_CA_BUNDLE`, and `REQUESTS_CA_BUNDLE`. Cross-container `container:<id>` networking is always forbidden; `host` networking is denied unless explicitly allowlisted by the operator.
- **Non-Root UID/GID Alignment**: Profile configures `sandbox.container_user` (defaults to the non-root host UID:GID running `agentd` or an explicit shared non-root `uid:gid`; `0:0` is forbidden) so host workspaces, shared NFS mounts, and container processes share consistent permissions.
- **Hardening & Atomic Capacity Control**: Mandatory `--cap-drop=ALL`, `--security-opt=no-new-privileges:true`, `--pids-limit`, `--memory`, `--cpus`, default `--read-only` rootfs with `--tmpfs /tmp`, symlink-checked mount allowlists, and zero host credential or Docker socket mounts. Concurrent container creation reserves slots atomically against `max_sandbox_containers`, evicting standby or oldest idle `PER_SESSION` containers before rejecting new live runs.
- **Verification**: Covered by unit/fake-CLI tests, real Docker container tests for all five target drivers, `internal/archtest`, and dedicated chaos gates (cross-user FS & `/proc` isolation, concurrent shared team mounts, descendant reaping, idle reclaim + cold resume, and `SIGKILL` orphan container cleanup).

- **Unified gateway zero-config switching**: When `RunSpec.model_provider.wire_api` is left `UNSPECIFIED` with a single gateway root URL (such as `http://host.docker.internal:3425`) or `/v1` URL, `claude`, `codex`, `opencode` (ACP), and `pi` automatically adapt to their preferred wire protocol and URL suffix without changing caller configuration.
- **Reference non-root sandbox image**: See [examples/sandbox-image/Dockerfile](../../examples/sandbox-image/Dockerfile) and [examples/sandbox-image/README.md](../../examples/sandbox-image/README.md) for a hardened non-root image template compatible with `--read-only` and `--cap-drop ALL`.

See the [Chinese specification](../sandbox-execution.md) for the full configuration example and phased delivery breakdown.
