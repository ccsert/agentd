# Profile configuration reference

agentd uses `koanf/v2` to load settings. The default configuration file is `~/.agentd/profiles/<profile>/config.yaml`. The precedence from lowest to highest is built-in defaults, the configuration file (which `--config` can override), `AGENTD_*` environment variables, and command-specific flags.

## Profile and listener

| Key | Type | Default | Behavior |
|---|---|---|---|
| `profile` | String | `default` | Profile name. |
| `data_dir` | Path | `~/.agentd/profiles/<profile>` | Directory for SQLite, local token, workspaces, logs, and caches. |
| `listen_addr` | String | `127.0.0.1:17420` | Daemon endpoint. Accepts `auto` for a platform-local socket or pipe, explicit `unix://` or `npipe://` addresses, or `host:port`. |
| `local_auth` | Boolean | `true` | Require the Profile bearer token. With auth disabled, non-loopback TCP is rejected. |
| `trust_tier` | String | `personal` | Trust label, `personal` or `shared_isolated`. Use an OS account, container, or VM to enforce isolation. |
| `max_concurrent_runs` | Integer | `4` | Total concurrent Runs, at least 1. |
| `labels` | String map | `{}` | Machine and Profile labels sent to the control plane. |
| `log_level` | String | `info` | `debug`, `info`, `warn`, or `error`. |
| `log_file` | Path | `<data_dir>/logs/agentd.log` | Daemon log. Rotates at 10 MiB and retains `.1` and `.2`. |

## Workspaces, storage, and Git

| Key | Type | Default | Behavior |
|---|---|---|---|
| `default_workspace_mode` | String | `git_worktree` | Fallback workspace mode for eligible Runs. Values are `git_worktree` and `local_dir`. |
| `allowed_workspace_roots` | Path list | `[]` | Absolute roots for requested local directories, worktrees, and directory Skills. Paths are checked after resolving symlinks. |
| `scratch_dir` | Path | `<data_dir>/tmp` | Short-lived provider files, Skill projections, and transfer staging. Startup reconciles leftovers. |
| `artifacts_dir` | Path | `<data_dir>/artifacts` | Root of the default `localfs` artifact backend. |
| `default_storage_driver` | String | `localfs` | Default snapshot backend. |
| `max_snapshot_bytes` | Integer | `134217728` (128 MiB) | Maximum compressed snapshot size. |
| `max_record_payload_bytes` | Integer | `262144` (256 KiB) | Per-field cap for streamed native JSON, tool arguments and results, and semantic text. Zero selects the default. Explicit limits start at 64 bytes. |
| `auto_gc_enabled` | Boolean | `true` | Run storage collection periodically while the daemon serves. |
| `auto_gc_interval_minutes` | Integer | `360` (6 hours) | Delay before the first collection and between passes. Explicit intervals start at one minute. Zero selects the default. |
| `auto_gc_retention_days` | Integer | `14` | Regular collection retention. Explicit retention starts at one day. Zero selects the default. |
| `auto_gc_max_bytes` | Integer | `5368709120` (5 GiB) | Managed directory size that triggers extra collection. Zero uses age-based collection alone. |
| `allowed_artifact_hosts` | Host list | `[]` | Hard allowlist for presigned snapshot transfers and remote Skill packages. An empty list denies these transfers. |
| `repo_ca_bundle_path` | Path | Empty | Custom CA bundle for Git remotes. |

After credential redaction, oversized fields are replaced with UTF-8 previews. JSON previews carry a truncation marker, the byte count after redaction, and preview text. WAL replay and live subscriptions see the same bounded records. Structured terminal summaries follow their existing rules.

Automatic collection first calls `RunGC` with the configured retention, then measures the logical file size of configured artifacts, scratch, bare repository caches, and managed workspace directories. The Skill cache is included under artifacts. SQLite files are handled separately. Exceeding the watermark triggers one additional pass with half the retention, keeping at least 24 hours. Both passes protect active Runs, in-use workspaces, and pending sync records. SQLite can reuse freed pages, so automatic collection leaves database compaction to separate maintenance. The watermark triggers collection.

**Docker in-container sandboxes (`sandbox` section).** `WORKSPACE_MODE_DOCKER` runs adapted runtimes (`codex`, `claude`, `dsh-native`, `pi`, `acp`) directly inside non-root containers, and `default_workspace_mode` accepts `docker`. Configure `sandbox` in the Profile with `default_image`, `allowed_images`, `default_runtime`/`allowed_runtimes` (`runc`, `runsc`, `kata`), `default_network` (default `bridge`)/`allowed_networks`, `allow_host_gateway`, non-root `container_user`, memory/CPU/PID defaults and ceilings, `max_sandbox_containers`, `default_session_idle_ttl_seconds`, `proxy_env`, and `ca_bundle_path`. See [container-isolated execution](sandbox-execution.md) and [architecture and security boundaries](architecture.md).

### Scoped repository grants

Upgrade the control plane that issues grants before upgrading nodes. Replace unbound JSON, raw tokens and key files with scoped JSON using `agentd secret set` or `agentd secret rotate` and protected stdin or a private file. Reference only the alias on the command line. Prepare a new Run if the original workspace predates repository binding.

The following example needs a real expiration and a value supplied by the issuer.

```json
{
  "remote_url": "https://code.example.org/team/service.git",
  "purposes": ["write"],
  "write_refs": ["refs/heads/review/example"],
  "expires_at": "2026-12-31T12:00:00Z",
  "username": "git",
  "password": "<issued-value>"
}
```

For reads, set `purposes` to `["read"]` and omit `write_refs`. A `run_cred:` entry is limited to preparation. Writes require a Profile grant naming the exact branch. Enforce least privilege and expiry at the issuer too. Local expiration only limits use by the daemon.

Use HTTPS or SSH. HTTP is limited to loopback. For SSH use `ssh_private_key` and `ssh_known_hosts`. A private HTTPS CA can be provided as `ca_bundle_pem`. Host case, default ports and a trailing slash are normalized. The scheme, SSH account, path case and `.git` suffix remain significant.

## Extension directories

| Key | Default | Behavior |
|---|---|---|
| `runtimes_dir` | `~/.agentd/runtimes.d` | Declarative ACP runtime YAML manifests (supports `spec.capabilitiesOverride.disableMcp: true` to forbid MCP injection). |
| `plugins_dir` | `~/.agentd/plugins` | External `agentd-driver-*`, `agentd-workspace-*`, and `agentd-hook-*` executables. |
| `hooks_dir` | `~/.agentd/hooks.d` | Declarative ProtoJSON stdio lifecycle hooks. |
| `skills_dir` | `~/.agentd/skills` | Default search directory for bare Skill names. |
| `plugin_sha256_allowlist` | `{}` | Map from binary filename to a 64-character hexadecimal SHA-256. When configured, unknown entries and mismatches are rejected. |

## Control plane and hybrid sync

| Key | Default | Behavior |
|---|---|---|
| `control_plane_endpoint` | Empty | Control-plane URL. An empty endpoint or `daemon run --local` keeps the daemon in local-only mode. |
| `heartbeat_only` | Boolean | `false` | Opt-in lightweight registration and heartbeat-only mode (forces `local_sync_mode: off` and `remote_dispatch_mode: disabled`; requires server negotiation). |
| `local_sync_mode` | `off` | `off`, `metadata_usage`, or `full_redacted`. A Run may choose a lower sync level within Profile and cached policy limits. |
| `remote_dispatch_mode` | `isolated_only` | `disabled`, `isolated_only`, or `allow_all`. The default requires a non-local workspace mode for remote dispatch. |
| `max_remote_concurrent_runs` | `0` | Remote dispatch cap. Zero inherits the total concurrency limit. |
| `heartbeat_probe_level` | `local` | `none`, `local`, `account`, or `models`. Controls the readiness snapshot sent on heartbeat. |
| `heartbeat_probe_interval_seconds` | `60` | Minimum interval for refreshing the readiness cache. |

## OpenTelemetry

| Key | Default | Behavior |
|---|---|---|
| `telemetry.enabled` | `false` | Enable optional structured metrics and traces over OTLP/HTTP. |
| `telemetry.otlp_endpoint` | Empty | Collector endpoint. |
| `telemetry.otlp_insecure` | `false` | Permit HTTP for a trusted local or private collector. |
| `telemetry.service_name` | `agentd` | OpenTelemetry `service.name`. |
| `telemetry.export_interval_seconds` | `15` | Export interval in seconds. |

## Examples

Local daemon, using the platform-local listener:

```yaml
listen_addr: auto
local_auth: true
default_workspace_mode: git_worktree
allowed_workspace_roots:
  - /absolute/path/to/your-workspaces
```

Hybrid operation with metadata and usage sync and reserved local capacity:

```yaml
listen_addr: auto
local_auth: true
control_plane_endpoint: https://control-plane.example.com
local_sync_mode: metadata_usage
remote_dispatch_mode: isolated_only
max_concurrent_runs: 4
max_remote_concurrent_runs: 2
heartbeat_probe_level: account
heartbeat_probe_interval_seconds: 60
allowed_workspace_roots:
  - /srv/workspaces
allowed_artifact_hosts:
  - snapshots.example.com
```

## Environment overrides

| Variable | Purpose |
|---|---|
| `AGENTD_ENDPOINT` | Default daemon endpoint for the CLI and supported client examples. |
| `AGENTD_ADDR` | Preferred TCP endpoint in the TypeScript and Java examples. They fall back to `AGENTD_ENDPOINT`. |
| `AGENTD_LOCAL_TOKEN` | Overrides automatic reading of the local daemon token. |
| `AGENTD_RUN_TOKEN` | Scoped Run token for permitted same-group calls. |
| `AGENTD_CONTROL_PLANE_ENDPOINT` | Overrides `control_plane_endpoint`. |
| `AGENTD_LISTEN_ADDR` | Overrides `listen_addr`. |
| `AGENTD_LOG_LEVEL` | Overrides `log_level`. |
| `AGENTD_MAX_CONCURRENT_RUNS` | Overrides `max_concurrent_runs` (disables online `SetLocalConcurrency` updates while set). |
| `AGENTD_AUTO_GC_ENABLED` | Overrides `auto_gc_enabled` (`true` / `false`). |
| `AGENTD_DISABLE_KEYRING` | Set to `1` to bypass the OS keyring in isolated tests or unattended environments (non-login `HOME` on macOS also skips the login keychain automatically). |
| `AGENTD_MASTER_KEY` | Optional 32-byte encryption master key (hex or standard Base64), overriding OS keyring and `.dek.key`. |
| `AGENTD_LANG` | Default CLI display language (`auto` / `zh` / `en`). |
| `NO_COLOR` / `CLICOLOR_FORCE` | Terminal ANSI color controls (overridden by explicit `--color`). |

Standalone personal Profiles (local auth enabled, no `control_plane_endpoint`, and no `AGENTD_MAX_CONCURRENT_RUNS` override) can persist live `max_concurrent_runs` updates (1–64) via `SetLocalConcurrency` without restarting active Runs.

## Explain configuration sources

```sh
agentd doctor --profile work --explain-config
AGENTD_AUTO_GC_ENABLED=false agentd doctor --profile work --config ./config.yaml --explain-config --json
```

The terminal table and the JSON `config_provenance` field show effective settings and their sources (`default`, `config_file`, or `env`), including the environment variable name when it supplied the value. Nested settings and map entries use dotted keys. URL user information, query parameters, and fragments are omitted from display values.

See [operations and hardening](operations.md) for Profile separation, deployment, and credential lifecycle.
