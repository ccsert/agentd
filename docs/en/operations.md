# Operations and hardening

Use `agentd version` to record the daemon build before changing a deployment. Keep each Profile's data, workspace roots, and credentials independently scoped. See the [architecture](architecture.md), [protocol](protocol-v1.md), and [configuration reference](configuration.md) for the boundaries enforced by the daemon.

## Multi-Profile isolation

For a new named Profile with no previous configuration or node state, `connect` saves `listen_addr: auto` to keep local endpoints separate. Existing and default Profiles keep their prior listener behavior. In `connect --json`, compare the requested `heartbeat_probe_level` with the running process's `daemon_heartbeat_probe_level`. A difference sets `daemon_restart_required`. Older processes omit the live level, so only a change made during this invocation can be detected.

The default rotating log is `logs/agentd.log` in the Profile data directory, with a 10 MiB limit per file and two backups. Use separate logs, endpoints and data directories for different Profiles.

Run each instance under a distinct `--profile <name>`. In `~/.agentd/profiles/personal/config.yaml`, for example:

```yaml
listen_addr: auto
local_auth: true
allowed_workspace_roots:
  - /absolute/path/to/personal-workspace
```

```bash
agentd --profile personal daemon run --local
# In a second terminal as the same OS user:
agentd --profile personal status
agentd --profile personal capabilities
agentd --profile personal runs --limit 20
```

`auto` uses a Profile Unix socket or Windows named pipe. The local token has 32 bytes of randomness and is stored in `daemon.token`, with owner-only access. The CLI reads it from the resolved Profile data directory. Keep `data_dir`, the listener, and control-plane credentials distinct. Runtime and plugin discovery directories default to user-level paths, so configure separate `runtimes_dir`, `plugins_dir`, and `hooks_dir` when the Profiles need separate extensions. Use different OS users, containers, or VMs when you need process and filesystem isolation.

## Local, outbound tunnel, and hybrid topologies

| Topology | Configuration and ownership |
|---|---|
| Local only | Start with `daemon run --local` or leave `control_plane_endpoint` unset. Local clients call `DaemonService` and own their Runs. |
| Outbound tunnel | Set `control_plane_endpoint`. The daemon connects to `ControlPlaneService`, receives assignments, and reports status and records. Traffic originates from the daemon, including HTTP/1.1 fallback when needed. |
| Local-first hybrid | Keep the outbound connection and start local Runs through `DaemonService`. Local execution continues while disconnected. The daemon syncs eligible local Runs from the WAL and applies the last cached policy and capability bundle. |

For an authenticated control plane, provision the scoped token with the deployment's credential flow. The Profile keyring service is `dev.agentd.profile.personal` and the key is `control_plane_token`. A headless host can use the Profile's `credentials/control_plane_token.secret`, with mode `0600` on Unix. Use `daemon status` to check the connection and `capabilities` to read the effective policy.

```yaml
control_plane_endpoint: https://control-plane.example.com
local_sync_mode: metadata_usage
remote_dispatch_mode: isolated_only
max_concurrent_runs: 4
max_remote_concurrent_runs: 1
```

- `off` keeps local Runs local. `metadata_usage` syncs state, metadata, usage, and terminal summaries. `full_redacted` also syncs the credential-redacted stream and resume anchors. A Run may select a lower level with `--sync-mode`, within policy limits.
- `remote_dispatch_mode: disabled` permits sync and policy pulls without accepting assignments. `isolated_only` is the default and requires a non-local workspace mode, such as a worktree, Docker workspace, or per-Run private scratch workspace. The execution environment still controls process permissions. `allow_all` also permits local directories within configured roots and hard policy. A positive remote Run cap reserves capacity for local work.
- Policy is applied in this order: hard guardrails, local per-Run overrides, control-plane defaults, and Profile defaults. The daemon caches versioned bundles for offline use and enforces locked entries.

Local Runs default to `LOCAL_ONLY`. Enable `full_redacted` and use `agentd share "$run_id"` if the local user wants authorized collaborators to interact remotely. Read the effective state via `agentd runs --origin local` and revoke access with `agentd share "$run_id" --off`. Revocation rejects future control commands. The control plane keeps records already received according to its retention policy. Redaction targets credentials. Full streams can still contain application data, source code, prompts, and tool results.

Native resume uses the originating host's workspace and session handle. A handoff to another host uses a synchronized history or workspace snapshot and a new native session where the original session is unavailable.

## System services and logs

Place the binary at a stable path readable by the service account. Store persistent listener, authentication, workspace root, and path configuration in that account's Profile configuration file. Keep install, status, and uninstall commands on the same Profile.

```bash
agentd --profile personal daemon install
agentd --profile personal daemon status --json
agentd --profile personal daemon logs --lines 200 --follow
```

| OS | Manage service `agentd-personal` |
|---|---|
| macOS | Inspect the LaunchAgent with `launchctl print gui/$(id -u)/agentd-personal`. Confirm the account domain and the configured stdout/stderr paths. |
| Linux | Use `systemctl --user start agentd-personal.service` and `journalctl --user -u agentd-personal.service`. A user service that must survive logout needs lingering. |
| Windows | Use `Get-Service agentd-personal` and `Start-Service agentd-personal` from a PowerShell session with appropriate rights. Check the service logon account, configuration under its home, file access, and Event Viewer. |

Before uninstalling with `agentd --profile personal daemon uninstall`, stop the service in the OS service manager and let active Runs drain. The uninstall command removes the service registration. Retention policy governs the Profile data and credential cleanup.

`daemon status` reports the OS service plus local endpoint reachability, active Run count, version, tunnel state, and paths. It can exit successfully when the service is stopped, so scripts should inspect `reachable`, `service_status`, and `error`. `daemon logs` reads the last 100 lines by default and accepts `-n` and `-f`. The default file is `<data_dir>/logs/agentd.log`, rotating at 10 MiB with `.1` and `.2` retained. Set `log_file` to override the path.

## Worktrees, snapshots, and garbage collection

Select `--local-worktree` for a linked Git worktree. With `--shadow-git`, the daemon can create an external Git baseline for a non-Git directory without creating `.git` there. `--worktree-path` and `--reuse-worktree` support orchestrator-provisioned worktrees. External worktrees remain under their owner's lifecycle. For managed workspaces, choose `--worktree-cleanup keep|on_success|always`. Use `agentd diff` and `agentd merge-check` before applying a merge. Supply the checked tree to `agentd merge-apply <run_id...> --expected-tree <sha>` and recheck if the destination changed.

The Profile's `scratch_dir` holds short-lived provider and Skill projection files. `artifacts_dir` holds managed archives and defaults to `<data_dir>/artifacts`. Back it with storage visible to the service account. Durable native session directories, where supported, live under `<data_dir>/runtime-sessions` and have a separate lifecycle.

```bash
agentd --profile personal storage list --status orphan --json
agentd --profile personal storage snapshot "$run_id" --out ./workspace.tar.gz
agentd --profile personal storage snapshots --run "$run_id"
agentd --profile personal workspace-cleanup "$run_id" --snapshot --json
agentd --profile personal workspace-restore "$snapshot_id" --to /srv/workspaces/recovered
```

The archive can include uncommitted and untracked data subject to Git ignore rules. Record the snapshot ID and SHA-256, and restore to a permitted absolute path on the daemon host. Move archives between isolated hosts with `storage export <id> --out <file>` and `storage import <file>`. For presigned upload or download, the destination host must be allowed by `allowed_artifact_hosts` and any narrower policy. Pass `--sha256` on download. A Run can use `--restore-snapshot` or archive itself before cleanup with `--snapshot-before-cleanup`.

```bash
agentd --profile personal gc --older-than 168h --dry-run
agentd --profile personal gc --older-than 168h
```

Review the dry-run output, retention policy, and pending sync before collecting eligible Runs, worktrees, bare Git caches, Skill caches, and orphaned artifacts. When a worktree requires a pre-cleanup snapshot and snapshot creation fails, GC retains the worktree and reports a warning.

For a consistent backup, stop and drain the Profile, copy its configuration under restricted access, and use SQLite `.backup` plus `PRAGMA integrity_check` on the copy. Back up the artifact store and separately protect credentials according to their storage policy. Test restoration in a separate Profile before replacing production state. Investigate long-lived readers and transactions if the WAL grows continuously.

### Docker in-container sandboxes

**Docker in-container isolation (`WORKSPACE_MODE_DOCKER`).** `WORKSPACE_MODE_DOCKER` (`agentd run --docker-image`) runs adapted built-in runtimes (`codex`, `claude`, `dsh-native`, `pi`, `acp`) directly inside hardened non-root containers; unadapted drivers fail closed with `FAILURE_CODE_UNSUPPORTED_OPTION`. On startup, `agentd` reconciles and reaps orphaned containers owned by the Profile, supports both immediate `PER_RUN` teardown and `PER_SESSION` idle reclamation, and reports `node_resources` in `GetStatus` and `Heartbeat`.

Set `container_image`, `container_workdir` (default `/workspace`), `network_mode` (defaults to the Profile `sandbox.default_network`, default `bridge`), and `sandbox` (`container_runtime`, `limits`, `extra_mounts`, `lifecycle_mode`, `sandbox_scope_id`) in `StartRun.spec.workspace`. On shared multi-user nodes, enable `PolicyGuardrails.require_isolated_runtime_for_remote: true`, constrain `allowed_images` and `allowed_host_roots`, and never mount host home directories, credential stores, or the Docker socket. See [container-isolated execution](sandbox-execution.md).

## Plugin lifecycle and SHA-256 allowlist

```bash
agentd --profile personal plugin list
agentd --profile personal plugin inspect agentd-driver-example
agentd --profile personal plugin verify
agentd --profile personal plugin install "$plugin_artifact" --sha256 "$trusted_binary_sha256"
```

Offline inspection and verification start zero plugin processes. Installation supports a binary or local archive and prepares a rollback copy. It is independent of enabling and allowlisting. Retrieve the installed binary digest through a trusted channel, compare it with `plugin inspect`, and add that filename and 64-digit digest to `plugin_sha256_allowlist`. With a nonempty allowlist, missing and mismatched entries fail closed. Restart the Profile after a configuration change if the running daemon still has the previous allowlist.

Use `plugin options list <name>` to inspect option types, defaults, and required values. For secret options, use `plugin options set <name> --key <key> --value-stdin`. The Profile credential store encrypts these values at rest. For options without secrets, use `plugin options set <name> <key>=<value>`.

```bash
agentd --profile personal plugin enable agentd-driver-example
agentd --profile personal plugin reload agentd-driver-example --drain-timeout 30s
agentd --profile personal plugin inspect agentd-driver-example --live
```

Reload stages a verified generation before swapping. Existing references drain on the old generation until they reach zero or time out. If the new generation fails verification or handshake, the active generation stays in service. For rollback, run `plugin rollback <name>`, approve the restored binary digest, and reload with `inspect --live` read-back. Disable and drain all sharing Profiles before `plugin remove <name> --purge`.

## Secret Vault and provider credentials

Add a secret through stdin or a restricted file. Runtime authorization controls injection. The host allowlist registered with the Vault can be exported for gateway rules. Actual network access depends on the runtime's network boundary.

```bash
agentd --profile personal secret set gateway_key --env MODEL_API_KEY \
  --allow-runtime codex --allow-host gateway.example.com --value-file "$key_file"
agentd --profile personal secret inspect gateway_key
agentd --profile personal secret rotate gateway_key --value-file "$replacement_file"
```

The vault index stores metadata and a salted fingerprint. The credential value is encrypted in `<data_dir>/credentials/vault/<name>.secret`. `secret list` and `secret inspect` display metadata. After revoking an issued credential, use `secret rm <name>` to remove the local copy.

Install and approve [`agentd-hook-secret-vault`](../../cmd/agentd-hook-secret-vault/README.md) through the plugin lifecycle above. Set `profile` and, if overridden, `data_dir` to match the daemon. `strict_mode` defaults to true and rejects explicit references it cannot resolve or authorize. The hook injects authorized values at the child-process boundary and registers named redaction rules. Prompts may refer to `{{agentd:secret:gateway_key}}`. Use `--secret gateway_key` for a Run or `--provider-api-key-secret gateway_key` for a Vault-backed provider key. `--auto-vault-secrets` on `run` and `steer` tokenizes recognized values before submitting input.

Use `agentd watch "$run_id"` to inspect redacted output. `--reveal-secrets` restores placeholders locally from the current vault value. Avoid capturing reveal output. When testing an external model gateway or a new runtime, use a dedicated Profile, temporary home and runtime directories, a narrowly scoped workspace root, and a short-lived test key. Check the Run ID and the gateway's actual request/response records before making a claim about compatibility.

### Profile credential encryption at rest

Vault values and the Vault fingerprint salt share a 32-byte Profile data encryption key (DEK) with plugin options marked `secret: true`. Each file starts with `agentd-aead-v1:` followed by standard Base64 encoding of a fresh 12-byte nonce, the AES-256-GCM ciphertext, and its authentication tag. The authenticated data binds the ciphertext to the Profile scope and the full credential key. Writes replace the file atomically. They use mode `0600` on Unix and inherit access control from the Profile directory on Windows.

- **Explicit master key.** If set, `AGENTD_MASTER_KEY` takes precedence. Supply 32 random bytes encoded as hex or standard Base64. agentd derives a per-Profile DEK with HKDF-SHA-256 and uses both keys only in memory. The CLI, daemon, and Vault Hook need the same master key. Child processes may inherit this variable, so inject it into a trusted process environment.
- **OS keyring.** During initial setup without an explicit master key, agentd stores a random DEK under the Profile's `vault_dek_v1` entry in macOS Keychain, Windows Credential Manager, or Linux Secret Service when available.
- **Headless fallback.** When the keyring is unavailable during initial setup, agentd saves a random DEK at `<data_dir>/credentials/.dek.key` with mode `0600` on Unix. The Profile continues using that DEK and each process logs one structured warning on first use. Anyone who can read both the DEK file and the ciphertext can decrypt the credentials. Protect backups accordingly.

Legacy plaintext credentials remain readable. To migrate values, rewrite Vault secrets with `secret set` or `secret rotate` and plugin secrets with `plugin options set`. Reads leave legacy files intact. An existing Vault keeps its fingerprint salt. A new Profile encrypts its salt on first write. Files with the version prefix cause a read error if they are damaged, the key is missing, or authentication fails.

Keep the original Profile name and absolute `data_dir` for recovery. Protect the configured master key, the OS keyring DEK, or `.dek.key` separately. Adding, removing, or changing `AGENTD_MASTER_KEY` does not re-encrypt existing files. Keep a backup you can restore with the old key and re-enter credentials from a trusted source in a new Profile before switching keys.

## Long-running tasks and usage accounting

Set `--idle-timeout` for lack of activity, `--tool-idle-timeout` for slow tools, and `--interaction-timeout` for unanswered requests. CLI thresholds are seconds. Zero leaves the effective default to the daemon and policy. Interaction events provide expiry and the timeout action. Heartbeats can carry readiness including auth state, probe time, sanitized errors, and quota windows when the runtime reports them.

After an interruption, inspect `agentd status "$run_id" --json` for `recovery_handoff`. A validated native session can be resumable. For a dirty workspace or unknown side effects, inspect files, tools, and external state before deciding whether to retry. For remote Skills, supply `--skill-bundle name@version=url#sha256` and verify the resulting `applied_skills` receipt. For structured output, use `--output-schema @file.json` and `--strict-output-schema` as needed and inspect the terminal validation result.

Runtime `UsageMetrics` preserve each protocol's accounting. In Codex, cache hits are a subset of reported input tokens. Claude, Pi, and OpenCode can report uncached input and cache read/write separately. Distinguish delta and cumulative samples and check completeness before any aggregation. Use an authoritative gateway ledger for billing and quota reconciliation when available. The upstream can accept and charge for a request even when a runtime exits before reporting final usage.

## Pre-1.0 upgrades and releases

Stop and drain each Profile. Back up its complete data directory, including `state.db`, any remaining `state.db-wal` and `state.db-shm`, `vault-index.json`, and `credentials/`. Back up any configuration file outside the data directory as well. Preserve the owner and owner-only permissions of `daemon.token` during backup and restore, including its NTFS ACL on Windows. Keep the old binary and protect the matching master key or keyring DEK separately. Test the upgrade with a copy in an isolated Profile, then read back `status`, `capabilities`, and `runs` after upgrading. For rollback, restore the complete pre-upgrade Profile backup and its key material before starting the old binary. The old binary treats a credential envelope written by the new binary as the credential value.

Upgrade the controller before moving to 0.20. Reissue repository grants with explicit `remote_url`, `purposes` and `expires_at`. The first startup applies `0010_command_ack_outbox`, `0011_command_delivery` and `0012_local_sync_retry`. Consumers should finish on the final `RUN_TERMINAL`. Earlier terminal records in legacy streams appear as `RUNTIME_ENDED` during replay. Sequence numbers and persisted payloads stay unchanged.

A temporary home directory alone does not isolate the macOS Keychain. Test packages that use credential storage call `testkit.RunWithIsolatedKeyring` in `TestMain`. It clears the inherited master key and installs a mock provider inside the test process. Child processes that write encrypted fixtures need their own test key and a disposable Profile. Running the tests requires no system keychain reset.

On Linux or macOS, run `make test-daemon-soak` to exercise a freshly built daemon in a disposable Profile. A local ACP fixture handles four concurrent runs in each of 30 waves. The test checks approval replay on a new connection, duplicate answers, rejection, forced cancellation, automatic approval, ordered events and a single terminal record. It also checks idle file descriptors and active run counts. The reported `wave_p95` includes local process startup and event replay. No model account is required.

With cached Go modules and local Git tags, run `make test-upgrade-local` to build host archives from `v0.18.2`, `v0.19.0` and the current sources. Use `make test-upgrade-local BASELINE=v0.19.0` to select one stable baseline. Disposable Profiles exercise version and commit checks, replay with both CLIs, cursor resume, restart, vault rotation and backup restore. The test compares the original serialized event bytes as well as the replayed records. It also terminates a disposable daemon while an approval is pending and checks usage recovery, closed approvals and a single terminal record across two restarts. Each platform still needs its own published archive test.

[`VERSION`](../../VERSION) is the version source. `make version-check` verifies Go, TypeScript, Java, and the Java example. Use `make version-bump PART=patch|minor|dev|release` to update pre-1.0 versions through the repository script. Run `make verify`, `make check-breaking` against the release baseline, and `make cross-build` for macOS and Linux on amd64 and arm64 plus Windows on amd64. Use GoReleaser snapshot mode to rehearse packaging, and check `RELEASE_TAG` with `make release-tag-check`. A release tag must match `v$(cat VERSION)` and remain on major version zero.

Run the [Release workflow](https://github.com/ccsert/agentd/actions/workflows/release.yml) manually on the candidate branch to rehearse without publishing. It checks the Protobuf contract against the previous published stable release and verifies both archives against their checksums before testing each of the five platform targets. Each worker starts an isolated, authenticated Profile, runs a local ACP fixture with the old binary, checks exact record replay, cursor resumption, and Vault rotation after upgrade, then restores the complete pre-upgrade Profile and checks that the old binary can read the original credential. Publishing a tag also requires the candidate vulnerability scan to pass.

### Rechecking release artifacts

Candidate archives embed the full commit ID and use fixed permissions and the commit timestamp. The preparation job checks five archives and their five SPDX documents, verifies the archive digest recorded in each SPDX document, then records the SHA-256 of the checksum manifest. Subsequent jobs download the same artifact ID and check that digest independently. Go build metadata must match the commit, target and a clean working copy. Previous releases may report a short commit ID.

The upgrade matrix requires rollback and crash recovery on authenticated TCP and the default local transport. Each Windows fixture uses its own Profile name for named pipes. Both tag publication and manual rehearsals rebuild from the same commit. The SBOM step compares each archive byte for byte before copying its original SPDX document. If a comparison fails, check the Git commit and tags, Go patch version and build flags. Manual rehearsals do not publish releases.

For a local rehearsal, supply the two archives for your own platform and their respective `checksums.txt` files.

```bash
./scripts/check-release-upgrade.sh \
  "$baseline_archive" "$baseline_checksums" "$candidate_archive" "$candidate_checksums"
```

For installation or audit, verify downloaded archives against `checksums.txt`, review the corresponding SPDX SBOMs, and match `agentd version` to the release tag and commit. See the [changelog](../../CHANGELOG.md) and [contribution guide](../../CONTRIBUTING.md) for release history and development checks.

## Heartbeat-only mode, keyring isolation, and concurrency

- **Heartbeat-only Profiles**: Use a separate Profile with `agentd connect <url> --profile inventory --heartbeat-only --enroll-token "<once>"` when only node liveness, runtime inventory, and aggregate occupancy are needed. It locks `local_sync_mode: off` and `remote_dispatch_mode: disabled` and negotiates capability confirmation on enrollment and every registration. Stop and `disconnect` before changing modes or endpoints.
- **Keyring isolation**: On macOS, starting `agentd` with a non-login `HOME` automatically skips the login keychain and falls back to Profile-scoped `0600` credential files. On other platforms or unattended scripts sharing login `HOME`, set `AGENTD_DISABLE_KEYRING=1` consistently across `connect`, `daemon`, and `disconnect`.
- **Live local concurrency and idle capacity release**: Personal standalone Profiles (local auth enabled, no `control_plane_endpoint`, and no `AGENTD_MAX_CONCURRENT_RUNS` override) can persist live `max_concurrent_runs` changes (1–64) via `SetLocalConcurrency` without stopping active Runs. Idle resident local sessions release `active_run_count` and startup admission slots until woken by a follow-up turn.
- **Automatic GC and config provenance**: Periodic collection is enabled by default (`auto_gc_enabled: true`, every 360 min, 14-day retention, 5 GiB watermark triggering an extra half-retention pass floored at 24 h) while protecting active Runs, in-use workspaces, and pending sync records. Use `agentd doctor --explain-config`, `agentd diag`, and `agentd run inspect <run_id>` to troubleshoot configuration and Runs.

## Verification targets

| Command | Scope |
| --- | --- |
| `make verify` | `lint-proto`, `version-check`, `check-drift`, `vet`, Go (`-race`), TS, Java, and direct-client checks |
| `make test-direct-clients` | TS Connect and Java gRPC loopback and cross-client event replay |
| `make test-native-loopback` | Isolated Codex, Claude, and Pi CLI loopback, MCP, and anchored-fork checks |
| `make test-opencode-loopback` | OpenCode v2 HTTP MCP Code Mode and cold resume |
| `make test-sdk-loopback` | `dsh-native`, `kimi-native`, `qwen-native`, and optional `cursor-sdk` loopback |
| `make test-protocol-loopback` | `bottega`, `droid`, `muse`, and signed-out `qoder` handshake loopback |
| `make test-probe-matrix` | Isolated metadata probe matrix for Codex, Pi, Claude, OpenCode, and Gemini |
| `make test-daemon-soak` | Multi-Run concurrency, disconnect, approval, and cancel soak test (macOS/Linux) |
| `make test-upgrade-local` | Local upgrade, replay, Vault rotation, and rollback rehearsal |
| `make docs-build DOCS_OUT=<dir>` | Bilingual VitePress build and full rendered link/anchor check |
