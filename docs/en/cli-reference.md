# agentd CLI command reference

These commands apply to the current source tree. Run `agentd <command> --help` for flags supported by your installed version. Run `agentd completion --help` for shell completions.

## Global flags

| Flag | Default | Purpose |
|---|---|---|
| `--profile <name>` | `default` | Choose the Profile, with its own configuration, SQLite state, endpoint, and credentials. |
| `--config <path>` | Profile's `config.yaml` | Load an existing custom configuration file. |
| `--addr <endpoint>` | `AGENTD_ENDPOINT` or Profile listener | Accepts `host:port`, `http(s)://`, `unix://`, `npipe://`, or `auto`. |
| `--token <token>` | `AGENTD_LOCAL_TOKEN`, `AGENTD_RUN_TOKEN`, or the matching local Profile token | Provide the bearer token for the local daemon. |
| `--json` | `false` | Use machine-readable JSON output where supported. |
| `--lang auto\|zh\|en` | `auto` | Language for human-readable output, help, and hints. |
| `--color auto\|always\|never` | `auto` | ANSI color for terminal output. |

An explicit `--lang` overrides `AGENTD_LANG`. With `auto`, the first non-empty value of `LC_ALL`, `LC_MESSAGES`, and `LANG` determines the language. Locales starting with `zh` use Chinese, and all others use English.

For terminal color, `--color` selects `auto`, `always`, or `never`. Without the flag, a non-empty `NO_COLOR` selects `never`, otherwise a non-empty `CLICOLOR_FORCE` other than `0` selects `always`. `--json` always suppresses ANSI and keeps its original keys and enum values. Under `auto`, redirected streams, `NO_COLOR`, and `TERM=dumb` suppress ANSI; `--color always` forces ANSI even over pipes such as `less -R`.

When overriding the listener with `daemon run --listen`, use the matching endpoint in the Profile configuration or pass both `--addr` and `--token` to clients.

## Daemon and diagnostics

| Command | Purpose |
|---|---|
| `agentd daemon run [--local] [--listen <addr>] [--local-auth] [--workspace-grants] [--wait-for-lock <duration>]` | Start the foreground daemon. Only one daemon can own a Profile data directory. `--local` disables the outbound tunnel; `--workspace-grants` enables dynamic directory grants on personal local daemons; `--wait-for-lock` waits for a draining daemon to release the lock. |
| `agentd daemon install` / `agentd daemon uninstall` | Register or remove the current Profile's OS background service. |
| `agentd daemon status` | Inspect the OS service, local RPC, version, active Runs, and tunnel status. |
| `agentd daemon logs [-n 100] [-f]` | Read or follow Profile logs. The default file is `<data_dir>/logs/agentd.log`. |
| `agentd init --mode local\|control-plane [--endpoint <url>]` | Create a Profile configuration for local direct use or control-plane binding. |
| `agentd version` | Print the binary version and build commit. |
| `agentd doctor [--deep] [--explain-config]` | Check Profile configuration, paths, local RPC, plugins, and runtimes. `--deep` checks accounts; `--explain-config` prints setting sources. Failed checks return a nonzero exit code. |
| `agentd diag [run_id]` | Check Profile health, control-plane connectivity, bundle sources, and Tier-1 runtimes; pass `run_id` for a redacted Run diagnostic (compat alias). |
| `agentd profile show` | Print the resolved Profile configuration as JSON. |
| `agentd runtime list [--level local\|account\|models]` | Discover built-in, manifest, and plugin runtimes and probe capabilities, auth state, and catalog state at the selected level. |
| `agentd runtime inventory <runtime> [--workdir <dir>]` | Independently inspect native `skills`, `commands`, `mcp_servers`, and `tools` catalogs (up to 512 entries per section; pass trusted directories only). |
| `agentd status [run_id]` | Show daemon status or details of a Run, including `activity`, workspace, Skill application, and recovery handoff. |
| `agentd run inspect <run_id>` | Show Run state, pending interactions, applied policy, and recent key events. |
| `agentd capabilities` | Show the effective capabilities, policy, sync and dispatch settings, and control-plane bundle version. |

## Runs and native sessions

| Command | Purpose |
|---|---|
| `agentd run [flags] <prompt>` | Start a Run. Select a runtime, model, workspace, model provider, Skill, MCP server, or sync mode. Run `agentd run --help` for all flags. |
| `agentd chat --runtime <runtime> [--keep-alive]` | Open a multi-turn session. Use `/help` to list commands and `/detach` to leave the Run active. `--keep-alive` preserves the Run when chat exits. |
| `agentd watch [run-id] [--after-seq <n>] [--follow=false] [--reveal-secrets]` | Replay and follow WAL records. Use `--stream <id>` to address a stream directly. The reveal flag substitutes locally stored plaintext, so use it only in a trusted terminal. |
| `agentd steer <run_id> <message> [--mode now\|after_turn\|when_idle\|interrupt]` | Deliver input to a Run and return its delivery receipt. |
| `agentd effort <run_id> <level>` | Update reasoning effort on an idle long-lived session and confirm via readback (`effective_reasoning_effort`). |
| `agentd abort <run_id>` | Abort the current turn and leave the session available for further interaction. |
| `agentd cancel <run_id> [--complete-if-idle] [--force]` | Close the Run. Complete an idle Run successfully, or force process-tree cleanup. |
| `agentd compact <run_id> [--instructions <text>]` | Request native context compaction. |
| `agentd withdraw <run_id> <input_id>` | Withdraw an input that is still queued. |
| `agentd answer <run_id> <request_id>` | Answer a user question or permission request. Use `--text`, `--option`, `--approve`, or `--deny` as appropriate. |
| `agentd fork <source_run_id> [--anchor <fork_anchor>] [prompt]` | Create an independent Run from a native session or a specific root turn `fork_anchor`. Keep the source checkout available when forking a local worktree, or supply `--workdir` explicitly. |
| `agentd sessions --runtime <runtime> [--workdir <dir>] [--limit 20] [--cursor <cursor>]` | Page through a runtime's discoverable native session history. |
| `agentd runs [--origin local\|control_plane] [--limit 20] [--cursor <cursor>]` | Page through active and historical Runs known to the daemon. |

Common `run` flags include `--workdir`, `--approval auto|ask|auto_safe|unattended`, `--user-questions`, `--warm-idle-seconds`, `--local-worktree`, `--shadow-git`, `--worktree-path`, `--reuse-worktree`, `--detach-head`, `--worktree-cleanup keep|on_success|always`, `--repo-credentials-ref`, `--snapshot-before-cleanup`, `--restore-snapshot`, `--docker-image`, `--workspace-plugin`, `--provider-api-key-env`, `--provider-api-key-secret`, `--skill`, `--skill-bundle`, `--mcp`, `--secret`, and `--auto-vault-secrets`. Use `--idle-timeout`, `--tool-idle-timeout`, or `--interaction-timeout` for watchdog overrides, `--output-schema` and `--strict-output-schema` for structured results, and `--close-after-turn` for single-turn execution with cleanup. Use `--watch=false` to return after submission and manage the session separately. `--close-after-turn` requires a prompt or attachment and watches the initial turn until it ends.

`agentd sessions` reads native sessions discoverable by the driver. Codex and Pi support pagination. Antigravity filters by the requested `--workdir`. Use `--workdir` to select the project directory when listing Gemini session history. The Claude driver currently lacks native listing. Use `agentd runs` for daemon records of local and remote Runs. With ACP, `agentd withdraw` applies to input still queued in agentd. See the [compatibility matrix](runtime-compatibility.md) for CLI and driver coverage.

`--secret` and `--provider-api-key-secret` use the [Secret Vault hook](../../cmd/agentd-hook-secret-vault/README.md) to inject credentials into a run. Enable it for the daemon before using these flags.

**Docker in-container sandboxes.** `--docker-image` selects the container image (which must include the target Runtime CLI; may be omitted when the Profile sets `sandbox.default_image`), `--docker-workdir` sets the container mount path for the host working directory (default `/workspace`), and `--docker-network` sets the container network (defaults to Profile `sandbox.default_network`, default `bridge`, supporting custom networks or `none`). Additional sandbox flags include `--sandbox-scope <id>`, `--extra-mount <host>:<container>[:ro|rw]` (repeatable for shared team directories), `--sandbox-runtime <runc|runsc|kata>`, `--sandbox-lifecycle <per_run|per_session>`, `--sandbox-idle-ttl <seconds>`, `--sandbox-memory-mb`, `--sandbox-cpus`, `--sandbox-pids`, `--sandbox-writable-rootfs`, and `--force-new-container`. Adapted drivers (`codex`, `claude`, `dsh-native`, `pi`, `acp`) run directly inside the non-root container; unadapted drivers fail closed. See [container-isolated execution](sandbox-execution.md) and [operations and hardening](operations.md).

## Workspaces and storage

| Command | Purpose |
|---|---|
| `agentd diff <run_id> [--patch]` | Summarize uncommitted workspace changes. `--patch` includes the redacted unified diff. |
| `agentd merge-check <run_id...> [--base <ref>]` | Calculate a three-way merge without applying it. A successful check returns `merged_tree_sha`. |
| `agentd merge-apply <run_id...> --expected-tree <sha>` | Apply the verified tree back to Shadow Git original directories or newly created managed local Git worktrees (verifying shared base, unmoved branch/HEAD, clean tree/index, and authorization; preserves permissions and rollback journal without staging, committing, or moving refs). Use ordinary Git merges for externally reused worktrees, remote clones, and restored snapshots. |
| `agentd siblings --run-id <run_id>` | List visible Runs in the same workspace group. |
| `agentd run --runtime <runtime> --repo-url <url> --repo-credentials-ref vault:reader <prompt>` | Prepare a private repository with a matching read grant. |
| `agentd workspace-push <run_id> --expected-head-sha <sha> --target-ref refs/heads/review/example --repo-credentials-ref vault:publisher` | An authenticated local operator can publish the recorded commit from a successful Run. Success requires an independent remote SHA check. Check the remote before retrying an unconfirmed result. |
| `agentd workspace-cleanup <run_id> [--snapshot] [--delete-branch] [--force]` | Clean a daemon-managed worktree after its Run is terminal. External worktrees retain external ownership. |
| `agentd workspace-restore <snapshot_id> --to <path>` | Restore a local snapshot. For a remote transfer, use `--download-url <url> --sha256 <digest>` in place of a local snapshot ID. |
| `agentd storage list [--status orphan] [--include-cleaned]` | Compare the artifact ledger with the managed filesystem. `storage inventory` is an alias for `storage list`. |
| `agentd storage snapshots [--run <run_id>]` | List workspace snapshots and summary metadata. |
| `agentd storage snapshot <run_id> [--out <file.tar.gz> \| --upload-url <url>]` | Save a workspace snapshot. `--out` exports an archive directly without retaining a snapshot. `--upload-url` uploads to a presigned URL. |
| `agentd storage export <snapshot_id> --out <file.tar.gz>` | Export a saved snapshot and verify its SHA-256. |
| `agentd storage import <file.tar.gz>` | Import a snapshot archive into the Profile's storage in chunks. |
| `agentd gc [--older-than 168h] [--prune-worktrees] [--dry-run]` | Preview or reclaim eligible terminal records, managed worktrees, caches, and orphaned artifacts. The age here is an example. |

## Hybrid sync and collaboration

### Control plane binding

| Command | Purpose |
|---|---|
| `agentd connect <control-plane-url> (--enroll-token <token> or --machine-token <token>)` | Bind the current Profile to a control plane. Save non-secret settings and machine identity, and store the token in the OS credential store or a local credential file with mode `0600`. |
| `agentd disconnect [--keep-config]` | Delete the current Profile's stored machine token and clear the endpoint from its configuration file by default. Pass `--keep-config` to retain the endpoint. |

`--enroll-token` exchanges a one-time token through `EnrollMachine`. A blank endpoint in the response retains the validated CLI URL. A valid non-empty endpoint overrides that URL. An invalid non-empty endpoint causes enrollment to fail. `--machine-token` verifies the existing credential with `RegisterMachine` by default. Pass `--skip-verify` to save that credential offline.

`connect` also accepts `--name`, repeatable `--label key=value`, and the following flags.

| Flag | Accepted values or behavior |
|---|---|
| `--trust-tier` | `personal`, `shared_isolated` |
| `--local-sync` | `off`, `metadata_usage`, `full_redacted` |
| `--heartbeat-only` | Require negotiated registration and heartbeats, with optional capability sync and no dispatch or Run upload |
| `--remote-dispatch` | `disabled`, `isolated_only`, `allow_all` |
| `--probe-level` | `none`, `local`, `account`, `models` (defaults to `models` on initial enrollment when unset) |
| `--install-service` | Register the OS background service |

Explicit sync and dispatch flags take precedence over control plane recommendations. Restart a running daemon to load binding changes. Revoke machine credentials on the control plane. See [integration modes and machine enrollment](integration-modes.md) for examples.

### Local collaboration and events

| Command | Purpose |
|---|---|
| `agentd share <run_id> [--off]` | Toggle collaboration for a local Run. Sharing requires `full_redacted` sync. |
| `agentd events` | Subscribe to daemon-level events such as lifecycle updates, policy changes, plugin reloads, and tunnel state. |

## Plugins

| Command | Purpose |
|---|---|
| `agentd plugin list` | List installed driver, workspace, and hook plugins offline. |
| `agentd plugin inspect <name> [--live]` | Read the manifest, SHA-256, and option schema. `--live` includes online generation and reference counts. |
| `agentd plugin verify` | Compare installed binary hashes against `plugin_sha256_allowlist` offline. |
| `agentd plugin install <source-path> [--manifest <yaml>] [--sha256 <hex>] [--enable]` | Install or replace a binary atomically. New installs start disabled by default and installation leaves the allowlist alone. |
| `agentd plugin rollback <name>` | Verify and restore the previous archived binary. |
| `agentd plugin enable <name>` / `agentd plugin disable <name>` | Update the current Profile's desired plugin state. |
| `agentd plugin options list <name>` | Read options and their configured state. |
| `agentd plugin options set <name> <key>=<value>` | Set a regular option. For secrets, use `options set <name> --key <key> --value-stdin`. |
| `agentd plugin options unset <name> <key>` | Remove a Profile option override. |
| `agentd plugin reload [name] [--drain-timeout 30s]` | Stage the new generation and drain affected references before swapping. |
| `agentd plugin remove <name> [--purge]` | Remove the installed plugin and optionally its version archive. |

## Profile Secret Vault

| Command | Purpose |
|---|---|
| `agentd secret set <alias> [--env <VAR>] [--allow-runtime <id>] [--allow-host <host>] (--value-stdin \| --value-file <path>)` | Add a secret with an optional environment name and injection policy. |
| `agentd secret list` / `agentd secret inspect <alias>` | Inspect aliases, policy, version, and fingerprints without printing values. |
| `agentd secret rotate <alias> (--value-stdin \| --value-file <path>)` | Replace a value atomically and increment its version. |
| `agentd secret reveal <alias>` | Print an explicitly selected value in a trusted local terminal. |
| `agentd secret rm <alias>` | Remove the locally stored value and its registration. |
| `agentd secret tokenize` | Replace known or recognized credentials in input with `{{agentd:secret:<alias>}}` placeholders. |
| `agentd secret export-magpie [--include-values] [--out <file>]` | Export gateway redaction rules. By default, the rules omit values. |

See [Profile configuration](configuration.md) and [the operations guide](operations.md) for deployment examples.

## Run diagnostics and warm reuse

```bash
agentd --profile local diag <run_id>
agentd --profile local diag <run_id> --json
agentd --profile local run --runtime codex --workdir . --session-id <session_id>   --close-after-turn --warm-idle-seconds 30 --approval auto_safe "Inspect this directory"
```

`diag` reads the existing Run and WAL through the local daemon. It reports state, cleanup, failure codes, redacted failure and warning summaries, capabilities, and structured recovery facts. It scans the first 64 and latest 128 records and displays up to 24 recent entries. Native frames, prompts, tool arguments and results, conversation excerpts, and credentials are excluded.

For the next Run, use a new `--run-id` with the same `--session-id` and pass the previous `native_session_handle` from `agentd status <run_id> --json` as `--resume`. `--warm-idle-seconds` defaults to zero and accepts 0–600. A positive value tells the CLI to wait for the daemon to persist the terminal.

## Initialization and diagnostics

- `agentd init --mode local` creates a local Profile configuration. `agentd init --mode control-plane --endpoint URL` configures a remote connection. Then enroll with `agentd connect` or supply pre-issued machine credentials.
- `agentd diag` checks the current Profile, control-plane connectivity, bundle lock sources, scratch writability, and Tier-1 runtimes.
- `agentd run inspect <run-id>` shows state, pending requests, applied policy, and recent key events. `agentd diag <run-id>` remains available for existing callers.
