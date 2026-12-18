# Integration modes and machine enrollment

Use this guide when connecting an orchestration service, desktop IDE, or local CLI to `agentd.v1`.

## Integration modes

| Mode | Protocol and topology | Typical use |
|---|---|---|
| **Remote orchestration** | The node connects outbound to `ControlPlaneService` through `RegisterMachine` and the bidirectional HTTP/2 `Attach` stream. It can fall back to HTTP/1.1 claim, event push, command polling, and heartbeat RPCs. | Dispatch Runs to personal or shared machines, watch progress, and recover work using lease fencing and claim reconciliation. |
| **Local-first hybrid sync** | The CLI or IDE talks directly to the local `DaemonService`. The daemon reports to the control plane with `SyncLocalRun` and `PushLocalEvents`, and pulls policy and defaults through `SyncCapabilityBundle`. | Run locally and associate the Run with a control plane record using `correlation_ref`. `agentd share` enables collaboration when `full_redacted` sync and policy allow it. The local WAL supports offline execution and later sync. |
| **Concurrent workspace groups** | Use `workspace_group` and `agent_visibility` with isolated worktrees, scoped credentials, and workspace diff and merge RPCs. | Run agents in parallel, inspect uncommitted changes with `GetRunDiff`, preflight conflicts with `CheckMergeWorkspaces`, and apply changes with `ApplyWorkspaceMerge`. |
| **Model gateway and structured automation** | Use `ModelProviderConfig`, `output_schema_json`, `strict_output_schema`, and `diff_stats`. | Supply short-lived organization gateway credentials per Run or request structured output in CI and review tasks. See the [runtime compatibility matrix](runtime-compatibility.md) for driver capabilities, credential isolation, and live verification. |

## One-step enrollment

1. The control plane issues a short-lived, one-time `enrollment_token` for the machine operator to use with `agentd connect`.
2. The CLI validates the command-line URL and local options and stages a candidate configuration. It then calls `EnrollMachine` with the enrollment token and machine descriptor.
3. The control plane returns a machine identity and a machine token. It can also supply policy recommendations, an initial capability bundle, and an endpoint override. A blank response endpoint keeps the validated CLI URL. A valid non-empty endpoint overrides it. An invalid non-empty endpoint stops enrollment.
4. The CLI stores the token in the OS credential store or the Profile's local credential file, atomically replaces `config.yaml`, and saves the machine binding and any versioned initial capability bundle in `state.db`.
5. Run `agentd daemon run --profile work` to connect outbound, or use `--install-service` to register the OS background service. Restart a running daemon to load binding changes.

### Heartbeat-only connections

Use a separate Profile for inventory. Leave an existing orchestrator connected and have it forward state if needed.

```bash
agentd connect https://cp.example.com/rpc --profile inventory --heartbeat-only --enroll-token "<once>"
agentd daemon run --profile inventory
```

Check mode and connectivity with `agentd status --profile inventory`. Local sync is off and remote dispatch is disabled. Verification is required. New bindings default to local inventory probes unless configured otherwise. Use the canonical endpoint. Server overrides and environment changes to the saved binding are rejected. Stop and disconnect before changing the mode or endpoint, or use a new Profile. An older server may consume a token before negotiation fails.

### Commands

```bash
# Enroll using a one-time token and explicitly select redacted sync and isolated dispatch.
agentd connect https://cp.example.com/rpc \
  --profile work \
  --enroll-token "<one_time_token>" \
  --local-sync full_redacted \
  --remote-dispatch isolated_only \
  --label os=macos --label role=backend

# Register the system service during enrollment.
agentd connect https://cp.example.com/rpc --profile work --enroll-token "<once>" --install-service

# Bind a pre-issued machine token and verify it with RegisterMachine.
agentd connect https://cp.example.com/rpc --profile work --machine-token "<machine_token>"
# Add --skip-verify to save a machine token offline.

# Remove the stored token and clear the endpoint from the configuration file.
agentd disconnect --profile work
```

### Tokens, endpoints, and policy

1. Store only a hash of each enrollment token on the control plane, expire it promptly (for example, after 10 minutes), and consume it atomically on first use.
2. Scope the issued machine token to this machine and Profile. The CLI stores it in the OS credential store and falls back to a `0600` file when the store is unavailable. Keep tokens out of `config.yaml` and logs.
3. Explicit CLI sync and dispatch flags take precedence over control plane recommendations, followed by existing Profile values or the defaults `off` and `isolated_only`. `disconnect` removes the stored token and clears the endpoint from the configuration file by default. Revoke server-side credentials on the control plane.
4. Both the CLI URL and a non-empty response `control_plane_endpoint` must be HTTP(S) base URLs with a host and without user information, a query, a fragment, or embedded whitespace. The config file defaults to the selected Profile directory. `data_dir` can set a separate directory for the local credential file and SQLite.

## Control plane integration checklist

- **Authentication.** Validate and consume the one-time token in `EnrollMachine`. Authenticate the other 12 RPCs with `Authorization: Bearer <control_plane_token>` and bind calls to the machine identity. The [minimal control plane example](../../examples/minimal-control-plane) is for local development. Implement real token issuance, validation, and revocation in production.
- **Full tunnel transport.** Support bidirectional HTTP/2 `Attach` and HTTP/1.1 fallback through `ClaimRuns`, `PushEvents`, `PollCommands`, and `Heartbeat`.
- **Remote Runs.** Enforce the current `lease_epoch` on `PushEvents`, `RenewLease`, `AckCommand`, and `CompleteRun`. Deduplicate events by `(stream_id, seq)`.
- **Local Runs.** Correlate `SyncLocalRun` and `PushLocalEvents` with platform records through `correlation_ref`. Send collaboration commands only for shared Runs when policy allows. A changed `HeartbeatResponse.capability_bundle_version` triggers a pull through `SyncCapabilityBundle`.

See the [protocol specification](protocol-v1.md) for field semantics, the [CLI reference](cli-reference.md) for command options, and the [SDK guide](sdk-guide.md) for generated clients.
