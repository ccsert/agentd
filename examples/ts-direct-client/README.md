# TypeScript direct client

Use Node 24 and build the SDK from the repository root.

```sh
pnpm --dir sdk/ts install --frozen-lockfile
pnpm --dir sdk/ts build
sdk/ts/node_modules/.bin/tsc -p examples/ts-direct-client/tsconfig.json --noEmit
```

### Enrollment with the control plane

Use a disposable test enrollment. The `enroll` command makes one `ControlPlaneService.EnrollMachine` call and **consumes a one-time token**. It works without a local daemon. Supply `AGENTD_ENROLL_TOKEN` through your environment and set `AGENTD_CONTROL_PLANE_URL` to a trusted HTTPS base URL. The example also accepts HTTP on `localhost`, `127.0.0.1` and `[::1]` for local tests.

```sh
AGENTD_CONTROL_PLANE_URL=https://control.example.org/rpc \
  AGENTD_DISPLAY_NAME="SDK test" node examples/ts-direct-client/index.ts enroll
```

Set `AGENTD_MACHINE_ID` to request a specific ID. Otherwise the sample generates a UUID. The optional `AGENTD_DISPLAY_NAME` labels the request. The sample checks the issued machine identity, credential and any nonblank endpoint override. Both URLs may have a path prefix and must exclude credentials, whitespace, query strings and fragments. The client refuses redirects.

Only the assigned `machineId` is printed. The sample discards the machine credential when it exits and leaves the local Profile unchanged. For a persistent binding, use `agentd connect` with a **fresh** enrollment token. The CLI stores the machine credential and Profile configuration. If an RPC fails, check the machine's enrollment status before requesting another token.

### Local daemon commands

Build the daemon from the same checkout and start it on loopback TCP with `bin/agentd daemon run --local --listen 127.0.0.1:17420`. Local authentication is enabled by default. Set `AGENTD_LOCAL_TOKEN` in the client environment to the token from the active Profile's `daemon.token` file.

```sh
node examples/ts-direct-client/index.ts status
node examples/ts-direct-client/index.ts capabilities
node examples/ts-direct-client/index.ts runs
node examples/ts-direct-client/index.ts probe
node examples/ts-direct-client/index.ts run codex "Write a short greeting"
```

`status` shows the daemon identity, `capabilities` shows its effective sync and dispatch policy and any active bundle, and `runs` returns up to 20 local or platform-dispatched runs. Pass a nonempty `nextCursor` from the response to `runs <cursor>` for the next page.

### Model discovery, a single turn and replay

```sh
node examples/ts-direct-client/index.ts models
node examples/ts-direct-client/index.ts once codex "Write a short greeting"
node examples/ts-direct-client/index.ts events "$run_id" "$stream_id" "$after_seq"
```

`models` calls `ProbeRuntimes` at `PROBE_LEVEL_MODELS`. Each runtime includes its reported `defaultModel` (`default_model` on the wire), model descriptors and catalog status. An empty default means the runtime did not report one. Set `AGENTD_MODEL` for `once` to explicitly select a model. Leaving it unset delegates selection to the runtime.

`once` starts a Run with `close_after_turn=true` and a fresh `WORKSPACE_MODE_EPHEMERAL` directory. It ignores `AGENTD_WORKDIR`. The directory is temporary and does not isolate operating system permissions. The first output line contains `runId` and `streamId`. Subsequent lines contain WAL records with decimal string `seq` values.

Save the two IDs and the last successfully processed sequence **for that stream**. Use these values as `run_id`, `stream_id` and `after_seq` above. `events` reads a snapshot with `follow=false`, prints only records strictly after that cursor and exits. Use `0` for a full replay. Sending the final cursor again produces no records. The SDK resumes interrupted reads from the last delivered sequence. Both commands exit nonzero when a replayed or live terminal record reports failure or cancellation.

The client parses `after_seq` as an unsigned decimal `uint64` with `BigInt`. Keep cursor values as strings when using JSON tools. The daemon's SQLite store rejects cursors greater than `9223372036854775807` (2⁶³ − 1).

### Sessions and interactive runs

`sessions <runtime> [cursor]` lists up to 20 native sessions for a runtime that supports session discovery. Pass `nextCursor` as the optional cursor to get the next page. `fork <source-run-id> [prompt]` uses a run ID from `runs` to fork its native session and prints the new run and session IDs. The source runtime must support forking. Omitting the prompt creates the fork without sending new input.

```sh
node examples/ts-direct-client/index.ts sessions codex
node examples/ts-direct-client/index.ts sessions codex "$next_cursor"
node examples/ts-direct-client/index.ts fork "$source_run_id" "Try a different approach"
```

The client defaults to `http://127.0.0.1:17420`. Set `AGENTD_ADDR` to override it and optionally set `AGENTD_WORKDIR` to a path allowed by the daemon. Select an installed, authenticated runtime for `run`. The command prints the run identity and then streams the WAL. Use the printed run ID from another terminal to send input or abort the current turn.

```sh
node examples/ts-direct-client/index.ts steer "$run_id" "Make it one sentence"
node examples/ts-direct-client/index.ts compact "$run_id" "Retain the decisions"
node examples/ts-direct-client/index.ts abort "$run_id" "Stop the turn"
```

`compact` accepts optional instructions and prints the daemon's receipt. The active runtime must support native compaction.

### Workspace inspection

```sh
node examples/ts-direct-client/index.ts diff "$run_id"
node examples/ts-direct-client/index.ts merge-check "$run_id" "$other_run_id"
node examples/ts-direct-client/index.ts siblings "$run_id" "$workspace_group"
```

`diff` requests a bounded patch. `merge-check` accepts one or more run IDs and reports merge conflicts without applying changes. `siblings` returns up to 20 peer runs and defaults to `AGENTD_RUN_ID` and `AGENTD_WORKSPACE_GROUP` when the arguments are omitted.

The client uses `AGENTD_ENDPOINT` when `AGENTD_ADDR` is unset and `AGENTD_RUN_TOKEN` when `AGENTD_LOCAL_TOKEN` is unset. Use an endpoint supported by this client's TCP transport.
