# TypeScript direct client

Build the daemon and SDK from the same checkout. From the repository root, start the daemon on loopback TCP with `bin/agentd daemon run --local --listen 127.0.0.1:17420`. The example uses Node 24. Local authentication is enabled by default. Set `AGENTD_LOCAL_TOKEN` in the client environment to the token from the active Profile's `daemon.token` file.

```sh
pnpm --dir sdk/ts install --frozen-lockfile
pnpm --dir sdk/ts build
sdk/ts/node_modules/.bin/tsc -p examples/ts-direct-client/tsconfig.json --noEmit

node examples/ts-direct-client/index.ts status
node examples/ts-direct-client/index.ts capabilities
node examples/ts-direct-client/index.ts runs
node examples/ts-direct-client/index.ts probe
node examples/ts-direct-client/index.ts run codex "Write a short greeting"
```

`status` shows the daemon identity, `capabilities` shows its effective sync and dispatch policy and any active bundle, and `runs` returns up to 20 local or platform-dispatched runs. Pass a nonempty `nextCursor` from the response to `runs <cursor>` for the next page.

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
