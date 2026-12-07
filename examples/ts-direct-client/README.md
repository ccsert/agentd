# TypeScript direct client

Use a daemon build that includes the discovery RPCs and `CompactRun`. From the repository root, start it on a loopback TCP address with `bin/agentd daemon run --local --listen 127.0.0.1:17420`. The example uses Node 24. To require local authentication, add `--local-auth` and set `AGENTD_LOCAL_TOKEN` in the client environment to the token from the profile's `daemon.token` file.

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

The client defaults to `http://127.0.0.1:17420`. Set `AGENTD_ADDR` to override it and optionally set `AGENTD_WORKDIR` to a path allowed by the daemon. Select an installed, authenticated runtime for `run`. The command prints the run identity and then streams the WAL. Use the printed run ID from another terminal to send input or abort the current turn.

```sh
node examples/ts-direct-client/index.ts steer "$run_id" "Make it one sentence"
node examples/ts-direct-client/index.ts compact "$run_id" "Retain the decisions"
node examples/ts-direct-client/index.ts abort "$run_id" "Stop the turn"
```

`compact` accepts optional instructions and prints the daemon's receipt. The active runtime must support native compaction.
