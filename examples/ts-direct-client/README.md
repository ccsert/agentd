# TypeScript direct client

From the repository root, run the daemon locally with `bin/agentd daemon run --local`. The client uses Node 24 and the dependencies already installed under `sdk/ts/node_modules`.

```sh
sdk/ts/node_modules/.bin/tsc -p examples/ts-direct-client/tsconfig.json --noEmit
sdk/ts/node_modules/.bin/tsc -p sdk/ts/tsconfig.json

node examples/ts-direct-client/index.ts status
node examples/ts-direct-client/index.ts probe
node examples/ts-direct-client/index.ts run codex "Write a short greeting"
```

The client defaults to `http://127.0.0.1:17420`. Set `AGENTD_ADDR` to override it and optionally set `AGENTD_WORKDIR` to a path allowed by the daemon. Select an installed, authenticated runtime for `run`. The command prints the run identity and then streams the WAL. Use the printed run ID from another terminal to send input or abort the current turn.

```sh
node examples/ts-direct-client/index.ts steer "$run_id" "Make it one sentence"
node examples/ts-direct-client/index.ts abort "$run_id" "Stop the turn"
```
