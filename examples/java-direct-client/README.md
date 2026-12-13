# Java direct client

Use JDK 17 and Maven from the repository root. This build compiles the SDK and the example together and leaves the installed SDK untouched.

```sh
mvn -B -f examples/java-reactor.xml -pl :agentd-java-direct-client -am compile \
  org.apache.maven.plugins:maven-dependency-plugin:3.8.1:build-classpath \
  -DincludeScope=runtime -Dmdep.outputFile=target/classpath
example=examples/java-direct-client
cp="$example/target/classes:$(cat "$example/target/classpath")"
```

On Windows, use `;` as the classpath separator.

## Try a single enrollment

`enroll` calls `ControlPlaneService.EnrollMachine` directly over HTTP/2 gRPC. Use a disposable, single-use enrollment token supplied through `AGENTD_ENROLL_TOKEN` in the client environment. No local daemon is needed. Use HTTPS for the control plane. For local testing, plaintext HTTP is accepted on `localhost`, `127.0.0.1`, and `[::1]`. A gateway path prefix is supported.

```sh
export AGENTD_CONTROL_PLANE_URL=https://control.example.com/rpc
AGENTD_DISPLAY_NAME="Example node" java -cp "$cp" dev.agentd.example.DirectClientExample enroll
unset AGENTD_ENROLL_TOKEN
```

`AGENTD_MACHINE_ID` defaults to a new UUID. The example sends that ID in both `requested_machine_id` and `machine.machine_id`. `AGENTD_DISPLAY_NAME` is optional. The client validates the returned identity, machine token and any nonblank `control_plane_endpoint` override. Both URLs require a host and exclude user info, query strings and fragments. A blank override keeps the requested address.

Only the returned `machine_id` is printed. The client sends no local daemon bearer, discards the issued machine token and leaves local Profiles unchanged. **The exchange consumes the one-time token.** If a response is lost, check the enrollment on the control plane before retrying. For a persistent binding, use `agentd connect` with a fresh token. The [enrollment guide](../../docs/integration-modes.md) covers Profile configuration, credential storage and starting the daemon.

## Connect to a local daemon

Build the daemon with `make build` and run `bin/agentd daemon run --local --listen 127.0.0.1:17420` in another terminal. The local client uses plaintext HTTP/2 gRPC on loopback. Local authentication is enabled by default. Set `AGENTD_LOCAL_TOKEN` in the client environment to the token from the active Profile's `daemon.token` file.

```sh
java -cp "$cp" dev.agentd.example.DirectClientExample status
java -cp "$cp" dev.agentd.example.DirectClientExample capabilities
java -cp "$cp" dev.agentd.example.DirectClientExample runs
java -cp "$cp" dev.agentd.example.DirectClientExample probe
java -cp "$cp" dev.agentd.example.DirectClientExample models
java -cp "$cp" dev.agentd.example.DirectClientExample run codex "Write a short greeting"
```

`status` shows the daemon identity, `capabilities` shows its effective sync and dispatch policy and any active bundle, and `runs` returns up to 20 local or platform-dispatched runs. Pass a nonempty `next_cursor` from the response to `runs <cursor>` for the next page.

`sessions <runtime> [cursor]` lists up to 20 native sessions for a runtime that supports session discovery. Pass `next_cursor` as the optional cursor to get the next page. `fork <source-run-id> [prompt]` uses a run ID from `runs` to fork its native session and prints the new run and session IDs. The source runtime must support forking. Omitting the prompt creates the fork without sending new input.

```sh
java -cp "$cp" dev.agentd.example.DirectClientExample sessions codex
java -cp "$cp" dev.agentd.example.DirectClientExample sessions codex "$next_cursor"
java -cp "$cp" dev.agentd.example.DirectClientExample fork "$source_run_id" "Try a different approach"
```

Set `AGENTD_ADDR` to override `127.0.0.1:17420` and optionally set `AGENTD_WORKDIR` to a path allowed by the daemon. Select an installed, authenticated runtime for `run`. The command prints the run identity and streams the WAL. Use the run ID in another terminal to send input or abort the current turn.

```sh
java -cp "$cp" dev.agentd.example.DirectClientExample steer "$run_id" "Make it one sentence"
java -cp "$cp" dev.agentd.example.DirectClientExample compact "$run_id" "Retain the decisions"
java -cp "$cp" dev.agentd.example.DirectClientExample abort "$run_id" "Stop the turn"
```

`compact` accepts optional instructions and prints the daemon's receipt. The active runtime must support native compaction.

### Discover models and run one turn

`probe` checks local installations. `models` uses `PROBE_LEVEL_MODELS` and may start runtime processes. It prints each runtime's model catalog and upstream `default_model`. An empty default means the runtime did not report one. Use the catalog state and issue fields to diagnose unavailable lists.

```sh
java -cp "$cp" dev.agentd.example.DirectClientExample once codex "Write a short greeting"
```

`once` sets `close_after_turn=true` and requests a fresh `WORKSPACE_MODE_EPHEMERAL` directory, ignoring `AGENTD_WORKDIR`. The daemon reclaims this directory on exit. Set `AGENTD_MODEL` for this command to select an explicit model ID. Otherwise the runtime chooses. Both `once` and `run` print the run and stream IDs, then follow events using the SDK's `ResumableEventStream`.

### Replay from the last processed record

Save the `run_id`, `stream_id` and last successfully processed `seq` together. Pass that exact sequence as `after-seq`. Use `0` to read from the start.

```sh
java -cp "$cp" dev.agentd.example.DirectClientExample events "$run_id" "$stream_id" "$last_seq"
```

`events` reads a snapshot with `follow=false` and prints only records with a greater sequence. The client parses unsigned decimal `uint64` values exactly. SQLite-backed daemons accept cursors through `9223372036854775807` (2^63 − 1). A mismatched run or stream stops the read before printing that record. A failed or cancelled terminal record gives a nonzero exit code.

### Workspace inspection

```sh
java -cp "$cp" dev.agentd.example.DirectClientExample diff "$run_id"
java -cp "$cp" dev.agentd.example.DirectClientExample merge-check "$run_id" "$other_run_id"
java -cp "$cp" dev.agentd.example.DirectClientExample siblings "$run_id" "$workspace_group"
```

`diff` requests a bounded patch. `merge-check` accepts one or more run IDs and reports merge conflicts without applying changes. `siblings` returns up to 20 peer runs and defaults to `AGENTD_RUN_ID` and `AGENTD_WORKSPACE_GROUP` when the arguments are omitted.

The client uses `AGENTD_ENDPOINT` when `AGENTD_ADDR` is unset and `AGENTD_RUN_TOKEN` when `AGENTD_LOCAL_TOKEN` is unset. Use an endpoint supported by this client's TCP transport.
