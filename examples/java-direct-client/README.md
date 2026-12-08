# Java direct client

Use an agentd v0.10.0 daemon build. From the repository root, start it on a loopback TCP address with `bin/agentd daemon run --local --listen 127.0.0.1:17420`. The Java 17 example uses plaintext HTTP/2 gRPC. To require local authentication, add `--local-auth` and set `AGENTD_LOCAL_TOKEN` in the client environment to the token from the profile's `daemon.token` file. Install the SDK from this checkout so Maven resolves the RPCs at the version pinned in the example POM.

```sh
mvn -f sdk/java/pom.xml -B install -DskipTests
mvn -f examples/java-direct-client/pom.xml -B compile
mvn -f examples/java-direct-client/pom.xml -B \
  org.apache.maven.plugins:maven-dependency-plugin:3.8.1:build-classpath \
  -Dmdep.outputFile=target/classpath
```

```sh
example=examples/java-direct-client
cp="$example/target/classes:$(cat "$example/target/classpath")"
java -cp "$cp" dev.agentd.example.DirectClientExample status
java -cp "$cp" dev.agentd.example.DirectClientExample capabilities
java -cp "$cp" dev.agentd.example.DirectClientExample runs
java -cp "$cp" dev.agentd.example.DirectClientExample probe
java -cp "$cp" dev.agentd.example.DirectClientExample run codex "Write a short greeting"
```

`status` shows the daemon identity, `capabilities` shows its effective sync and dispatch policy and any active bundle, and `runs` returns up to 20 local or platform-dispatched runs. Pass a nonempty `next_cursor` from the response to `runs <cursor>` for the next page.

`sessions <runtime> [cursor]` lists up to 20 native sessions for a runtime that supports session discovery. Pass `next_cursor` as the optional cursor to get the next page. `fork <source-run-id> [prompt]` uses a run ID from `runs` to fork its native session and prints the new run and session IDs. The source runtime must support forking. Omitting the prompt creates the fork without sending new input.

```sh
java -cp "$cp" dev.agentd.example.DirectClientExample sessions codex
java -cp "$cp" dev.agentd.example.DirectClientExample sessions codex "$next_cursor"
java -cp "$cp" dev.agentd.example.DirectClientExample fork "$source_run_id" "Try a different approach"
```

On Windows, use `;` as the classpath separator. Set `AGENTD_ADDR` to override `127.0.0.1:17420` and optionally set `AGENTD_WORKDIR` to a path allowed by the daemon. Select an installed, authenticated runtime for `run`. The command prints the run identity and streams the WAL. Use the run ID in another terminal to send input or abort the current turn.

```sh
java -cp "$cp" dev.agentd.example.DirectClientExample steer "$run_id" "Make it one sentence"
java -cp "$cp" dev.agentd.example.DirectClientExample compact "$run_id" "Retain the decisions"
java -cp "$cp" dev.agentd.example.DirectClientExample abort "$run_id" "Stop the turn"
```

`compact` accepts optional instructions and prints the daemon's receipt. The active runtime must support native compaction.

### Workspace inspection

```sh
java -cp "$cp" dev.agentd.example.DirectClientExample diff "$run_id"
java -cp "$cp" dev.agentd.example.DirectClientExample merge-check "$run_id" "$other_run_id"
java -cp "$cp" dev.agentd.example.DirectClientExample siblings "$run_id" "$workspace_group"
```

`diff` requests a bounded patch. `merge-check` accepts one or more run IDs and reports merge conflicts without applying changes. `siblings` returns up to 20 peer runs and defaults to `AGENTD_RUN_ID` and `AGENTD_WORKSPACE_GROUP` when the arguments are omitted.

The client uses `AGENTD_ENDPOINT` when `AGENTD_ADDR` is unset and `AGENTD_RUN_TOKEN` when `AGENTD_LOCAL_TOKEN` is unset. Use an endpoint supported by this client's TCP transport.
