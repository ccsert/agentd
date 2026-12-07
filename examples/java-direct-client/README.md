# Java direct client

Use a daemon build that includes the v0.5.0 discovery RPCs. From the repository root, start it on a loopback TCP address with `bin/agentd daemon run --local --listen 127.0.0.1:17420`. The Java 17 example uses plaintext HTTP/2 gRPC with an unauthenticated loopback listener for local development. Install the SDK from this checkout so Maven resolves the discovery RPCs at the version pinned in the example POM.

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

On Windows, use `;` as the classpath separator. Set `AGENTD_ADDR` to override `127.0.0.1:17420` and optionally set `AGENTD_WORKDIR` to a path allowed by the daemon. Select an installed, authenticated runtime for `run`. The command prints the run identity and streams the WAL. Use the run ID in another terminal to send input or abort the current turn.

```sh
java -cp "$cp" dev.agentd.example.DirectClientExample steer "$run_id" "Make it one sentence"
java -cp "$cp" dev.agentd.example.DirectClientExample abort "$run_id" "Stop the turn"
```
