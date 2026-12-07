# Java direct client

From the repository root, run the daemon locally with `bin/agentd daemon run --local`. The client targets Java 17 and uses plaintext HTTP/2 gRPC. With the dependencies already cached, build the SDK and example offline.

```sh
mvn -o -f sdk/java/pom.xml -B install -DskipTests
mvn -o -f examples/java-direct-client/pom.xml -B compile
mvn -o -f examples/java-direct-client/pom.xml -B \
  org.apache.maven.plugins:maven-dependency-plugin:3.8.1:build-classpath \
  -Dmdep.outputFile=target/classpath
```

```sh
example=examples/java-direct-client
cp="$example/target/classes:$(cat "$example/target/classpath")"
java -cp "$cp" dev.agentd.example.DirectClientExample status
java -cp "$cp" dev.agentd.example.DirectClientExample probe
java -cp "$cp" dev.agentd.example.DirectClientExample run codex "Write a short greeting"
```

On Windows, use `;` as the classpath separator. Set `AGENTD_ADDR` to override `127.0.0.1:17420` and optionally set `AGENTD_WORKDIR` to a path allowed by the daemon. Select an installed, authenticated runtime for `run`. The command prints the run identity and streams the WAL. Use the run ID in another terminal to send input or abort the current turn.

```sh
java -cp "$cp" dev.agentd.example.DirectClientExample steer "$run_id" "Make it one sentence"
java -cp "$cp" dev.agentd.example.DirectClientExample abort "$run_id" "Stop the turn"
```
