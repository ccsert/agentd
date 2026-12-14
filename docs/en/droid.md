# Factory Droid native driver

Select `droid` for one bidirectional stream-jsonrpc process per session. Probing checks installation only. Configure the model on the host.

The driver requests normal permissions with autonomy off and verifies effective settings before prompting. Resume requires a stored UUID, matching working directory, compatible settings and an idle session. The driver never substitutes a new session. One text turn runs at a time. Native completion must match the sent message ID. An interrupt timeout terminates the process group.

Default and ask delegate one-time tool approval to the host. Explicit auto can only accept an offered proceed_once. Unattended denies requests. Expired and unsupported requests never grant permission. Queueing, steering, questions, MCP injection, skills, provider overrides, structured output, user configuration isolation and forks are unavailable. A system prompt can only be set on creation.

Set `AGENTD_TEST_DROID` to an absolute Droid 1.33.0 executable path and run `go test -race -count=1 -v ./internal/runtimes/droid`. This exercises the native CLI with a temporary home and a local simulated model.
