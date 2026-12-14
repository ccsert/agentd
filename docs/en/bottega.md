# Bottega native protocol

The `bottega` runtime starts a separately installed `bottega serve` process per session using protocol 1 over JSON lines. Set explicit auto approval and supply an Anthropic model ID, Messages base URL and key. Use only trusted workspaces. A separate home with the chat app does not sandbox filesystem access.

The driver checks the handshake, model, apps and requested thinking level. Resume requires a persistent session store and the same working directory, endpoint and model. Without storage it creates a temporary session.

Text prompts and steering require command acknowledgements. Cancellation uses cancel. Turn completion follows turn_ended. Only agent chat posts count as replies. Usage accumulates from reported step counts per connection. The driver supports additional instructions and requests disposal before process group cleanup.

Busy queues, interrupt delivery, approval callbacks, attachments, MCP, skills, structured output, forks, inherited configuration and extra environment are unavailable. The installation probe does not infer authentication.

Run with Bottega 0.3.0 against an isolated local Messages fixture.

```sh
AGENTD_TEST_BOTTEGA=/absolute/path/to/bottega go test -race -count=1 -v ./internal/runtimes/bottega
```

Inputs are limited to 1 MiB and inbound JSON lines to 2 MiB. The session fails on event overflow. The real CLI fixture verifies steering, usage, cross-process history restoration and cancellation. No hosted model is involved.
