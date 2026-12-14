# Kimi Code KAP

Select `kimi-native` for a fresh local KAP 1.0 service on a random loopback port. The driver accepts stable 2.x releases from 2.7.3 and verifies the actual handshake. Older installations can use the separate `kimi` ACP entry.

Use this adapter only with a trusted workspace. Explicit `auto` approval enables automatic tool execution. The driver checks the effective permission mode and model before sending text. A temporary home does not sandbox filesystem access.

Supply an OpenAI Chat model, base URL and API key. Text prompts run one at a time. Cancellation targets the native prompt ID. Each child subscription is distinct, and only the root agent ends the turn. Resume, fork, structured output, MCP, skills, custom headers, extra environment, host questions, reasoning effort and images are unavailable.

This check runs a real CLI against a simulated local model. The verified version is 2.10.0.

```sh
AGENTD_TEST_KIMI_NATIVE=/absolute/path/to/kimi go test -race -count=1 -v ./internal/runtimes/kimi
```
