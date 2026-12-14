# DeepSeek Harness SDK

Select `dsh-native` for a separate `dsh --profile sdk` process. The original `dsh` ID still uses ACP. This implementation was exercised with 0.2.2-rc.1. The installation probe does not infer login status.

The SDK uses the read-only preset and the deepseek-official route. Configure DEEPSEEK_API_KEY on the host. Sessions use a dedicated DSH_HOME partitioned by working directory under the profile. Resume requires a stored session UUID in that partition. Without persistent storage the session is temporary.

Send text while idle. A prompt acknowledgement does not end the turn. The driver waits for the root result and session/wait, projects child tools under the parent, and reports usage from the current connection. Cancelling terminates the process group.

Default, ask and auto_safe delegate native approval requests to the host. Explicit auto permits only the current request. Unattended denies requests and questions. MCP injection, custom providers, system instructions, skills, attachments, forks and explicit user configuration exclusion are unavailable. Use ACP for injected MCP.

To verify the real SDK with a local simulated model, child task and cold resume, run

```sh
AGENTD_TEST_DSH_EXECUTABLE="$(command -v dsh)" go test -race -count=1 -v ./internal/runtimes/dsh
```
