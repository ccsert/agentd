# Qwen Code SDK

Select `qwen-native` for bidirectional stream-json with `--channel=SDK`. The original `qwen` ID still uses ACP. The driver waits for a matching initialize response, starts or resumes a UUID session, streams text and tools, and ends a turn on result. Unreported usage remains unknown.

While busy the adapter accepts up to 32 pending AFTER_TURN prompts and supports withdrawal. WHEN_IDLE rejects busy sessions. NOW and INTERRUPT delivery are unavailable. Abort clears pending input, requests interruption and closes the process if no result arrives within five seconds.

The CLI uses default permissions. The driver forwards can_use_tool requests to the host in default and ask modes. Explicit auto permits the individual request, unattended denies it. MCP servers are sent through initialization over stdin. Both stdio and Streamable HTTP are supported. Locked MCP, allowlists, custom providers, user configuration exclusion, system instructions, skills, images, forks, reasoning effort and structured output are unavailable.

The following check exercises Qwen Code 0.28.0 with an isolated home and a local scripted provider. It verifies real MCP receipts, resume and cancellation. The scripted provider supplies registered tool names, so autonomous discovery remains unverified.

```sh
AGENTD_TEST_NATIVE_QWEN=/absolute/path/to/qwen go test -race -count=1 -v ./internal/runtimes/qwen
```
