# Muse Code sessions

Select `muse` for a dedicated `muse serve` process using [MSP](https://github.com/meta-models/muse-code-sdk) JSON-RPC over stdio. Installation discovery performs no inference. The adapter retains native sandbox and workspace trust checks. It does not change account or data sharing settings. Review your provider's data usage policy before use.

Start, resume and fork validate the workspace, session identity and permission mode. Default and unattended use denyUnmatched. Text prompts run one at a time. A matching turn/completed ends the native turn. Cancellation uses turn/interrupt. Mutations carry UUIDv7 command IDs. Process failure, invalid frames and event overflow terminate the session.

Custom providers, effort, skills, system instructions, images, structured output, queues and user configuration exclusion are unavailable.

Use an isolated local echo provider with the official CLI by running `AGENTD_TEST_MUSE=/absolute/path/to/muse go test -race -count=1 -v ./internal/runtimes/muse`.

New and resumed sessions accept stdio and Streamable HTTP MCP after sessionMcp negotiation and required server admission. Fork overrides, locked servers and tool allowlists are unavailable. Successful root turns expose their native ID as a fork anchor. Steering requires acknowledgement for the active turn.

The official 1.4.28 echo provider passed creation, cold resume, a first-turn fork and cleanup. This build rejected explicit MCP admission. Probes therefore withhold MCP support. Only an actual admission list enables that capability. Steering, interruption and MCP admission were tested with protocol fixtures.
