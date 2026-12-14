# Cursor SDK local bridge

Use this opt-in process to expose a host-provided Cursor SDK to agentd over ACP. It does not replace the built-in `cursor` print driver or install anything in the daemon. Node 22.13+ with SQLite support and permission to use `@cursor/sdk` are required.

From this directory install the locked ACP dependency, then install the SDK separately under its own license.

```sh
npm ci --ignore-scripts
npm install --ignore-scripts --no-save --package-lock=false @cursor/sdk@1.5.3
node main.mjs --version
npm test
mkdir -p ~/.agentd/runtimes.d
cp ../runtimes.d/cursor-sdk.yaml ~/.agentd/runtimes.d/
```

Set `spec.executable` in the copied file to the absolute path of this executable `main.mjs` on Unix, or use `node` with the absolute script path as its only argument and the script path plus `--version` as `versionArgs`. Restart the daemon. Configure the SDK on the host. Do not store keys in YAML. The manifest allows forwarding `CURSOR_API_KEY` in addition to the base environment.

Each process owns one local session. Resume looks up the stored ID under the same working directory and reapplies the read-only tool list. Only text, read, glob, grep and ls are available. There is no host tool-approval callback in this integration. MCP, shell, writes, subagents, custom models and images are unavailable. Use an isolated workspace for sensitive files. A tool list alone does not isolate the filesystem.

The bridge forwards assistant text and tool states. It reports usage only when the SDK returns session totals. Steering requires an explicit delivery acknowledgement. A missing steering method disables the capability for the session. Cancellation also covers an in-flight send.

`npm test` uses the official ACP client and a simulated provider. To verify creation, cleanup and cold resume without a model call, run the following from the repository root after the separate SDK installation.

```sh
AGENTD_TEST_CURSOR_SDK="$PWD/examples/cursor-sdk/main.mjs" bash scripts/run-required-tests.sh TestCursorSDKLocalLifecycle -race ./internal/runtimes/acp
```
