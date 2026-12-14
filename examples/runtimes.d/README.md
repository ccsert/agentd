# Register ACP runtimes with agentd

Install the CLI you want and follow its upstream sign-in or provider setup instructions under the OS account that runs agentd. Put its executable on the daemon's `PATH`, or set `spec.executable` to its absolute path. Keep credentials in the CLI's own configuration or credential store.

From the repository root, copy the desired manifest into `~/.agentd/runtimes.d/`. For example, to register Qwen Code, run

```bash
mkdir -p ~/.agentd/runtimes.d
cp examples/runtimes.d/qwen-code.yaml ~/.agentd/runtimes.d/
```

Run `agentd runtime list --level local` to check the executable and version. Start or restart the daemon to load the manifest for runs. Use `agentd runtime list --level account --json` to inspect the ACP handshake result, or `agentd runtime list --level models --json` to also read any model catalog the agent advertises in its initialization response. Some agents only report models after session creation, so their catalog can be empty at this probe level.

| Manifest | Launch command | Upstream reference |
| --- | --- | --- |
| [qwen-code.yaml](qwen-code.yaml) | `qwen --acp` | [Qwen Code upstream](https://github.com/QwenLM/qwen-code/blob/main/docs/developers/daemon/01-architecture.md) |
| [cursor-agent.yaml](cursor-agent.yaml) | `cursor-agent acp` | [Cursor ACP](https://cursor.com/docs/cli/acp) |
| [copilot-cli.yaml](copilot-cli.yaml) | `copilot --acp` | [Copilot CLI command reference](https://docs.github.com/en/copilot/reference/copilot-cli-reference/cli-command-reference) |
| [kiro-cli.yaml](kiro-cli.yaml) | `kiro-cli acp` | [Kiro ACP](https://kiro.dev/docs/cli/acp/) |
| [hermes.yaml](hermes.yaml) | `hermes acp` | [Hermes ACP command and prerequisites](https://hermes-agent.nousresearch.com/docs/reference/cli-commands#hermes-acp) |
| [cursor-sdk.yaml](cursor-sdk.yaml) | `agentd-cursor-sdk` | [Install the SDK bridge](../cursor-sdk/README.md) |
| [bub.yaml](bub.yaml) | `bub acp` | [Community entry](https://github.com/botiverse/oar/blob/v0.153.0/docs/runtimes/bub.md) |
| [dim.yaml](dim.yaml) | `dima acp` | [Community entry](https://github.com/botiverse/oar/blob/v0.153.0/docs/runtimes/dim.md) |
| [fx.yaml](fx.yaml) | `fx acp` | [Community entry](https://github.com/botiverse/oar/blob/v0.153.0/docs/runtimes/fx.md) |
| [minimax-code.yaml](minimax-code.yaml) | `mcode acp` | [Community entry](https://github.com/botiverse/oar/blob/v0.153.0/docs/runtimes/minimax-code.md) |
| [vibe.yaml](vibe.yaml) | `vibe-acp` | [Community entry](https://github.com/botiverse/oar/blob/v0.153.0/docs/runtimes/vibe.md) |
| [oi.yaml](oi.yaml) | `oi rpc` | [Community entry](https://github.com/botiverse/oar/blob/v0.153.0/docs/runtimes/oi.md) |

If your Cursor installation exposes the CLI as `agent`, set `spec.executable` to `agent`. To select Kiro's V3 engine explicitly on a compatible installation, use `args: ["acp", "--agent-engine=v3"]`.

To mount another stdio ACP runtime, copy a template and give `metadata.id` a unique value. Set its executable and argument list, and keep `spec.protocolFamily: acp`. Each argument occupies its own YAML list entry. See the [driver specification](../../docs/driver-spec.md) for the manifest format.

The six community entries are launch templates. Verify the executable, login, and handshake locally. Bub requires its ACP server plugin. The Cursor SDK bridge is separate from the Cursor CLI.
