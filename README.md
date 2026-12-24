<p align="center">
  <img src="docs/assets/brand/agentd-mark.png" width="108" height="108" alt="agentd logo">
</p>

<h1 align="center">agentd</h1>

<p align="center"><strong>Run agent CLIs through one API. Follow and replay every run.</strong></p>

<p align="center">
  <a href="https://github.com/ccsert/agentd/actions/workflows/ci.yml"><img src="https://github.com/ccsert/agentd/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI on main"></a>
  <a href="https://github.com/ccsert/agentd/releases/latest"><img src="https://img.shields.io/github/v/release/ccsert/agentd?label=release" alt="Latest release"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache%202.0-blue" alt="Apache-2.0 license"></a>
</p>

<p align="center">
  <a href="https://ccsert.github.io/agentd/en/">Documentation</a> ·
  <a href="https://github.com/ccsert/agentd/releases/latest">Download</a> ·
  <a href="docs/en/runtime-compatibility.md">Compatibility</a> ·
  <a href="README.zh-CN.md">简体中文</a>
</p>

`agentd` is a pure-Go daemon and CLI for running coding agents on a workstation or compute host. It starts installed agent CLIs such as Codex, Claude Code, Pi, and OpenCode, manages their workspaces and sessions, and exposes a shared Protobuf API to local applications and remote control planes. The installed CLI connects to its model provider using its own account or the configuration supplied for the run.

## Quickstart

1. [Download the latest release](https://github.com/ccsert/agentd/releases/latest) for macOS, Linux, or Windows. Verify the archive against `checksums.txt`, then put `agentd` on your `PATH`. [Installation and source builds](docs/en/getting-started.md#1-install-agentd)
2. Install and authenticate the agent CLI you plan to use. Run `agentd init --mode local` or [configure a local Profile](docs/en/getting-started.md#2-configure-a-profile-and-start-the-daemon) with an allowed workspace root, then start the daemon in one terminal.

   ```bash
   agentd daemon run --local
   ```

3. In another terminal, open a Git repository under the allowed root. List the runtimes installed on your machine, then run a task. This example uses Codex and creates a separate Git worktree.

   ```bash
   agentd runtime list --level local
   agentd run --runtime codex --local-worktree --workdir "$PWD" \
     --close-after-turn "Summarize this repository's structure."
   ```

Use `agentd watch <run_id> --follow=false` to replay the recorded events, `agentd chat --runtime codex --workdir "$PWD"` to start an interactive session, `agentd diag` / `agentd run inspect <run_id>` for redacted diagnostics, or `agentd runtime inventory codex --workdir "$PWD"` to inspect native skills, commands, MCP servers, and tools. See the [full quickstart](docs/en/getting-started.md) for configuration, worktree cleanup, and troubleshooting.

## What you can build with agentd

| Use case | What agentd provides |
| --- | --- |
| Run agents locally | A daemon and CLI in one static binary, with local authentication, dynamic workspace grants for desktop hosts (`--workspace-grants`), idle resident session capacity release, and pre-warmed local sessions. |
| Run tasks in parallel | Local directories, ephemeral per-Run workspaces, Git linked and Shadow Git worktrees, and hardened non-root Docker in-container sandboxes (`runc` / `runsc` / `kata`, `extra_mounts`, scoped cold resume). Inspect diffs, check merges, apply verified local/shadow merges, and verify remote branch pushes (`workspace-push`). |
| Record and recover runs | A sequenced event stream backed by SQLite WAL, with mandatory credential redaction, cursor-based replay, interaction projection, `command_ack_outbox`, terminal anti-fencing guards, and structured recovery handoffs. |
| Connect a control plane | Outbound full tunnels, local-first hybrid sync, or opt-in lightweight `--heartbeat-only` mode, plus the embeddable `sdk/go/cpkit` polling control-plane kit. |
| Extend the execution host | YAML registration for ACP runtimes and out-of-process gRPC plugins for drivers, workspaces, and lifecycle hooks with staged drain-safe reloads. |

## Runtime compatibility

The 12 built-in protocol families (20 built-in Runtime IDs) are **Codex app-server**, **Claude stream-json**, **Pi RPC**, **Cursor stream-json**, **DSH SDK**, **Kimi KAP**, **Qwen SDK**, **Bottega serve**, **Factory Droid**, **Muse MSP**, **Qoder daemon v2**, and **ACP**. ACP presets include OpenCode, Antigravity, Gemini CLI, Qwen Code, Kimi, Grok, DeepSeek Harness, Devin, and CodeBuddy.

Select `dsh-native`, `kimi-native` or `qwen-native` explicitly. The original ACP IDs remain available. Cursor supports print mode and an optional [external SDK adapter](examples/cursor-sdk/README.md). The [compatibility matrix](docs/en/runtime-compatibility.md) distinguishes protocol tests, real CLI loopback and live inference.

## SDKs and integration

Go, TypeScript, and Java SDKs share the [`agentd.v1` Protobuf contract](proto/agentd/v1) (**5 services / 78 RPCs**). The daemon serves Connect, gRPC, and gRPC-Web.

| Integration | Start here |
| --- | --- |
| Go | [High-level session SDK (`session`)](sdk/go/session) · [Local session SDK (`local`)](sdk/go/local/README.md) · [Minimal chat client](examples/go-local-chat/main.go) · [Polling control-plane kit (`cpkit`)](sdk/go/cpkit/README.md) · [Responses adapter (`responsebridge`)](sdk/go/responsebridge) · [Generated RPC types](sdk/go/agentd/v1) · [Minimal control plane example](examples/minimal-control-plane/README.md) |
| TypeScript | [TypeScript SDK (`@agentd/sdk`)](sdk/ts) (includes `runTurn`, `createSession`, `observeRun`, `diagnoseRun`, `SessionTree`) · [Direct client example](examples/ts-direct-client/README.md) |
| Java 17+ | [Java SDK](sdk/java) (includes `AgentSession`) · [Direct client example](examples/java-direct-client/README.md) |
| Plugins | [Plugin examples](examples/plugins/README.md) · [Secret Vault hook](cmd/agentd-hook-secret-vault/README.md) |

[SDK guide](docs/en/sdk-guide.md) · [Integration and machine enrollment](docs/en/integration-modes.md) · [Generated RPC reference](https://ccsert.github.io/agentd/en/protocol-reference)

## Project resources

- **Operate** · [CLI](docs/en/cli-reference.md), [Profile configuration](docs/en/configuration.md), [container sandboxes](docs/en/sandbox-execution.md) ([reference Dockerfile](examples/sandbox-image/Dockerfile)), [operations and hardening](docs/en/operations.md).
- **Understand** · [Architecture](docs/en/architecture.md), [protocol](docs/en/protocol-v1.md), [driver and extension spec](docs/en/driver-spec.md).
- **Follow development** · [Releases](https://github.com/ccsert/agentd/releases), [changelog](CHANGELOG.md), [roadmap and non-goals](docs/ROADMAP.md).
- **Contribute** · [Contribution guide](CONTRIBUTING.md), [file an issue](https://github.com/ccsert/agentd/issues/new/choose), [private security reporting](SECURITY.md), [code of conduct](CODE_OF_CONDUCT.md).

## License

[Apache License 2.0](LICENSE) · [NOTICE](NOTICE)
