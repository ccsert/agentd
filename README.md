# agentd

**Open, vendor-neutral, pure-Go single-binary AI Agent execution daemon, CLI, and multi-language SDK.**

English | [简体中文](README.zh-CN.md) | [Docs (中文)](https://ccsert.github.io/agentd/) | [Docs (EN)](https://ccsert.github.io/agentd/en/)

`agentd` turns coding and conversational agent CLIs installed on a developer workstation or shared compute host (Codex, Claude Code, Pi, Cursor, OpenCode, Gemini CLI, Qwen Code, and any ACP-compatible CLI) into a durable, observable, multi-language execution plane driven by an open Protobuf contract (`agentd.v1`).

## Why agentd

- **Pure-Go static single binary (`CGO_ENABLED=0`, zero Node.js/Python runtime required)**: Cross-compiles cleanly to `darwin/{arm64,amd64}`, `linux/{arm64,amd64}`, and `windows/amd64`, with built-in OS service management (`launchd` / `systemd` / Windows Service).
- **5 built-in protocol families (12 runtimes) + zero-code & polyglot extensions**:
  - Built-in Clean-Room drivers for `codex`, `claude`, `pi`, `cursor`, and universal `acp` (powered by Apache-2.0 `acp-go-sdk`, covering OpenCode, Antigravity, Gemini CLI, Qwen Code, Kimi, Grok, DeepSeek Harness, Devin, and CodeBuddy).
  - Zero-code declarative onboarding for any ACP-compatible CLI via `~/.agentd/runtimes.d/*.yaml`, and lightweight ProtoJSON stdio hooks via `~/.agentd/hooks.d/*.yaml`.
  - Out-of-process polyglot plugins over `hashicorp/go-plugin` (gRPC) in Go, TypeScript, Python, or Rust for custom drivers (`agentd-driver-*`), sandboxes (`agentd-workspace-*`), and lifecycle hooks (`agentd-hook-*`), guarded by fail-closed SHA-256 allowlists.
- **Lossless single-stream durability & distributed reliability**:
  - Lossless `RecordEnvelope` stream (control, semantic, and raw native frames sharing a monotonic `(stream_id, seq)`), honest capability probing, subagent attribution (`agent_path`), and explicit delivery primitives (`now` / `after_turn` / `when_idle` / `interrupt`).
  - Pure-Go `modernc.org/sqlite` (WAL mode) for local event persistence, disconnect cursor resumption, terminal outbox retries, idempotent commands, lease fencing (`lease_epoch`), stall watchdogs, and structured crash recovery handoff (`RecoveryHandoff`).
- **Open Protobuf contract & first-class Go / TypeScript / Java SDKs**:
  - `proto/agentd/v1` + Buf v2 is the single source of truth, verified across all 3 languages by 36 shared golden wire fixtures.
  - Single-port `connect-go` server natively speaks **Connect (HTTP/1.1 + HTTP/2)**, standard **gRPC**, and **gRPC-Web**.
- **Flexible topologies, pluggable workspaces & built-in secret hygiene**:
  - **Local-only**: Unix Domain Socket / Windows Named Pipe / Loopback TCP + per-profile high-entropy Bearer token.
  - **Outbound tunnel**: Agent host connects outbound to any control plane with zero inbound ports exposed.
  - **Local-first hybrid**: Local orchestrators talk directly to `agentd` with zero network latency while `agentd` asynchronously syncs redacted streams and pulls policy/capability bundles.
  - Built-in `localdir`, `gitworktree` (including non-Git shadow worktrees, 3-way `merge-tree` checks, and portable `.tar.gz` snapshots), and `docker` workspaces; optional OpenTelemetry (OTLP/HTTP); and a reusable Profile Secret Vault with named placeholder redaction (`{{agentd:secret:<name>}}`).

## Quick Start

### 1. Install

- **GitHub Releases**: Download the prebuilt static archive (`darwin`, `linux`, `windows`) and verify `checksums.txt` from the Releases page.
- **Build from source** (requires Go 1.26+):

```bash
make build
./bin/agentd version
```

`make build` produces `bin/agentd`, `bin/agentd-hook-secret-vault` (official Secret Vault Hook plugin), and `bin/minimal-control-plane` (reference control plane).

### 2. Start a local daemon & run your first task

```bash
# Terminal 1: start a local-only daemon (local_auth is enabled by default)
agentd daemon run --local
```

```bash
# Terminal 2: check environment health and installed runtimes
agentd doctor
agentd runtime list --level local

# Run a task in an allowed directory
agentd run --runtime codex --workdir "$PWD" "Summarize the repository structure."

# Or start an interactive multi-turn terminal session
agentd chat --runtime codex --workdir "$PWD"
```

See [docs/getting-started.md](docs/getting-started.md) for a step-by-step walkthrough covering Multi-Profile isolation, Git Worktree parallelism, custom model gateways, Skills/MCP injection, and OS background services.

## Supported Runtimes

| Protocol Family | Transport | Built-in Runtimes | Highlights |
|---|---|---|---|
| **`acp`** | Agent Client Protocol (JSON-RPC 2.0 stdio via `acp-go-sdk`) | `opencode`, `antigravity`, `gemini`, `qwen`, `kimi`, `grok`, `devin`, `codebuddy` + any `~/.agentd/runtimes.d/*.yaml` | Account/model probing, `session/fork`, `session/list`, multimodal `InputPart`, vendor metadata preservation |
| **`codex`** | Codex `app-server` JSON-RPC 2.0 stdio | `codex` | `thread/start`, `thread/resume`, `thread/fork`, `thread/list`, `turn/steer`, `compact`, `nested` subagent attribution |
| **`claude`** | Claude Code bidirectional `stream-json` | `claude` | `--resume`, `--fork-session`, `steer`, `compact`, permission callbacks, `attributed` subagent attribution |
| **`pi`** | Pi Coding Agent `--mode rpc` | `pi` | Persistent multi-turn sessions, `steer`, `follow_up`, `abort`, `compact`, native `--skill` support |
| **`cursor`** | Cursor Agent CLI `stream-json` | `cursor` | `--resume`, `--model`, incremental text/tool streaming, lossless `NativeFrame` |
| **External Plugin** | `hashicorp/go-plugin` over local gRPC | Any `agentd-driver-*` binary (Go / TS / Python / Rust) | SHA-256 allowlist, health checks, drain-safe hot reload, isolated crash domain |

## Multi-Language SDKs & Examples

| Target | Package / Directory | Transport | Example |
|---|---|---|---|
| **Go** | `sdk/go/agentd/v1` (`connect-go`) | Connect (HTTP/1.1 & HTTP/2), gRPC | [`examples/minimal-control-plane`](examples/minimal-control-plane/README.md) |
| **TypeScript** | `sdk/ts` (`@agentd/sdk`) | `@connectrpc/connect` + `@bufbuild/protobuf` | [`examples/ts-direct-client`](examples/ts-direct-client/README.md) |
| **Java 17+** | `sdk/java` (`dev.agentd:agentd-sdk-java`) | `grpc-java` (HTTP/2) | [`examples/java-direct-client`](examples/java-direct-client/README.md) |
| **Plugins** | `proto/agentd/v1/*_plugin.proto` | `hashicorp/go-plugin` (gRPC) | [`examples/plugins`](examples/plugins/README.md) · [`cmd/agentd-hook-secret-vault`](cmd/agentd-hook-secret-vault/README.md) |

## Documentation

Read the [English documentation site](https://ccsert.github.io/agentd/en/) or browse the [English guides in this repository](docs/en/index.md).

### Getting Started & Reference
- [Getting Started Guide](docs/en/getting-started.md) — installation, local daemon setup, first runs, worktrees, model providers, Skills & MCP
- [CLI Reference](docs/en/cli-reference.md) — complete guide to all `agentd` commands and flags
- [Configuration Reference](docs/en/configuration.md) — `config.yaml` schema, defaults, `AGENTD_*` environment overrides, and templates
- [Multi-Language SDK Guide](docs/en/sdk-guide.md) — Go, TypeScript, and Java direct clients & control-plane integration
- [Integration Modes & Onboarding Guide (Chinese)](docs/integration-modes.md) — four integration patterns, one-click `EnrollMachine` / `agentd connect` enrollment, and hybrid sync playbooks
- [Operations & Hardening Manual](docs/en/operations.md) — Multi-Profile deployment, hybrid sync, OS services, GC/backups, snapshots, secret vault, and pre-1.0 releases

### Specifications & Engineering
- [System Architecture](docs/en/architecture.md) — micro-kernel layering, topologies, SQLite WAL state machine, and security boundaries
- [Protocol v1 Specification (`agentd.v1`)](docs/en/protocol-v1.md) — `ControlPlaneService`, `DaemonService`, plugin SPIs, `RecordEnvelope`, and error taxonomy
- [Runtime Driver & Extension Spec](docs/en/driver-spec.md) — 5 protocol families, declarative YAML manifests, and polyglot plugin SPIs
- [Protobuf RPC Reference](https://ccsert.github.io/agentd/en/protocol-reference) — generated method and streaming index with raw contract downloads
- [Roadmap & Non-Goals (Chinese)](docs/ROADMAP.md) — `v0.1` -> `v1.0` milestones and explicit architectural boundaries
- [Engineering Conventions (Chinese)](docs/CONVENTIONS.md) & [AGENTS.md](AGENTS.md) — framework whitelist, micro-kernel guardrails (`internal/archtest`), and extension playbooks
- [Changelog](CHANGELOG.md) — version history from `v0.1.0` to `v0.18.1`

## Development & Contributing

```bash
make generate       # Regenerate Go / Java / TS SDKs and SQLite sqlc layer from proto/ & db/
make version-check  # Verify VERSION (< 1.0.0 locked) matches Go / TS / Java manifests
make check-drift    # Zero contract drift check
make test           # Go (-race) unit & archtest + TS SDK typecheck/tests + Java 17 Maven tests
make verify         # Full gate (lint-proto + version-check + check-drift + test)
make build          # Build static CGO_ENABLED=0 binaries in bin/
```

Contributions are welcome! See [CONTRIBUTING.md](CONTRIBUTING.md), [SECURITY.md](SECURITY.md), and [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md).

## License

Licensed under the [Apache License, Version 2.0](LICENSE). See [NOTICE](NOTICE) for architectural acknowledgements.
