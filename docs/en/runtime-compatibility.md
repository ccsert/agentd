# Runtime compatibility matrix

> **Last updated**: `agentd v0.19.0`
>
> Upstream AI coding CLIs (Codex, Claude Code, Pi, OpenCode, Cursor, and ACP clients) evolve their protocols, event payloads, authentication flows, and provider flags frequently. This matrix explicitly separates **live-verified** combinations from **protocol-simulated** coverage so orchestrators can assess compatibility risks upfront.

---

## Status taxonomy

| Status | Meaning | Guidance |
| --- | --- | --- |
| **`Verified`** | Passed end-to-end tests with a real CLI binary and real model inference | Verified on the listed OS and CLI version for live sessions, workspace/tool flows, gateway routing, and failure classification |
| **`Simulated`** | Passed fake-process protocol suites and `-race` unit tests | Wire framing, handshake, concurrency races, process-group reaping, and error mapping are CI-tested, but the real CLI binary has not yet been live-verified on this OS |
| **`Experimental`** | Basic adapter implemented against moving upstream behavior | Event fields or capability negotiation may drift across CLI versions; pin and test your target CLI release before production rollout |
| **`Unsupported`** | Not supported natively by the upstream CLI or explicitly disallowed | `agentd` fails fast before launch with `FAILURE_CODE_UNSUPPORTED_OPTION` (declared in `RuntimeCapabilities.refused_options`) instead of silently ignoring options |

---

## Built-in runtime & OS matrix

| Runtime ID | Protocol family | Command | macOS | Linux | Windows | Live-verified CLI version & scope |
| --- | --- | --- | --- | --- | --- | --- |
| **`codex`** | `codex` | `codex app-server` | **`Verified`** | `Simulated` | `Simulated` | `codex-cli 0.174.0-alpha.17`: host login, Bifrost `/openai/v1/responses`, isolated worktree edits & `diff_stats`, host interactive approval, strict `output_schema`, skill receipts |
| **`claude`** | `claude` | `claude -p --output-format stream-json` | **`Verified`** | `Simulated` | `Simulated` | `Claude Code 2.1.331`: Bifrost `/anthropic/v1/messages`, real `Read` tool call, strict `output_schema`, bounded `401` fast-fail convergence, `402` budget classification |
| **`pi`** | `pi` | `pi --mode rpc` | **`Verified`** | `Simulated` | `Simulated` | `Pi 0.84.1`: Bifrost `/openai/v1/chat/completions`, two-turn `when_idle` keep-alive & idle close, env-ref zero-plaintext config, `401`/`402`/`429` classification |
| **`opencode`** | `acp` | `opencode acp` | **`Verified`** | `Simulated` | `Simulated` | `OpenCode 1.17.18`: Bifrost `/openai/v1/chat/completions`, live ACP inference, `{env:...}` zero-plaintext config |
| **`cursor`** | `cursor` | `cursor-agent -p --output-format stream-json` | `Simulated` | `Simulated` | `Simulated` | Fake-process protocol suite covers streaming output, `--resume`, lossless `NativeFrame`, and `procgroup` reaping |
| **`antigravity`** | `acp` | `agy acp` | `Simulated` | `Simulated` | `Simulated` | Shared ACP protocol test suite; effective capabilities are negotiated during ACP `initialize` |
| **`gemini`** | `acp` | `gemini --acp` | `Simulated` | `Simulated` | `Simulated` | Shared ACP protocol test suite; relies on upstream `--acp` flag and handshake capabilities |
| **`qwen`** | `acp` | `qwen --acp` | `Simulated` | `Simulated` | `Simulated` | Shared ACP protocol test suite; relies on upstream `--acp` flag and handshake capabilities |
| **`kimi`** | `acp` | `kimi acp` | `Simulated` | `Simulated` | `Simulated` | Shared ACP protocol test suite |
| **`grok`** | `acp` | `grok agent stdio` | `Simulated` | `Simulated` | `Simulated` | Shared ACP protocol test suite |
| **`dsh`** | `acp` | `dsh --profile acp` | `Simulated` | `Simulated` | `Simulated` | Read-only macOS checks cover version `0.2.2-rc.1`, ACP handshake, and configured catalog. Simulated tests cover multi-turn input, resume, cancel, and MCP. |
| **`devin`** | `acp` | `devin acp` | `Simulated` | `Simulated` | `Simulated` | Shared ACP protocol test suite |
| **`codebuddy`** | `acp` | `codebuddy acp` | `Simulated` | `Simulated` | `Simulated` | Shared ACP protocol test suite |

> **Extensions**:
> - `~/.agentd/runtimes.d/*.yaml` (declarative ACP manifests): loader and ACP transport are `Simulated`; runtime behavior depends on the external ACP CLI.
> - `~/.agentd/plugins/agentd-driver-*` (`hashicorp/go-plugin` gRPC plugins): discovery, health checks, fail-closed SHA-256 allowlist enforcement, and drain-safe reload are `Simulated` with polyglot examples; exact session capabilities come from the plugin's manifest.

---

## Native discovery and session protocols

- OpenCode uses `models --pure`, `providers list --pure`, and resolved config. Gemini uses the JSON model catalog and settings, Kimi uses `provider list`, Antigravity uses `models`, `usage`, and local preferences, and Grok uses `models` while retaining ACP model metadata.
- The OpenCode run command, Gemini and Kimi headless streams, and Grok's single-turn stream support individual tasks. Antigravity's native NDJSON accepts multiple turns. This round did not establish in-process per-turn cancellation or per-session MCP injection on that interface, so the built-in execution profiles use ACP for the persistent session, capability negotiation, and cancellation APIs.
- DeepSeek Harness headless JSON exits after one task. The ACP profile supports multiple turns, resume, and cancellation and advertises HTTP MCP. `--profile acp --dump-config` provides configured routes and the default. Model IDs preserve the ACP `["provider","model"]` value.
- A model catalog can exist independently of an account. `AUTHENTICATED` requires login or credential evidence from the CLI. Explicit unauthenticated results are preserved. A successful handshake without such evidence yields `UNKNOWN`.

## Core primitive capability matrix

Each cell reflects what the driver actually implements and advertises via `Probe` and `OpenSession`. Options marked `Unsupported` fail explicitly with `FAILURE_CODE_UNSUPPORTED_OPTION`.

| Capability | `codex` | `claude` | `pi` | `opencode` (ACP) | Other ACP presets | `cursor` |
| --- | --- | --- | --- | --- | --- | --- |
| **Session resume (`Resume`)** | `Verified` | `Verified` | `Verified` | ACP handshake | ACP handshake | `Simulated` |
| **Mid-turn steer (`NOW`)** | `Verified` | `Simulated` | `Simulated` | ACP handshake | ACP handshake | `Unsupported` |
| **Withdraw queued input** | `Simulated` | `Simulated` | `Unsupported` | `Unsupported` | `Unsupported` | `Unsupported` |
| **Session fork (`Fork`)** | `Simulated` | `Simulated` | `Unsupported` | ACP handshake | ACP handshake | `Unsupported` |
| **Native session list** | `Simulated` | `Unsupported` | `Unsupported` | ACP handshake | ACP handshake | `Unsupported` |
| **Context compaction (`Compact`)** | `Simulated` | `Simulated` | `Simulated` | `Unsupported` | `Unsupported` | `Unsupported` |
| **Image input (`InputPart`)** | `Simulated` | `Simulated` | `Simulated` | ACP handshake | ACP handshake | `Unsupported` |
| **Host interaction / approvals** | `Verified` | `Simulated` | `Unsupported` | ACP protocol | ACP protocol | `Unsupported` |
| **MCP injection (HTTP / stdio)** | `Simulated` (HTTP+stdio) | `Simulated` (HTTP+stdio, no per-server `allowed_tools`) | `Unsupported` | ACP handshake | ACP handshake | `Unsupported` |
| **Account / auth probe (`ACCOUNT`)** | `Simulated` (with optional `QuotaWindows`) | `Simulated` | `Simulated` | `Simulated` | `Simulated` | `Unsupported` (reports `NOT_PROBED`) |
| **Model catalog probe (`MODELS`)** | `Simulated` | `Simulated` | `Simulated` | `Simulated` | `Simulated` | `Unsupported` |
| **Subagent attribution tier** | `nested` | `attributed` | `opaque` | `nested` | `opaque` / `nested` (Grok) | `opaque` |
| **Exclude host config (`exclude`)** | `Unsupported` | `Simulated` | `Unsupported` | `Unsupported` | `Unsupported` | `Unsupported` |

---

## Orchestrator guide to runtime context and token limits {#runtime-context-and-token-limits}

- **Before a run**, local SDK clients call `DaemonService.ProbeRuntimes` with `level = PROBE_LEVEL_MODELS`. Remote control planes receive `HeartbeatRequest.runtimes` through `ControlPlaneService.Heartbeat` when the node profile sets `heartbeat_probe_level: models`. Read `RuntimeDescriptor.default_model`, `models[].context_window`, and `quota_windows`. Check `probed_at`, `auth_state`, and `probe_error` for freshness and availability. Account quota windows are independent scheduling signals.
- **During a run**, read `ControlEvent.usage` from `USAGE_REPORTED` records in local `SubscribeEvents` or remote `PushEvents`. Compute occupancy when both `context_used_tokens` and `context_window_tokens` are positive. Track the latest value by native session and model. Compaction and model switches can decrease occupancy. Display whichever value is available when a field is missing. Track cumulative input, output, and cache consumption separately.
- **After a run**, `GetRunResponse.usage` locally and `CompleteRunRequest.usage` remotely carry the terminal summary when available. Use the event stream for live updates. A zero model window or empty quota list means the probe did not obtain that data. The orchestrator can use its gateway catalog, keyed by the effective provider, model, and route, as a sourced fallback for context and output limits. Use upstream reports for live occupancy.

### Read-only macOS probe observations

This table records the stdio handshake observations from this audit. The usage column describes fields the driver handles. The probes sent no inference prompts.

| CLI | Pre-run probe observations | Usage during execution |
| --- | --- | --- |
| Codex | `model/list` returned models and reasoning efforts. Context and output limits were absent. `account/read` returned account identity. `account/rateLimits/read` returned `rateLimits` and `rateLimitsByLimitId`, with a `codex/primary` window in this probe. [Codex App Server](https://learn.chatgpt.com/docs/app-server) | `thread/tokenUsage/updated` can report `modelContextWindow` and `last.totalTokens`. |
| Claude Code | `initialize` returned models and account metadata. Model limits and quota windows were absent. | `result.modelUsage[model ID]` can include `contextWindow` and optional `contextUsedTokens`. Read `maxOutputTokens` from the native result frame when supplied. |
| Pi | `get_available_models` returned `contextWindow` and `maxTokens` with isolated configuration. Model availability depends on credentials and provider configuration. Quota windows were absent. | Explicit message usage fields or a best-effort refresh from `get_session_stats.contextUsage.{tokens,contextWindow}`. An empty session returned 0/272000. [Pi RPC](https://docs.pi.dev/latest/rpc-commands) |
| Grok (ACP) | `initialize._meta.modelState` returned model IDs and names. Model limits and quota windows were absent. `session/new` in the isolated directory returned an error. | The ACP driver reads `used` / `size` when the peer emits `usage_update`. The handshake did not verify Grok execution events. |
| OpenCode / Antigravity (ACP) | `initialize` returned no model limits. Isolated `session/new` returned configuration options and a model catalog respectively, with no observed model limits. | ACP `usage_update` supplies occupancy when the peer emits it. |
| Kimi / Gemini (ACP) | Kimi initialized without a model catalog or limits and returned an error for `session/new`. The Gemini probe obtained no usable initialize response. | Depends on the CLI version's ACP usage support. |

Only Pi reported pre-run output limits in this audit. The SDK currently has no common output limit field in `ModelDescriptor`.

---

## `ModelProviderConfig` & gateway governance matrix

`ModelProviderConfig` injects per-run model gateway endpoints and short-lived keys into isolated subprocess state without overwriting the host user's default login.

| Runtime | Supported `ModelWireAPI` | Secret delivery mechanism | Live governance evidence (macOS × Bifrost v2.8.0) |
| --- | --- | --- | --- |
| **`codex`** | `OPENAI_RESPONSES`, `OPENAI_CHAT` | Isolated `CODEX_HOME` + `AGENTD_CODEX_API_KEY` env var (preserves host `~/.codex` when `base_url` is unset) | `Verified`: `/openai/v1/responses` live inference, worktree edits, strict JSON schema |
| **`claude`** | `ANTHROPIC_MESSAGES` | Subprocess env vars `ANTHROPIC_BASE_URL` / `ANTHROPIC_API_KEY` / `ANTHROPIC_AUTH_TOKEN` | `Verified`: `401` fast-fail convergence to `AUTH_EXPIRED` in 0.91s, `402` → `BUDGET_EXCEEDED`, live `Read` tool call |
| **`pi`** | `OPENAI_CHAT`, `OPENAI_RESPONSES`, `ANTHROPIC_MESSAGES` | Temp `models.json` references `${AGENTD_PI_API_KEY}` and `${AGENTD_PI_HEADER_*}` (zero plaintext on disk) | `Verified`: live file audit confirmed no plaintext secrets; `401` → `AUTH_EXPIRED`, `402` → `BUDGET_EXCEEDED`, `429` → `RATE_LIMITED` |
| **`opencode`** | `OPENAI_CHAT`, `OPENAI_RESPONSES`, `ANTHROPIC_MESSAGES` | Temp `opencode.json` references `{env:AGENTD_OPENCODE_API_KEY}` and `{env:AGENTD_OPENCODE_HEADER_*}` (zero plaintext on disk) | `Verified`: live file audit confirmed no plaintext secrets; live ACP inference succeeded |
| **Other ACP presets** | `OPENAI_CHAT`, `ANTHROPIC_MESSAGES` (no custom headers / `OPENAI_RESPONSES`) | Standard subprocess env vars (`OPENAI_*` / `ANTHROPIC_*`) | `Simulated` |
| **`cursor`** | Subprocess env passthrough | Subprocess env vars | `Simulated` |

> For cached-token accounting semantics across CLIs and gateway billing reconciliation on cancelled streams, see [Operations and hardening](operations.md).

---

## Promotion checklist (`Simulated` → `Verified`)

A Runtime × OS pair is promoted to `Verified` only after passing all six checks against a real CLI binary (with the tested CLI version recorded):

1. **Honest probing**: `agentd runtime list --level account` reports accurate version, capabilities, and `RuntimeAuthState`.
2. **Live execution & keep-alive**: First turn, follow-up or `--complete-if-idle` close, and lossless `RecordEnvelope` replay succeed.
3. **Workspace isolation**: Isolated `git_worktree` run executes real file inspection or edits and captures redacted `diff_stats` without polluting the source checkout.
4. **Zero-plaintext provider isolation**: Live `ModelProviderConfig` run writes no plaintext `api_key` or sensitive headers to disk and leaves host CLI auth untouched.
5. **Governance failure mapping**: Real invalid/revoked key (`401` → `AUTH_EXPIRED`), exhausted budget (`402` → `BUDGET_EXCEEDED`), and rate limit (`429` → `RATE_LIMITED`) converge cleanly with accurate `retryable` flags.
6. **Process-tree cleanup**: Cancel or close confirms descendant process reaping (`CLEANUP_STATE_CONFIRMED`).

---

## Related documentation

- [Runtime drivers and extensions](driver-spec.md)
- [Operations and hardening](operations.md)
- [Roadmap & non-goals](ROADMAP.md)

## v0.19.0 warm sessions and approval

| Driver | Warm reuse | `auto_safe` |
| --- | --- | --- |
| Codex app-server | Supported. An isolated macOS profile running Codex CLI 0.175.0 reused the process and native handle across two Runs. The process restarted after the idle TTL. | Automatically accepts form-free elicitation only from locked servers without per-tool restrictions. Other requests follow the host or unattended policy. |
| Claude stream-json | Supported. The driver's `result` frame ends the turn. | Matches a locked server using the structured `can_use_tool.tool_name` field with `mcp__<server>__<tool>`. |
| ACP | Supported. The SDK drains notifications that precede the prompt response before the turn ends. | Requires a structured locked MCP name and `read`, `search`, or `fetch` kind in the root session. Only `allow_once` is selected automatically. |
| Pi, Cursor and external drivers | Cold startup. | Pi and Cursor reject this mode. Check external driver capability declarations. |

In isolated local ACP handshakes, Antigravity `agy 1.5.27`, OpenCode `1.17.18` and DSH `0.2.2-rc.1` completed `initialize` and `session/new`. Antigravity advertised `compact` and returned an ordinary `end_turn` for `/compact`. OpenCode advertised no compaction command. DSH sent no command update during observation. ACP v1 compaction notifications report compaction activity. The driver keeps `supports_compact=false`. [ACP Prompt Turn](https://agentclientprotocol.com/protocol/v1/prompt-turn#session-compaction) [ACP Slash Commands](https://agentclientprotocol.com/protocol/v1/slash-commands)

## Support tiers and probe scope

**Tier-1** covers Codex, Claude, Pi, and OpenCode. **Tier-2** covers the remaining ACP runtimes and Cursor. The tiers indicate maintenance and validation priority. The matrix records actual validation by platform.

`ProbeRuntimes` provides best-effort snapshots of local installation, login, and upstream native model catalogs. Use an external model or MCP gateway for shared rate limits, routing, logs, and `allowed_models`.
