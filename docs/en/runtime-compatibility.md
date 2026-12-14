# Runtime compatibility matrix

Applies to `agentd 0.22.0-dev`. Live evidence is recorded by CLI version and test scope. Driver implementation reflects the current source and automated tests. ACP session capabilities depend on the handshake with the running process.

## Local verification levels

| Level | Evidence |
| --- | --- |
| **Live E2E Verified** | A real CLI completed real model inference. The matrix identifies the version used for inference. |
| **Handshake & Read-Only Verified** | A real CLI completed handshake, probe, or session checks. Execution paths tested against simulated local model responses are marked separately. |
| **Unverified locally** | The CLI was absent locally. Driver automation covers the adapter. Actual CLI behavior remains unverified. |

The live tests ran on macOS. Driver regression coverage includes simulated protocol tests on Linux and Windows. This matrix records no live CLI inference on those platforms.

## Built-in runtimes

| Runtime ID | Tested upstream CLI version | Protocol and launch command | Implemented driver capabilities | Driver gap or upstream constraint | Verification level |
| --- | --- | --- | --- | --- | --- |
| `codex` | `0.175.0`, live inference baseline `0.174.0-alpha.17` | Native CLI · `codex app-server` | Native and managed sessions retain their respective storage views across startup, paginated listing after restart, resume, and fork. Host approval confirms `approvalsReviewer=user`, and automatic MCP elicitation approval requires verified registration provenance. | Upstream `0.175.0` rejects `wire_api="chat"`. The driver accepts `OPENAI_RESPONSES` for injected model providers. This app-server version offers no startup mode that disables all user configuration while preserving the same session storage view, so the driver rejects `exclude`. | **Live E2E Verified** (inference baseline). `0.175.0` also passed native and managed session, approval routing, and provider startup checks. |
| `claude` | `2.1.332`, live inference baseline `2.1.331` | Native CLI · `claude -p --output-format stream-json` | Enforces per-server MCP tool allowlists and supports `exclude`. Before the first turn, verifies effective `permissions.ask` with `get_settings` and checks MCP registration with `mcp_status`. Probes API-key-only accounts and reads the applied model's context window. | Allowlists require `user_configuration_mode=exclude` and unambiguous server and tool names. The current agentd driver does not implement `ListSessions`. | **Live E2E Verified** (inference baseline). `2.1.332` also passed local loopback MCP allowlist and read-only probe checks. |
| `pi` | `1.9.0`, live inference baseline `0.84.1` | Native CLI · `pi --mode rpc` | The embedded `managed.ts` extension implements four approval modes and host questions. Supports stdio and Streamable HTTP MCP with per-server `allowed_tools` for direct calls and codemode. Supports `exclude`, native `--fork`, `ListSessions`, and offline `auth check`. | The driver has no per-input withdrawal implementation. MCP projection covers stdio and Streamable HTTP. Managed safety policies reject explicit `include`. `auth check` reporting `ready` confirms local credential availability only. | **Live E2E Verified** (inference baseline). `1.9.0` passed loopback tests with real CLI and MCP processes and simulated model responses, consuming zero inference quota. |
| `opencode` | `2.5.1`, live inference baseline `1.17.18` | ACP · `opencode acp` | Multi-turn ACP, queued input withdrawal, and handshake negotiation. Uses V2 model catalog, connection status and per-Run provider configuration, with V1 fallback. | ACP driver boundaries apply. `2.5.1` passed V2 provider projection and session creation without a prompt. | **Live E2E Verified** (inference baseline). `2.5.1` also passed read-only handshake, probe, and session checks. |
| `antigravity` | `1.5.27` / `1.5.28` | ACP · `agy acp` | Native catalog and quota probes. `ListSessions` filters upstream results by the requested `cwd`. | ACP driver boundaries apply. The observed handshake did not advertise steering, and the preset omits a static `SupportsSteer` claim. | **Handshake & Read-Only Verified** |
| `kimi` | `0.39.1` | ACP · `kimi acp` | Discovers models and local credential configuration with `provider list`, supplemented by the ACP handshake. | ACP driver boundaries apply. Service authentication can remain `UNKNOWN` with local credentials configured. | **Handshake & Read-Only Verified** |
| `grok` | `1.0.106` | ACP · `grok agent stdio` | Discovers the catalog with `models` and retains ACP model metadata. | ACP driver boundaries apply. Local credential evidence is reported alongside service authentication `UNKNOWN`. The observed handshake did not advertise steering, and the preset omits a static `SupportsSteer` claim. | **Handshake & Read-Only Verified** |
| `dsh` | `0.2.2-rc.1` | ACP · `dsh --profile acp` | Discovers models and the default route through `--profile acp --dump-config`, preserving ACP model IDs of the form `["provider","model"]`. | ACP driver boundaries apply. Configured models, routes, and credentials are local evidence. Without an explicit authentication result, authentication remains `UNKNOWN`. | **Handshake & Read-Only Verified** |
| `gemini` | `0.71.1` | ACP · `gemini --acp` | Supports resume. When the handshake advertises `session/load` and ACP `session/list` is absent, read-only `gemini --list-sessions` supplies full UUIDs for resume. | ACP driver boundaries apply. Listing is scoped to the working directory, defaulting to the daemon working directory. The fallback blocks inference for summaries with an empty replay file. | **Handshake & Read-Only Verified** |
| `cursor` | Absent locally | Native CLI · `cursor-agent -p --output-format stream-json --stream-partial-output` | The print driver supports `--resume`, `--model`, text and tool events, and process-tree cleanup. | This ID uses a print-mode driver with one subprocess per turn. Interactive approval, MCP injection, fork, and listing are not integrated. | **Unverified locally** |
| `qwen` | Absent locally | ACP · `qwen --acp` | Built-in preset with the generic ACP projection. | ACP driver boundaries apply. Actual capabilities await handshake verification. | **Unverified locally** |
| `devin` | Absent locally | ACP · `devin acp` | Built-in preset with the generic ACP projection. | ACP driver boundaries apply. Actual capabilities await handshake verification. | **Unverified locally** |
| `codebuddy` | Absent locally | ACP · `codebuddy --acp` | Built-in preset with the generic ACP projection. | ACP driver boundaries apply. Actual capabilities await handshake verification. | **Unverified locally** |

Of the six ACP CLIs installed locally, OpenCode has a real inference acceptance record. The other five completed handshake, probe, or session regression checks with zero inference quota consumed. Full inference acceptance is pending.

## Dedicated process protocols

The development branch includes 12 Go families and 20 built-in IDs representing 17 products. DSH, Kimi and Qwen each have two IDs. External manifests do not change these counts.

| ID | Version | Real process checks | Limits |
| --- | --- | --- | --- |
| [`bottega`](bottega.md) | 0.3.0 | Local Messages provider observed steering and resumed history. Usage, cancellation and cleanup checked. | Explicit auto, chat app and Messages provider required. No MCP or fork. |
| [`droid`](droid.md) | 1.33.0 | Local provider tested permissions, resume and cancellation. | Simulated tool and approval events. No MCP, steering or fork. |
| [`muse`](muse.md) | 1.4.28 | Official echo provider tested resume, anchored fork and approval readback. | This version rejected MCP admission. Steering, cancellation and MCP use protocol fixtures. |
| [`qoder`](qoder.md) | 1.1.111 | Signed-out daemon handshake, opening and login refusal before any prompt. | Simulated text, approval, resume and cancellation. No legacy worker. |

Set `AGENTD_TEST_BOTTEGA`, `AGENTD_TEST_DROID`, `AGENTD_TEST_MUSE` and `AGENTD_TEST_QODER` to their executable paths and run `make test-protocol-loopback`. Missing or skipped tests fail. None of these checks validates live model inference.

## Additional protocol tests

The three built-ins below used real CLIs with simulated providers on macOS. The optional Cursor bridge used the host SDK without inference. The original ACP and Cursor print paths remain unchanged.

| ID | Version | Verified | Limits |
| --- | --- | --- | --- |
| [`dsh-native`](dsh.md) | 0.2.2-rc.1 | Child tools, attribution, usage, cold resume and cleanup | Read-only preset. Use ACP for MCP. |
| [`qwen-native`](qwen.md) | 0.28.0 | Four HTTP and stdio MCP calls, host approvals, receipts, resume and cancellation | Scripted tool selection. No locked servers or allowlists. |
| [`kimi-native`](kimi.md) | 2.10.0 | KAP handshake, model and permission readback, text and cleanup | Explicit auto approval and OpenAI Chat configuration required. No resume or MCP. |
| `cursor-sdk` | 1.5.3 | Create, close and resume across processes. Simulated streaming, steering and cancellation. | External read-only bridge. No MCP. |

Set `AGENTD_TEST_DSH_EXECUTABLE`, `AGENTD_TEST_KIMI_NATIVE`, `AGENTD_TEST_NATIVE_QWEN` and `AGENTD_TEST_CURSOR_SDK` to the respective executable paths. Install the bridge dependencies in examples/cursor-sdk. Run `make test-sdk-loopback`. Missing or skipped tests fail this target. The six community manifests have only been checked for configuration and launch arguments.

## Driver primitives

| Capability | Codex | Claude | Pi | ACP | Cursor print |
| --- | --- | --- | --- | --- | --- |
| Resume | Implemented | Implemented | Implemented | Handshake advertises `session/resume` or `session/load` | Implemented |
| `NOW` steering | Implemented | Implemented | Implemented | Requires steering advertisement in the handshake | Not integrated |
| Withdrawal | Queued input | Queued input | Not implemented | Input still queued in agentd before dispatch to the CLI | Not implemented |
| Fork | `thread/fork` | `--fork-session` | `--fork` | Requires advertised `session/fork` | Not integrated |
| Session listing | `thread/list` | Not implemented | Paged persistent session directory | `session/list` or Gemini native command fallback | Not integrated |
| Context compaction | `thread/compact/start` | `/compact` | `compact` | Explicit compaction is not integrated | Not integrated |
| Image input | Implemented | Implemented | Implemented | Requires handshake advertisement | Not integrated |
| Host interaction | Approval and questions | Approval and questions | Managed extension approval and questions | Permission callbacks and form/URL elicitation, subject to the upstream session | Not integrated |
| MCP injection | stdio and Streamable HTTP with per-server allowlists | stdio and Streamable HTTP with per-server allowlists | stdio and Streamable HTTP with per-server allowlists | stdio. HTTP requires handshake advertisement. The driver cannot enforce per-server allowlists. | Not integrated |
| `user_configuration_mode=exclude` | Current startup modes cannot guarantee exclusion | Implemented | Implemented | Not implemented | Not integrated |
| Account / model probe | Implemented, with optional quota windows | Implemented | Implemented, with offline auth check | Bounded handshake and native catalog probing for applicable presets | `NOT_PROBED` for auth, model catalog not integrated |
| Subagent attribution | `nested` | `attributed` | `opaque` | `nested` for OpenCode and Grok, `opaque` for the other built-in presets | `opaque` |

ACP execution uses the shared session, multi-turn input, cancel, and MCP projection paths. Queued input withdrawal requires no upstream RPC. Use negotiated `RuntimeCapabilities` and `refused_options` when selecting a feature. Explicit policies that cannot be enforced return `FAILURE_CODE_UNSUPPORTED_OPTION`. ACP probes combine verifiable native catalogs with handshake metadata. Without explicit identity or service authentication evidence, local credential configuration can coexist with `UNKNOWN`. Custom YAML ACP manifests and external driver capabilities depend on the actual CLI or plugin.

## Orchestrator guide to runtime context and token limits {#runtime-context-and-token-limits}

- **Before a run**, local SDK clients call `DaemonService.ProbeRuntimes` with `level = PROBE_LEVEL_MODELS`. Remote control planes receive `HeartbeatRequest.runtimes` through `ControlPlaneService.Heartbeat` when the node profile sets `heartbeat_probe_level: models`. Read `RuntimeDescriptor.default_model`, `models[].context_window`, and `quota_windows`. Check `probed_at`, `auth_state`, and `probe_error` for freshness and availability. Account quota windows are independent scheduling signals.
- **During a run**, read `ControlEvent.usage` from `USAGE_REPORTED` records in local `SubscribeEvents` or remote `PushEvents`. Compute occupancy when both `context_used_tokens` and `context_window_tokens` are positive. Track the latest value by native session and model. Compaction and model switches can decrease occupancy. Display whichever value is available when a field is missing. Track cumulative input, output, and cache consumption separately.
- **After a run**, `GetRunResponse.usage` locally and `CompleteRunRequest.usage` remotely carry the terminal summary when available. Use the event stream for live updates. A zero model window or empty quota list means the probe did not obtain that data. The orchestrator can use its gateway catalog, keyed by the effective provider, model, and route, as a sourced fallback for context and output limits. Use upstream reports for live occupancy.

### Context window sources

| Driver | Before a Run | During a Run |
| --- | --- | --- |
| Codex | `model/list` provides the catalog. The context window from `config/read` belongs to the applied model only. | `thread/tokenUsage/updated` can provide `modelContextWindow` and `last.totalTokens`. |
| Claude | `get_settings` confirms the applied model. `get_context_usage` can supply its window. | `result.modelUsage` can provide `contextWindow` and `contextUsedTokens`. |
| Pi | `get_available_models` can provide `contextWindow` and `maxTokens`. | Explicit fields in message usage or `get_session_stats.contextUsage`. |
| ACP | Uses windows reported by the native catalog or handshake. | Reads `used` and `size` when the CLI sends `usage_update`. |

[Codex native test](../../internal/runtimes/codex/native_test.go) · [Claude native test](../../internal/runtimes/claude/native_test.go) · [Pi native tests](../../internal/runtimes/pi/live_test.go)

## Injected model providers and governance

| Runtime | Model provider wire APIs accepted by the driver | Credential delivery and evidence |
| --- | --- | --- |
| Codex | `OPENAI_RESPONSES` | Persistent managed or temporary `CODEX_HOME`, with `AGENTD_MODEL_API_KEY` in the child environment. The live inference baseline covered Responses, worktree edits, and strict JSON. |
| Claude | `ANTHROPIC_MESSAGES` | Child environment `ANTHROPIC_BASE_URL`, `ANTHROPIC_API_KEY`, or `ANTHROPIC_AUTH_TOKEN`. The live inference baseline covered `Read`, `401` → `AUTH_EXPIRED`, and `402` → `BUDGET_EXCEEDED`. |
| Pi | `OPENAI_CHAT`, `OPENAI_RESPONSES`, `ANTHROPIC_MESSAGES` | Temporary `models.json` references `${AGENTD_PI_API_KEY}` and `${AGENTD_PI_HEADER_*}`. The live inference baseline covered zero plaintext on disk and `401`, `402`, and `429` classification. |
| OpenCode | `OPENAI_CHAT`, `OPENAI_RESPONSES`, `ANTHROPIC_MESSAGES` | Temporary configuration uses `{env:AGENTD_OPENCODE_API_KEY}` and `{env:AGENTD_OPENCODE_HEADER_*}`. The live inference baseline covered Chat Completions and zero plaintext on disk. |
| Other ACP presets | Environment mapping for `OPENAI_CHAT`, `ANTHROPIC_MESSAGES` | The CLI consumes `OPENAI_*` or `ANTHROPIC_*`. The generic adapter rejects custom headers and `OPENAI_RESPONSES`. |
| Cursor print | OpenAI endpoint and credentials forwarded in the environment | The driver sets `OPENAI_BASE_URL` and `OPENAI_API_KEY`. Consumption by the real CLI remains unverified. |

## Warm sessions and approval

| Driver | Warm sessions | Conditions for automatic `auto_safe` approval |
| --- | --- | --- |
| Codex | Implemented. `0.175.0` on macOS reused a process and handle across Runs and restarted after the idle TTL. | A locked server with verified registration provenance and no per-tool restriction, with an explicitly empty form. URLs, non-empty forms, and unverified sources follow host or unattended policy. |
| Claude | Implemented. The streaming `result` frame marks the Run boundary. | The structured `can_use_tool.tool_name` matches a locked server and satisfies any applicable tool restriction. |
| ACP | Implemented. The SDK drains notifications preceding the prompt response before ending the turn. | A structured tool name in the root session identifies a locked server, the tool kind is `read`, `search`, or `fetch`, and the selected option is `allow_once`. |
| Pi | Cold startup. | The managed extension checks locked MCP provenance and the allowlist against the server and tool identity. |
| Cursor print | Cold startup. | The driver accepts only `auto` or its default behavior. |

External drivers follow their declared capabilities. Tier-1 covers Codex, Claude, Pi, and OpenCode. The remaining ACP presets and Cursor are Tier-2. Tiers indicate maintenance priority. When expanding live coverage, record the CLI version, probe results, inference and replay, and workspace and process-tree cleanup. Cover provider injection and failure classification where applicable.

[Runtime drivers and extensions](driver-spec.md) · [Operations and hardening](operations.md) · [Roadmap and non-goals](ROADMAP.md)

## Development matrix

On macOS arm64 both CLI sets passed 13 isolated loopback cases per set. Codex 0.175.0 and 0.177.1 and Claude Code 2.1.331 and 2.1.332 support anchored forks in these cases. Pi 1.9.0 and 1.9.1 confirmed idle effort changes by readback. OpenCode 2.2.7 and 2.5.1 passed HTTP MCP Code Mode and cold resume. The model endpoints were local simulations. Workspace inventory readers can load plugins and configured MCP servers. Supply trusted paths only. See the [detailed matrix](../runtime-compatibility.md).
