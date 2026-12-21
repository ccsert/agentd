# Runtime model discovery

Model discovery and authentication are independent. A CLI can list models before login, or confirm login while the catalog is unavailable. A default model is a separate observation. It does not establish the presence of a complete catalog or a context limit.

## Reading the result

Run `agentd runtime list --level models` for a table or `agentd --json runtime list --level models` for machine-readable output. On the wire, `RuntimeDescriptor.model_catalog_state` is field 17 and `model_catalog_issue` is field 18. The CLI emits numeric enum values in JSON.

| State | Meaning |
| --- | --- |
| UNSPECIFIED | An older node did not supply this field. |
| NOT_PROBED | Only installation or account checks ran, or the executable was missing. |
| AVAILABLE | The driver obtained a nonempty list. |
| EMPTY | The runtime explicitly returned an empty list. |
| PARTIAL | Some valid entries were recovered, but completeness is uncertain. |
| FAILED | Discovery failed without confirmed entries. |
| UNSUPPORTED | The driver does not support this operation. |
| STALE | A heartbeat retained a prior catalog for one transient failure. |
| UNKNOWN | The runtime did not provide enough evidence to classify discovery. |

The issue code can identify a request failure, timeout, invalid response, omitted data, truncation or handshake failure. The protocol uses fixed codes to avoid distributing raw command diagnostics. For legacy plugins the registry interprets a nonempty list as available and an absent list as unknown.

## Refresh and recovery

The registry shares three concurrent probe slots. The per-driver heartbeat budget is 15 seconds including cleanup. Explicit probes get up to 40 seconds. An idle reconnect can recheck previously valid, expired inventories within a shared four-second deadline.

An explicit empty list takes effect immediately. The heartbeat cache discards older entries on a second consecutive miss. Stale catalogs cannot qualify for a warm registration. A changed runtime installation, a different account or an explicit sign-out invalidates earlier observations.

Use `make test-probe-matrix` to run isolated metadata probes for the installed Codex, Pi, Claude, OpenCode and Gemini CLIs. Each gets a fresh temporary working directory and home. Missing tools and failed probes fail the target. An unauthenticated account can legitimately return an empty model list. See [operations](operations.md) for profile isolation and [protocol compatibility](protocol-v1.md) for client details.

## Fast UI catalog reads (`catalog_only`)

`ProbeRuntimesRequest` and `StreamRuntimeProbesRequest` support the optional `catalog_only` flag only on explicit `PROBE_LEVEL_LOCAL` and `PROBE_LEVEL_MODELS` requests. It is ignored on `PROBE_LEVEL_ACCOUNT` and `PROBE_LEVEL_UNSPECIFIED` (even though the latter normalizes to `LOCAL`).

- **At `PROBE_LEVEL_MODELS`**: Supporting drivers skip separate account, auth, and quota lookups while keeping catalog metadata (models, default selection, reasoning efforts, and context windows). Without independent auth evidence, `auth_state` remains `NOT_PROBED`; callers must not infer login or logout state. Other drivers and older daemons fall back to normal full probing.
- **At `PROBE_LEVEL_LOCAL`**: Supporting drivers may return a read-only `PARTIAL` local cache preview only when `installed = true`, no error or issue code occurred, the list is non-empty, and every model entry has a non-empty ID. Previews are capped at a 15-second TTL and never represent auth state or catalog completeness; all other cases revert to `NOT_PROBED`.
- **Cache isolation and heartbeat boundary**: Cache keys strictly include `(runtime_id, level, catalog_only)`, preventing previews from leaking into ordinary `LOCAL` results or full `MODELS` probes. `max_age_seconds = 0` always forces a refresh. `GetStatus`, `ProbeHeartbeat`, and remote heartbeat paths never set `catalog_only`.
