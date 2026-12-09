# Security Policy

## Supported Versions

`agentd` is currently in Pre-1.0 (`0.x.y`). Security fixes are provided for the latest minor release line:

| Version | Supported |
| --- | --- |
| `0.18.x` | Yes |
| `< 0.18.0` | No — please upgrade to the latest `0.18.x` release |

---

## Reporting a Vulnerability

**Please do not report security vulnerabilities through public GitHub issues.**

Instead, please report them privately via **GitHub Security Advisories** ("Report a vulnerability" under the repository's **Security** tab), or contact the maintainers through the security contact listed in the repository settings.

Please include:
- Affected `agentd` version (`agentd version --json`) and OS/architecture
- Description of the vulnerability and potential impact
- Minimal reproduction steps or proof-of-concept
- Any suggested mitigation, if known

We aim to acknowledge reports within **72 hours** and provide a remediation plan or status update within **7 days**.

---

## Security Model & Boundaries

`agentd` is explicit about what it does and does not isolate:

1. **OS Users, Containers, and VMs are the Real Isolation Boundary**  
   `agentd` does not claim that agent CLI flags (such as `--sandbox`) provide multi-tenant security isolation. For multi-tenant or untrusted workloads, run separate `agentd` instances under isolated OS users, containers, or VMs.
2. **Local API Authentication (`local_auth: true`)**  
   Local authentication is enabled by default using a per-profile 32-byte high-entropy Bearer token stored at `daemon.token` (`0600` on Unix; owner-only ACL on Windows). `agentd` refuses to bind to unauthenticated non-loopback TCP addresses.
3. **Scoped Run Tokens**  
   When `agent_visibility` is enabled for sibling coordination, `agentd` issues short-lived, least-privilege Scoped Run Tokens that cannot invoke administrative RPCs (`ListPlugins`, `ReloadPlugins`, `CleanupRunWorkspace`, `CancelRun`, storage/snapshot RPCs) and are immediately revoked before terminal state.
4. **Fail-Closed Redaction (`core.Redactor`)**  
   Every `RecordEnvelope`, diff output, and synced stream passes through `core.Redactor` before SQLite WAL persistence or network transmission. Named placeholders (`{{agentd:secret:<name>}}`) keep secrets out of WAL logs and model prompts.
5. **Plugin & Transfer Guardrails**  
   - Out-of-process plugins (`agentd-driver-*`, `agentd-workspace-*`, `agentd-hook-*`) support fail-closed SHA-256 verification via `plugin_sha256_allowlist`. `agentd plugin install` never modifies the allowlist automatically.
   - Presigned HTTP(S) snapshot and Skill bundle transfers are fail-closed unless the host is explicitly permitted in `allowed_artifact_hosts`, and downloads require SHA-256 verification.
   - Runtime, workspace, hook, and storage packages are prohibited from invoking shell strings (`sh -c`, `bash -c`, `cmd /c`), enforced statically by `internal/archtest`.
