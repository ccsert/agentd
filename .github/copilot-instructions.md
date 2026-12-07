# Repository Copilot Instructions

Read and strictly follow [AGENTS.md](../AGENTS.md), [docs/ROADMAP.md](../docs/ROADMAP.md), and [docs/CONVENTIONS.md](../docs/CONVENTIONS.md) before proposing or editing code.

Key invariants:
- `proto/agentd/v1` is the single contract SSOT; never hand-edit generated Go/TS/sqlc outputs.
- Keep `internal/core` and `internal/spi` 100% plugin-agnostic, transport-agnostic, and SQL-agnostic.
- Never hardcode runtime/workspace branches or control-plane business terms (`devforge`, `workitem`, etc.).
- Keep `CGO_ENABLED=0` and never weaken `internal/archtest`.
