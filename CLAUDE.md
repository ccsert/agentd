# Claude / AI Agent Instructions

Before making any code, proto, SQL, or documentation change in this repository, you **MUST** read and strictly follow [AGENTS.md](./AGENTS.md), [docs/ROADMAP.md](./docs/ROADMAP.md), and [docs/CONVENTIONS.md](./docs/CONVENTIONS.md).

Never weaken or bypass `internal/archtest` tests. Run `make lint-proto && make generate && make test && make build` before finishing any task.
