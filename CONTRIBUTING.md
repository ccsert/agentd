# Contributing to agentd

Thank you for your interest in contributing to `agentd`! We welcome bug reports, documentation improvements, runtime/plugin templates, and pull requests.

## Where to start

- [Report a bug or request a feature](https://github.com/ccsert/agentd/issues/new/choose). For a runtime issue, include the `agentd` version, upstream CLI version, and operating system.
- Use the [runtime compatibility matrix](docs/en/runtime-compatibility.md) to find combinations that need real CLI verification. Include the tested versions and the result of each acceptance check in your contribution.
- To improve the documentation, edit the corresponding guides in `docs/` and `docs/en/` where both exist. Build and check the site with `make docs-build DOCS_OUT="$(mktemp -d)"`.
- Follow the [security policy](SECURITY.md) to report vulnerabilities privately.

Before making substantial code changes, please read:
- [AGENTS.md](AGENTS.md) — micro-kernel architecture rules and extension playbooks
- [docs/CONVENTIONS.md](docs/CONVENTIONS.md) — approved libraries, forbidden dependencies, and coding conventions
- [docs/ROADMAP.md](docs/ROADMAP.md) — milestones and explicit **Non-Goals**

---

## Prerequisites

To run the full verification suite locally (`make verify`), install:

- **Go 1.26+** (`CGO_ENABLED=0` static builds are required; no C toolchain needed)
- **Node.js 22+** and **pnpm 10+** (for `sdk/ts` typecheck and wire conformance tests)
- **Java 17+** and **Maven** (for `sdk/java` compilation and wire conformance tests)
- **Git** (used by `gitworktree` tests and drift checks)

Code generation tools (`buf`, `sqlc`, `protoc-gen-*`) are pinned in `tools/go.mod` and executed via `go tool -modfile=tools/go.mod`—no global installation is required.

---

## Development Workflow

```bash
# Install TypeScript SDK dependencies once
pnpm --dir sdk/ts install --frozen-lockfile

# Regenerate Go / TypeScript SDKs and sqlc bindings after editing proto/ or db/
make generate

# Run the full local gate (lint-proto + version-check + check-drift + Go -race + TS + Java)
make verify

# Verify static CGO_ENABLED=0 binaries build cleanly
make build
```

For targeted iteration:

```bash
go test -race ./internal/archtest/...   # Micro-kernel AST & contract guardrails
go test -race ./internal/core/...       # Core kernel unit tests
make test-ts                            # TypeScript SDK typecheck & wire fixtures
make test-java                          # Java 17 SDK compile & wire fixtures
```

---

## Core Architectural Rules

Most architectural invariants are automatically enforced by `internal/archtest` during `go test`:

1. **Single source of truth (`proto/agentd/v1`)**: Never hand-edit generated files under `sdk/go/agentd/v1/`, `sdk/ts/src/gen/`, or `internal/store/sqlite/sqlcgen/`. Always edit `.proto` or `db/` and run `make generate`.
2. **True micro-kernel isolation**:
   - `internal/spi` must remain pure interfaces and registries.
   - `internal/core` must not import specific runtime drivers, workspace providers, transport servers, or SQL packages.
   - Sibling plugins under `internal/runtimes/*` and `internal/workspaces/*` must never import one another.
   - All assembly happens exclusively in `internal/app`.
3. **Zero domain leakage**: `proto/` and `internal/` must stay 100% vendor- and control-plane-neutral. Use opaque `correlation_ref` and `metadata` fields for external domain bindings.
4. **Pure Go (`CGO_ENABLED=0`) & Clean-Room Apache-2.0**: Never add `import "C"` or blacklisted dependencies (`docs/CONVENTIONS.md`). All runtime drivers must be clean-room implementations against public upstream protocols.
5. **Security & process hygiene**: Never invoke `sh -c` / `bash -c` / `cmd /c` in drivers, workspaces, hooks, or storage packages; always pass explicit argv slices and use `internal/procgroup` for subprocess cleanup. Never weaken or skip `internal/archtest`.

---

## Adding Extensions

- **New ACP-compatible CLI**: Add a YAML manifest under `examples/runtimes.d/` (no Go code changes needed).
- **New built-in Runtime family**: Implement `spi.RuntimeDriver` under `internal/runtimes/<family>/`, register it in `internal/app/runtime.go`, and add fake-subprocess protocol tests.
- **New Workspace / Sandbox provider**: Implement `spi.WorkspaceProvider` under `internal/workspaces/<driver>/` and register it in `internal/app/runtime.go`.
- **Polyglot out-of-process plugin**: See [`examples/plugins/README.md`](examples/plugins/README.md) for Go, TypeScript, and Python templates.

---

## Commit & Pull Request Guidelines

- Follow **Conventional Commits**: e.g., `feat(codex): ...`, `fix(sqlite): ...`, `proto(v1): ...`, `docs(cli): ...`, `test(chaos): ...`.
- Keep each PR focused on a single topic.
- If you modify `proto/agentd/v1/*.proto`:
  - Never reuse field numbers or change field types of existing fields.
  - Run `make lint-proto`, `make generate`, and `make check-breaking`.
  - Add or update golden wire fixtures in `testdata/wire/` when introducing new contract messages or fields.
- Ensure `make verify && make build` pass before requesting review.

---

## License

By contributing to `agentd`, you agree that your contributions will be licensed under the [Apache License, Version 2.0](LICENSE).
