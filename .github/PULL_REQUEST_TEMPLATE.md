## Summary

<!-- Briefly describe what this PR changes and why. -->

## Type of Change

- [ ] Bug fix (`fix`)
- [ ] New feature (`feat`)
- [ ] Protocol contract change (`proto`)
- [ ] Documentation (`docs`)
- [ ] Tests / CI / Refactor (`test`, `ci`, `refactor`, `chore`)

## Checklist

- [ ] Read [CONTRIBUTING.md](CONTRIBUTING.md) and [docs/CONVENTIONS.md](docs/CONVENTIONS.md)
- [ ] No weakening, skipping, or exceptions added to `internal/archtest`
- [ ] If `proto/` or `db/` changed: ran `make generate` and committed generated outputs
- [ ] `make verify` passes locally (`lint-proto` + `version-check` + `check-drift` + Go `-race` + TS + Java)
- [ ] `make build` succeeds with `CGO_ENABLED=0`
- [ ] No untracked `go func()` goroutines or subprocesses bypassing `internal/procgroup`
- [ ] Updated relevant documentation (`docs/`, `CHANGELOG.md`, or examples) if user-facing behavior changed
