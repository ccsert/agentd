.PHONY: help lint-proto generate generate-proto generate-sqlc check-drift version-check version-sync version-bump version-set test test-go test-ts test-java verify build

VERSION := $(shell tr -d ' \n\r' < VERSION)
COMMIT  := $(shell git rev-parse --short HEAD 2>/dev/null || echo none)
LDFLAGS := -s -w -X agentd.dev/agentd/internal/version.Version=$(VERSION) -X agentd.dev/agentd/internal/version.Commit=$(COMMIT)

help:
	@echo "agentd 工程命令："
	@echo "  make lint-proto    - 运行 buf lint 检查 proto/agentd/v1 规范"
	@echo "  make generate      - 从唯一事实源生成 Go / Java / TS SDK 与 SQLite sqlc 代码"
	@echo "  make check-drift   - 零契约漂移门禁"
	@echo "  make version-check - 校验 VERSION (< 1.0.0 锁定) 与 Go / TS / Java 版本一致"
	@echo "  make version-sync  - 从 VERSION 同步全部版本声明文件"
	@echo "  make version-bump PART=patch|minor|dev|release - 自动升级 pre-1.0 版本号"
	@echo "  make version-set TO=0.x.y - 设置指定 pre-1.0 版本号并同步清单"
	@echo "  make test          - 运行 Go (-race) 单测、TS SDK typecheck 与 Java SDK 编译测试"
	@echo "  make verify        - 全量门禁（lint-proto + version-check + check-drift + test）"
	@echo "  make build         - 编译纯静态 Go 二进制 bin/agentd 与示例最小控制面"

lint-proto:
	go tool -modfile=tools/go.mod buf lint

generate-proto:
	@echo "==> [1/2] 从 proto/agentd/v1 生成 Go / TypeScript / Java SDK..."
	go tool -modfile=tools/go.mod buf generate

generate-sqlc:
	@echo "==> [2/2] 从 db/migrations + db/queries 生成 SQLite WAL 强类型访问层..."
	go tool -modfile=tools/go.mod sqlc generate

generate: generate-proto generate-sqlc
	@echo "==> 全量契约与数据访问层生成完成。"

check-drift: generate
	@echo "==> 执行零契约漂移检查..."
	@if [ -n "$$(git status --porcelain sdk/go/agentd/ sdk/ts/src/gen/ internal/store/sqlite/sqlcgen/)" ]; then \
		echo "ERROR: 检测到契约或 SDK 漂移，请运行 'make generate' 并提交生成文件。"; \
		git status --short sdk/go/agentd/ sdk/ts/src/gen/ internal/store/sqlite/sqlcgen/; \
		exit 1; \
	fi
	@echo "==> 零漂移校验通过。"

version-check:
	go run ./scripts/version check

version-sync:
	go run ./scripts/version sync

version-bump:
	go run ./scripts/version bump $(if $(PART),$(PART),patch)

version-set:
	@if [ -z "$(TO)" ]; then echo "usage: make version-set TO=0.x.y"; exit 1; fi
	go run ./scripts/version set $(TO)

test-go:
	go test -race -v ./...

test-ts:
	pnpm --dir sdk/ts typecheck

test-java:
	mvn -f sdk/java/pom.xml -B test-compile

test: test-go test-ts test-java

verify: lint-proto version-check check-drift test

build:
	CGO_ENABLED=0 go build -ldflags "$(LDFLAGS)" -o bin/agentd ./cmd/agentd
	CGO_ENABLED=0 go build -ldflags "$(LDFLAGS)" -o bin/minimal-control-plane ./examples/minimal-control-plane
