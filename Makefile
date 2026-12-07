.PHONY: help lint-proto generate generate-proto generate-sqlc check-drift test test-go test-ts test-java verify build

help:
	@echo "agentd 工程命令："
	@echo "  make lint-proto   - 运行 buf lint 检查 proto/agentd/v1 规范"
	@echo "  make generate     - 从唯一事实源生成 Go / Java / TS SDK 与 SQLite sqlc 代码"
	@echo "  make check-drift  - 零契约漂移门禁"
	@echo "  make test         - 运行 Go (-race) 单测、TS SDK typecheck 与 Java SDK 编译测试"
	@echo "  make verify       - 全量门禁（lint-proto + check-drift + test）"
	@echo "  make build        - 编译纯静态 Go 二进制 bin/agentd 与示例最小控制面"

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

test-go:
	go test -race -v ./...

test-ts:
	pnpm --dir sdk/ts typecheck

test-java:
	mvn -f sdk/java/pom.xml -B test-compile

test: test-go test-ts test-java

verify: lint-proto check-drift test

build:
	CGO_ENABLED=0 go build -o bin/agentd ./cmd/agentd
	CGO_ENABLED=0 go build -o bin/minimal-control-plane ./examples/minimal-control-plane
