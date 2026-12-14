.PHONY: help lint-proto check-breaking generate generate-proto generate-sqlc check-drift version-check release-tag-check version-sync version-bump version-set test test-go test-ts test-java test-direct-clients test-native-loopback test-sdk-loopback test-protocol-loopback test-opencode-loopback test-probe-matrix test-upgrade-local test-daemon-soak vet verify build docs-build cross-build

DOCS_OUT ?= bin/docs-site

VERSION := $(shell tr -d ' \n\r' < VERSION)
COMMIT  := $(shell git rev-parse --short HEAD 2>/dev/null || echo none)
LDFLAGS := -s -w -X agentd.dev/agentd/internal/version.Version=$(VERSION) -X agentd.dev/agentd/internal/version.Commit=$(COMMIT)
BREAKING_AGAINST ?= .git\#branch=main
export BUF_BREAKING_BASE := $(value BREAKING_AGAINST)

help:
	@echo "agentd 工程命令："
	@echo "  make lint-proto    - 运行 buf lint 检查 proto/agentd/v1 规范"
	@echo "  make check-breaking - 对比 Protobuf 契约，可用 BREAKING_AGAINST 指定基线"
	@echo "  make generate      - 从唯一事实源生成 Go / Java / TS SDK 与 SQLite sqlc 代码"
	@echo "  make check-drift   - 零契约漂移门禁"
	@echo "  make version-check - 校验 VERSION (< 1.0.0 锁定) 与 Go / TS / Java 版本一致"
	@echo "  make version-sync  - 从 VERSION 同步全部版本声明文件"
	@echo "  make version-bump PART=patch|minor|dev|release - 自动升级 pre-1.0 版本号"
	@echo "  make version-set TO=0.x.y - 设置指定 pre-1.0 版本号并同步清单"
	@echo "  make test          - 运行 Go (-race)、TS 与 Java SDK 测试及直连示例联调"
	@echo "  make test-direct-clients - 通过回环端口验证 TS Connect 和 Java gRPC 示例"
	@echo "  make test-opencode-loopback - 通过已安装的 OpenCode v2 验证 Code Mode MCP 与冷恢复"
	@echo "  make test-protocol-loopback - 验证 Bottega、Droid、Muse 及 Qoder 未登录握手"
	@echo "  make test-sdk-loopback - 严格执行 DSH、Kimi、Qwen 和 Cursor SDK 本地回环"
	@echo "  make test-native-loopback - 通过已安装的 Codex、Claude 与 Pi 运行隔离回环测试"
	@echo "  make test-probe-matrix - 五种本机 CLI 的隔离心跳探测（显式启用）"
	@echo "  make test-daemon-soak - 隔离守护进程多任务并发、断连、审批及取消回归（macOS / Linux）"
	@echo "  make test-upgrade-local - 从本地标签演练升级与回滚（默认 v0.18.2、v0.19.0，可指定 BASELINE=v0.19.0）"
	@echo "  make vet           - 对所有 Go 包执行静态检查"
	@echo "  make verify        - 全量门禁（lint-proto + version-check + check-drift + vet + test）"
	@echo "  make build         - 编译 agentd、Secret Vault Hook 与示例最小控制面"
	@echo "  make docs-build    - 安装锁定依赖并构建双语文档站（DOCS_OUT 可指定空目录）"
	@echo "  make cross-build   - 在 bin/cross-build/ 生成五个平台的 agentd 二进制"

lint-proto:
	go tool -modfile=tools/go.mod buf lint

check-breaking:
	go tool -modfile=tools/go.mod buf breaking --against "$$BUF_BREAKING_BASE"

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

release-tag-check:
	@case "$$RELEASE_TAG" in \
		v0.*) ;; \
		*) echo "ERROR: Release tags and snapshot versions must remain pre-1.0 (v0.*) until explicitly unlocked." >&2; exit 1 ;; \
	esac
	@if [ "$$RELEASE_SNAPSHOT" != true ] && [ "$$RELEASE_TAG" != "v$$(cat VERSION)" ]; then \
		echo "ERROR: Release tag '$$RELEASE_TAG' must match v$$(cat VERSION)." >&2; \
		exit 1; \
	fi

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
	pnpm --dir sdk/ts test

test-java:
	mvn -f sdk/java/pom.xml -B test

test: test-go test-ts test-java
	$(MAKE) test-direct-clients

test-direct-clients:
	pnpm --dir sdk/ts build
	sdk/ts/node_modules/.bin/tsc -p examples/ts-direct-client/tsconfig.json --noEmit
	mvn -B -f examples/java-reactor.xml -pl :agentd-java-direct-client -am compile org.apache.maven.plugins:maven-dependency-plugin:3.8.1:build-classpath -DincludeScope=runtime -Dmdep.outputFile=target/classpath
	AGENTD_TEST_DIRECT_CLIENTS=1 go test -v -race -count=1 -timeout=3m -run '^TestDirectClients$$' ./internal/chaos

test-native-loopback:
	bash scripts/check-native-loopback.sh

test-protocol-loopback:
	bash scripts/run-required-tests.sh 'TestNativeBottega|TestNativeDroid|TestNativeMuse|TestNativeQoderSignedOut' -race ./internal/runtimes/bottega ./internal/runtimes/droid ./internal/runtimes/muse ./internal/runtimes/qoder

test-sdk-loopback:
	bash scripts/run-required-tests.sh 'TestSDKLoopback|TestUpstream|TestNativeQwen|TestCursorSDKLocalLifecycle' -race ./internal/runtimes/dsh ./internal/runtimes/kimi ./internal/runtimes/qwen ./internal/runtimes/acp
	npm --prefix examples/cursor-sdk test

test-opencode-loopback:
	bash scripts/check-opencode-loopback.sh

test-probe-matrix:
	bash scripts/check-probe-matrix.sh

test-daemon-soak: build
	AGENTD_TEST_SOAK_BINARY="$(CURDIR)/bin/agentd" bash scripts/run-required-tests.sh TestDaemonTaskSoak -race ./internal/chaos

test-upgrade-local:
	bash scripts/check-local-upgrade.sh $${BASELINE:+"$$BASELINE"}

vet:
	go vet ./...

verify: lint-proto version-check check-drift vet test

build:
	CGO_ENABLED=0 go build -ldflags "$(LDFLAGS)" -o bin/agentd ./cmd/agentd
	CGO_ENABLED=0 go build -ldflags "$(LDFLAGS)" -o bin/agentd-hook-secret-vault ./cmd/agentd-hook-secret-vault
	CGO_ENABLED=0 go build -ldflags "$(LDFLAGS)" -o bin/minimal-control-plane ./examples/minimal-control-plane

docs-build:
	pnpm --dir docs-site install --frozen-lockfile
	./scripts/build-docs.sh "$(DOCS_OUT)"

cross-build:
	@set -e; \
	for target in darwin/arm64 darwin/amd64 linux/amd64 linux/arm64 windows/amd64; do \
		echo "==> Building agentd for $$target"; \
		binary=agentd; \
		if [ "$${target%/*}" = windows ]; then binary=agentd.exe; fi; \
		CGO_ENABLED=0 GOOS="$${target%/*}" GOARCH="$${target#*/}" \
			go build -ldflags "$(LDFLAGS)" -o "bin/cross-build/$$target/$$binary" ./cmd/agentd; \
	done
