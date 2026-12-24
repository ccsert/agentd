# agentd 运维与隔离验证手册（Pre-1.0）

混合同步、协作与发现命令需要包含 `v0.5.0` 增量 RPC 的构建。用 `agentd version` 核对实际运行的版本和 commit。协议和字段语义见 [协议规格](protocol-v1.md) 与 [架构说明](architecture.md)。

## 1. Multi-Profile 隔离部署

每个实例使用独立的 `--profile <name>`。在 `~/.agentd/profiles/<name>/config.yaml` 配置监听与目录白名单。以下以 `personal` 为例，替换为实际存在的绝对路径。保持各 Profile 的 `data_dir`、工作区白名单和控制面凭据独立。按需显式配置各自的 `runtimes_dir`、`plugins_dir`，这两项默认位于用户级 `~/.agentd/` 下。

```yaml
listen_addr: auto
local_auth: true
allowed_workspace_roots:
  - /absolute/path/to/personal-workspace
```

```sh
agentd --profile personal daemon run --local
# 另开终端，使用同一 OS 用户和 Profile
agentd --profile personal status
agentd --profile personal capabilities
agentd --profile personal runs --limit 20
```

`listen_addr: auto` 在 Unix 使用 Profile 目录下的 `agentd.sock`（UDS），在 Windows 使用按 Profile 命名的 Named Pipe（例如 `\\.\pipe\agentd-personal`）。`local_auth: true` 会生成由 32 字节随机数据编码的本机 Bearer Token，保存在 Profile 目录的 `daemon.token` 中，Unix 权限为 `0600`，Windows 访问列表仅允许所有者。CLI 默认从该文件读入凭据。保护 Profile 目录与 SQLite `state.db`、WAL 和工作区，避免将令牌写入配置、命令行历史或日志。跨用户的进程和文件隔离使用独立 OS 用户、容器或 VM。

## 2. 本地直连与平台异步融合

在同一 Profile 配置中加入以下字段，替换控制面地址。需要鉴权时，按平台的凭据发放流程将独立令牌存入 OS 钥匙串服务 `dev.agentd.profile.personal`，键名为 `control_plane_token`。无钥匙串环境可使用 Profile 目录下的 `credentials/control_plane_token.secret`，Unix 文件权限为 `0600`。启动用 `agentd --profile personal daemon run`，以启用出站隧道。用 `status` 检查连接，用 `capabilities` 查看有效同步级别、派单限制与当前能力包版本。

```yaml
control_plane_endpoint: https://control-plane.example.com
local_sync_mode: metadata_usage
remote_dispatch_mode: isolated_only
max_concurrent_runs: 4
max_remote_concurrent_runs: 1
```

| `local_sync_mode` | 平台收到的数据 |
| --- | --- |
| `off`（默认） | 本地 Run 留在本机。 |
| `metadata_usage` | Run 元数据、状态、Token 用量和终态摘要，不上传对话事件流。 |
| `full_redacted` | 脱敏后的完整 `RecordEnvelope` 流及续接锚点。网络恢复后按 WAL 游标补传。 |

单次本地 Run 可用 `run --sync-mode` 选择更低级别，实际范围受 Profile 和平台策略约束。`remote_dispatch_mode: disabled` 用于只需同步与能力下发的 Profile。`isolated_only` 默认限制远程派单的工作区模式，允许 Worktree、Docker 或逐 Run 私有空工作区等非原地模式。进程权限仍由执行环境决定。`allow_all` 允许符合工作区白名单及平台策略的原地目录。远端并发上限为 `0` 时继承总上限。上例将远端限制为一个 Run，以保留本地执行容量。

平台通过 `SyncCapabilityBundle` 下发版本化能力包，本机缓存最近收到的版本以供离线使用。Run 启动时按以下优先级应用四层配置。

1. **平台硬护栏**（`PolicyGuardrails`），约束 Runtime、模型、工作区、同步级别及共享授权。平台标记 `locked: true` 的条目也受保护。
2. **本机编排层 / 单 Run 覆盖**，例如会话级 MCP、模型设置与提示词。
3. **平台默认能力**，例如 MCP、默认环境变量和指令层。同名条目按覆盖规则处理，指令分层按 `priority` 排序拼接。
4. **本机 Profile 基础配置**，提供本机默认值。

`GetEffectiveCapabilities` 返回供客户端展示的 Profile 有效设置及脱敏后的活动能力包。单 Run 启动时再应用自己的覆盖配置。直连示例见 [TypeScript](../examples/ts-direct-client/README.md) 和 [Java](../examples/java-direct-client/README.md)。

## 3. 跨端协作与续聊

本地发起的 Run 默认处于 `LOCAL_ONLY`。进行平台侧交互时，Run 必须有效启用 `full_redacted` 并显式开启 `SHARED`。同时需要控制面鉴权、平台策略允许共享以及目标守护进程可达。`metadata_usage` 缺少对话流和用户输入记录，只适合状态与用量观测。

```sh
agentd --profile personal share "$run_id"        # 开启 SHARED
agentd --profile personal runs --origin local    # 查看 COLLAB 与 SYNC
agentd --profile personal share "$run_id" --off  # 恢复 LOCAL_ONLY
```

撤回立即恢复本机控制边界。对仍持有旧共享状态的平台，守护进程以 `COLLABORATION_DISABLED` 回绝迟到的控制命令。平台已收到的记录按平台保留策略处理。

事件写入 WAL 和上传前会屏蔽可识别的凭据及已注册的敏感值。用户输入、代码、工具参数与输出仍可能含有业务敏感信息，启用 `full_redacted` 前应确认平台的数据接收与保留范围。同机原生续接依赖 Runtime 的 `native_session_handle`、原机工作区与原生会话状态。跨机可用脱敏历史和可达的工作区内容交接，再开启新会话。

## 4. 隔离验证外部网关或新 Runtime

以下 POSIX 示例为受信 CLI 创建临时 `HOME`、专用 Profile 与空工作区。子 shell 用 `env -i` 从空环境启动，测试密钥经交互输入，只交给本次守护进程。`agentd`、`codex` 应已在 `PATH` 上，网关应兼容 Responses API。运行前替换示例地址和模型 ID。

```sh
env -i PATH="$PATH" TERM="${TERM:-dumb}" bash --noprofile --norc <<'SH'
set -eu
umask 077
lab=$(mktemp -d /tmp/agentd-lab.XXXXXX)
daemon_pid=
cleanup() {
  if [ -n "$daemon_pid" ]; then
    kill -TERM "$daemon_pid" 2>/dev/null || true
    wait "$daemon_pid" || true
  fi
  rm -rf "$lab"
}
trap cleanup EXIT
trap 'exit 130' INT TERM
export HOME="$lab" CODEX_HOME="$lab/codex"
export XDG_CONFIG_HOME="$lab/config" XDG_DATA_HOME="$lab/data" XDG_CACHE_HOME="$lab/cache"
profile="verify-${lab##*.}"
profile_dir="$HOME/.agentd/profiles/$profile"
mkdir -p "$profile_dir" "$CODEX_HOME" "$lab/work" "$HOME/.agentd/runtimes.d"
cd "$lab/work"
cat > "$profile_dir/config.yaml" <<EOF
listen_addr: auto
local_auth: true
allowed_workspace_roots: ["$lab/work"]
EOF
cat > "$CODEX_HOME/config.toml" <<'EOF'
model_provider = "test_gateway"
cli_auth_credentials_store = "file"

[model_providers.test_gateway]
name = "Test gateway"
base_url = "https://gateway.example.com/v1"
env_key = "TEST_GATEWAY_TOKEN"
wire_api = "responses"
requires_openai_auth = false
EOF
read -r -s -p 'Test gateway token: ' TEST_GATEWAY_TOKEN </dev/tty
printf '\n' >&2
TEST_GATEWAY_TOKEN="$TEST_GATEWAY_TOKEN" agentd --profile "$profile" daemon run --local &
daemon_pid=$!
unset TEST_GATEWAY_TOKEN
for attempt in {1..50}; do
  if agentd --profile "$profile" status >/dev/null 2>&1; then break; fi
  sleep 0.2
done
agentd --profile "$profile" status
agentd --profile "$profile" run --runtime codex --model gateway-model \
  --workdir "$lab/work" "Reply with the word ready."
SH
```

先用输出中的 Run ID 核对事件和失败详情，再用测试网关的访问记录确认实际请求、模型与响应。使用专用短期测试密钥，所有配置改动只写入临时目录，禁止改写宿主机原有 Agent 登录凭据。Windows 验证时为测试进程使用独立的 `%USERPROFILE%` 和 Runtime 专属配置目录。Codex 网关参数见 [Codex app-server 配置示例](https://developers.openai.com/siwc/token-sharing-open-source/codex-app-server)。

验证尚未全局安装的新 ACP CLI 时，可在上述脚本启动守护进程前加入以下片段。

```sh
cat > "$HOME/.agentd/runtimes.d/test-acp.yaml" <<EOF
apiVersion: agentd.dev/v1
kind: RuntimeManifest
metadata:
  id: test-acp
spec:
  protocolFamily: acp
  executable: "$lab/bin/test-acp"
  args: ["acp"]
EOF
agentd --profile "$profile" runtime list --level local
```

可执行文件尚未就位时，`test-acp` 在 `INSTALLED` 列应显示 `false`。把待测可执行文件放在该路径，按实际 CLI 的 stdio 启动方式填写 `args`，然后以 `--runtime test-acp` 和同一临时工作区运行。可移除 Codex 专用配置和参数，改用待测 CLI 支持的网关环境变量或临时配置。完整清单格式见 [Runtime Driver 规范](driver-spec.md)。

**Docker 容器内隔离执行（`WORKSPACE_MODE_DOCKER`）。** `WORKSPACE_MODE_DOCKER`（`agentd run --docker-image`）在加固的非 root 容器内直接运行已适配的 Runtime CLI（`codex`、`claude`、`dsh-native`、`pi`、`acp`），未适配驱动 fail-closed 返回 `FAILURE_CODE_UNSUPPORTED_OPTION`。启动时自动清扫本 Profile 遗留的孤儿容器，运行中支持 `PER_RUN` 立即销毁与 `PER_SESSION` 空闲超时回收，并通过 `GetStatus` / `Heartbeat` 上报 `node_resources`。

通过 `StartRun.spec.workspace` 设置 `container_image`、`container_workdir`（默认 `/workspace`）、`network_mode`（默认取 Profile 的 `sandbox.default_network`，缺省为 `bridge`）及 `sandbox`（`container_runtime`、`limits`、`extra_mounts`、`lifecycle_mode`、`sandbox_scope_id`）。服务端多用户节点建议开启 `PolicyGuardrails.require_isolated_runtime_for_remote: true` 并收敛 `allowed_images` 与 `allowed_host_roots`，禁止挂载宿主机 HOME、凭据目录或 Docker Socket。详见[容器内隔离执行规格](sandbox-execution.md)。

## 5. Pre-1.0 升级与 GoReleaser 发布

升级现有实例前，逐个停止 Profile 并等待排空。备份完整 Profile 数据目录，包括 `state.db`、仍存在的 `state.db-wal` 和 `state.db-shm`、`vault-index.json` 及 `credentials/`。配置文件位于数据目录之外时一并备份。备份和恢复时保留 `daemon.token` 的所有者及专用访问权限，包括 Windows 上的 NTFS ACL。保留旧二进制，并单独保护对应的主密钥或钥匙串中的数据加密密钥。在隔离 Profile 中用备份副本验证升级后，再启动实际实例并检查 `status`、`capabilities`、`runs`。回滚时先恢复升级前的完整 Profile 备份及对应解密材料，再启动旧二进制。旧二进制会把新版写入的凭据信封当成凭据原文。

升级到 0.20 前先更新控制面。仓库授权须绑定 `remote_url`、`purposes` 和 `expires_at`，旧的无范围授权需重新签发。首次启动将应用 `0010_command_ack_outbox`、`0011_command_delivery` 和 `0012_local_sync_retry` 三项迁移。消费者以最后一条 `RUN_TERMINAL` 判定任务完成。旧记录中的非末尾终态回放为 `RUNTIME_ENDED`，序号和数据库中的原始内容保持不变。

已缓存 Go 模块且本地存在对应 Git 标签时，可在源码目录运行 `make test-upgrade-local`。默认依次使用 `v0.18.2` 和 `v0.19.0`，指定单条基线用 `make test-upgrade-local BASELINE=v0.19.0`。命令用源码构建本机归档，在独立临时 Profile 中检查版本和提交、双版本客户端回放、游标续读、重启、凭据轮换及完整备份恢复。演练逐条核对事件并比对落盘字节。另在合成审批等待期间强制停止临时守护进程，连续重启两次，检查上下文用量、旧审批失效和唯一终态。发布归档仍须在各目标平台单独验收。

`VERSION` 是单一版本事实源。`make version-check` 校验 Go、TS、Java 与 Java 示例的版本一致性。按发布目标选择下表中的版本命令，随后检查并提交同步后的版本声明。

| 命令 | 效果 |
| --- | --- |
| `make version-bump PART=patch` | 发布版递增补丁号。已有预发布后缀时只移除该后缀。 |
| `make version-bump PART=minor` | 递增次版本号并将补丁号归零。 |
| `make version-bump PART=dev` | 从发布版进入下一个 `0.x.0-dev`。已有预发布后缀时沿用当前次版本号。 |
| `make version-bump PART=release` | 移除预发布后缀。 |

1. 运行 `make version-check`、`make check-breaking` 和 `make verify`。兼容检查默认比较本地 `main`，也可用 `BREAKING_AGAINST` 指定已发布的 Buf 基线。运行 `make cross-build`，核对 `bin/cross-build/` 下的 macOS 与 Linux 各两种架构、Windows amd64 共五个目标。
2. 先用 GoReleaser v2 和 Syft 在干净的发布提交上执行 `goreleaser check` 与 `goreleaser release --snapshot --clean`。发布标签必须符合 `v0.*.*`，并与提交中的 `v$(cat VERSION)` 完全一致，可用 `make release-tag-check RELEASE_TAG="v$(cat VERSION)"` 预检。Pre-1.0 门禁要求主版本号保持为 `0`。
3. 在候选分支上手动运行 [Release 工作流](https://github.com/ccsert/agentd/actions/workflows/release.yml) 可演练而不发布。流水线重跑 `make verify`，按上一公开稳定版本检查 Protobuf 兼容性，并对五个平台分别校验归档哈希、执行升级与回滚测试。测试使用隔离且开启鉴权的 Profile 和本地 ACP 测试进程，覆盖旧版写入、新版按游标回放及旧版从备份恢复。标签触发发布须先通过这些检查。Homebrew cask 和 Scoop 清单的上传分别依赖 `HOMEBREW_TAP` 或 `SCOOP_BUCKET`，两者均需要配置 `PACKAGE_PUBLISH_TOKEN`。
4. 将同一发布的归档、`checksums.txt` 和对应的 `<归档名>.sbom.json` 下载到同一目录。在 Linux 执行 `sha256sum -c checksums.txt`，在 macOS 执行 `shasum -a 256 -c checksums.txt`。确认五个归档均通过校验，并各有一份同名归档对应的 SBOM。将下例的 `archive` 设为要核验的归档文件名，检查 SPDX JSON，按依赖审查要求核对包的版本、许可证和来源，再解压执行 `agentd version` 比对发布标签与 commit。文件命名见 [GoReleaser v2.20.5 SBOM 配置默认值](https://github.com/goreleaser/goreleaser/blob/v2.20.5/internal/pipe/sbom/sbom.go#L57-L82)。

   ```sh
   jq -e '(.spdxVersion | startswith("SPDX-")) and (.packages | type == "array")' \
     "$archive.sbom.json"
   ```

### 发布包复核

打包时嵌入 40 位提交号，归档成员使用提交时间和固定权限。准备任务核对 5 份归档和 5 份 SPDX 物料清单，核验每份 SPDX 中归档条目的 SHA-256，再保存总校验清单的 SHA-256。后续任务按制品 ID 取回同一批文件，用准备任务的摘要独立校验。候选程序还需通过 Go 构建信息中的提交、目标架构和干净工作区检查。旧版支持其发布时使用的短提交号。

每个平台都须实际完成升级回滚、认证 TCP 和默认本地端点的中断恢复。Windows 使用随机 Profile 名隔离命名管道。正式发布和手动演练均从同一提交重新打包。每个归档在生成物料清单的阶段与已验收的归档逐字节对照，一致后才复制对应的候选 SPDX 文件。摘要不符、程序或用例缺失、构建工具版本漂移导致内容变化都会中止交付。排查时先对照提交号、Go 补丁版本、Git 标签和构建参数。手动演练不上传公开发布包。

也可在本机使用同平台的上一版归档、候选归档及各自的 `checksums.txt` 复跑，无需模型账号。

```bash
./scripts/check-release-upgrade.sh \
  "$baseline_archive" "$baseline_checksums" "$candidate_archive" "$candidate_checksums"
```

<a id="system-services"></a>

## 6. 安装和维护系统服务

将发布二进制放到服务账户可执行的固定绝对路径。先将监听、认证、工作区白名单和数据目录写入服务账户的 `~/.agentd/profiles/personal/config.yaml`。使用同一 Profile 安装和卸载。

```sh
agentd --profile personal daemon install
agentd --profile personal status
# 卸载前先通过系统服务管理器停止服务并等待 Run 排空
agentd --profile personal daemon uninstall
```

| 平台 | 服务管理与日志 |
| --- | --- |
| macOS | 以目标用户安装 LaunchAgent。用 `launchctl print gui/$(id -u)/agentd-personal` 查看状态，并检查 plist 的标准输出和错误输出路径。 |
| Linux | 安装用户级 systemd 单元。用 `systemctl --user start agentd-personal.service` 启动，用 `journalctl --user -u agentd-personal.service` 查看日志。需要退出登录后继续运行时，由管理员为目标账户配置 lingering。 |
| Windows | 在有服务注册权限的 PowerShell 中安装。用 `Get-Service agentd-personal` 核对状态，用 `Start-Service agentd-personal` 启动。在服务属性中确认登录账户，并检查事件查看器与已配置的日志输出。 |

服务定义至少保存 Profile 名称。把需要持续生效的配置写入 Profile 默认配置文件，避免依赖安装终端的环境变量或命令行覆盖。Windows 服务账户的用户目录可能与安装者不同，按实际登录账户配置数据目录、凭据与文件权限。升级或调整服务配置后，用同一账户和 Profile 读回 `status`。将 systemd 日志纳入 journald 保留配额。对输出到文件的服务，为日志设置容量上限、归档与保留期，并在轮转后确认服务已重新打开日志文件。卸载后按保留策略单独处理配置、数据库和凭据。

### 多个 Profile 并行运行

- 建议每个控制面使用单独的 Profile。首次 `init` 会持久化 `listen_addr: auto`。直接 `connect` 创建无配置、无历史节点数据的新命名 Profile 时同样使用独立端点。已有配置、已有节点和默认 Profile 保留原来的监听策略，显式环境配置仍然优先。旧配置若同时使用 17420，需为每个 Profile 指定独立端点后重启。不要给两个节点指定相同的数据目录、日志路径或端点。
- `agentd --profile personal daemon status --json` 中的 `heartbeat_probe_level` 是进程实际加载的策略。`connect --json` 会同时报告期望值 `heartbeat_probe_level`、实际值 `daemon_heartbeat_probe_level` 和重启标志 `daemon_restart_required`。旧版节点无法提供实际级别时省略对应字段，按本次配置变更提示。普通绑定不会自行重启服务。
- 新安装的 macOS LaunchAgent 设置 RunAtLoad 和 KeepAlive。Windows 服务使用自动启动与失败重启策略，服务控制管理器请求停止时先取消本地监听和隧道，再排空运行。Linux 使用 systemd 时，安装过程将用户服务加入 `default.target`。已安装的服务定义需要重新安装才能采用新的选项。
- 每个 Profile 的默认日志路径是其数据目录下的 `logs/agentd.log`。单文件上限 10 MiB，保留两份轮转备份。外部截断或替换后，下次写入会重新检查当前文件。前台输出关闭时仍可继续记录到文件。

### 可重复的隔离验收

只设置临时 `HOME` 无法隔离 macOS 系统钥匙串。可访问凭据存储的测试包在 `TestMain` 中使用 `testkit.RunWithIsolatedKeyring`，在测试进程内清除继承的主密钥并安装模拟后端。独立启动的测试程序若需要写入加密数据，应在临时 Profile 内使用专用测试密钥。运行测试无需重置系统钥匙串。

在仓库根目录运行 `make build` 后，可用以下命令复验。双控制面场景使用本机控制面夹具和真实隧道。进程负载测试适用于 macOS 和 Linux，使用临时目录和本地 API，每轮结束后关闭客户端，分阶段记录空闲文件描述符数量。

```bash
go test -race -count=10 -timeout 10m -run '^TestChaosDualControlPlaneRecovery$' ./internal/chaos
AGENTD_TEST_PROFILE_BINARY="$PWD/bin/agentd" go test -race -count=1 -v -run '^TestDaemonProfileLoad$' ./internal/chaos
```

运行 `make test-daemon-soak` 可在 macOS 或 Linux 上复验并发任务。该命令构建当前二进制文件并在临时 Profile 中启动独立进程，使用本机模拟 ACP 端点连续执行 30 轮，每轮同时发起四个任务。测试断开后续读审批、重复提交同一决定、人工拒绝、强制取消和自动放行，逐轮核对事件顺序、唯一终态、剩余审批与活跃任务数。输出中的 `wave_p95` 为整轮耗时的第 95 百分位，包含本地进程启动和回放。该测试无需模型账号。

macOS 实机服务验收需要非 root 用户和图形登录会话。仅在允许创建临时用户服务的机器上显式设置 `AGENTD_TEST_LAUNCHD_BINARY="$PWD/bin/agentd"` 后运行 `go test -race -count=1 -v -run '^TestLaunchdProfileRecovery$' ./internal/service`。服务库生成两份随机命名的 LaunchAgent 定义后，测试立即将其移出登录项目录，在当前会话加载，强制结束其中一个测试进程，并核对自动恢复、另一端连续性和卸载结果。未设置测试变量时两个实机用例均跳过。

## 7. 磁盘回收与 SQLite 备份

以下命令需要包含 v0.11.0 运维 CLI 的构建。先预演，保存输出并核对待删除的终态 Run、记录、孤立 Worktree 计数和警告。应用相同的保留条件前，检查是否还有待同步或审计需要保留的记录，并完成备份。

```sh
agentd --profile personal gc --dry-run --older-than 720h --prune-worktrees
agentd --profile personal gc --older-than 720h --prune-worktrees
```

1. 通过服务管理器停止对应 Profile，等待排空。确认其数据目录没有其他写入进程。
2. 在受限权限的备份目录中，用 SQLite 的备份命令生成一致副本。将 `data_dir` 替换为该 Profile 的实际数据目录。
   ```sh
   sqlite3 "$data_dir/state.db" ".backup 'state-backup.db'"
   sqlite3 state-backup.db 'PRAGMA integrity_check;'
   ```
3. 确认完整性检查返回 `ok`，随副本保存版本和配置。恢复时，在服务停止状态下将备份放入空的目标数据目录并命名为 `state.db`。先在隔离 Profile 验证可读取运行记录，再恢复生产。
4. 监控 `state.db` 和 `state.db-wal` 的大小。GC 释放的数据库页可供后续写入复用。WAL 持续增长时，先排查长事务和长时间打开的读连接。禁止手工删除正在使用的 WAL 或 SHM 文件。

## 8. 插件核验与安全合并

使用包含 v0.11.0 运维 CLI 的构建。在部署插件前，用目标 Profile 执行 `agentd --profile personal plugin list` 检查候选项，用 `agentd --profile personal plugin verify --help` 确认当前构建接受的插件参数，再对目标插件执行 `plugin verify`。使用静态清单和允许列表核对路径、类型及 SHA-256，避免为核验而启动插件或触发生命周期 Hook。把核验结果同预期发布物的校验和比对后，再将候选项纳入生产配置。

先以固定顺序和目标基线预演，审查冲突与文件清单。仅在预演干净时，使用同一组 Run、同一基线及返回的合并树 SHA 回写。将示例中的 Run ID、基线和树 SHA 替换为实际值。

```sh
agentd --profile personal merge-check run-one run-two --base "$base_ref"
agentd --profile personal merge-apply run-one run-two --base "$base_ref" --expected-tree "$merged_tree_sha"
```

目标目录有外部修改或合并树发生变化时，重新预演并审核差异。回写后检查返回的结果和目标目录内容。

## 9. 插件生命周期运维

以下命令需要包含 v0.12.0 插件运维功能的构建。以 `personal` Profile 和 `agentd-driver-example` 为例，替换为实际 Profile、插件名及发布物路径。

### 9.1 离线检查与核验

```sh
agentd --profile personal plugin list
agentd --profile personal plugin inspect agentd-driver-example
agentd --profile personal plugin verify
```

三个命令默认离线读取磁盘上的二进制、静态清单、Profile 状态和缓存，子进程执行次数为零，也无需启动守护进程。检查安装版本、启用状态、SHA-256 和允许列表状态。缓存中的上次加载信息可能滞后，当前加载代际以 `inspect --live` 为准。

### 9.2 安装、升级与摘要审批

使用 `agentd plugin install <binary-or-archive> [--manifest ...] [--sha256 ...]` 显式安装本地二进制或 `.tar.gz`、`.zip` 离线包。升级时执行同一命令，安装器保留上一版本供回滚。`--sha256` 校验包内实际安装的插件二进制。除非显式传入 `--enable`，安装或升级会将插件在当前 Profile 标记为禁用。

```sh
agentd --profile personal plugin install "$plugin_artifact" --sha256 "$trusted_binary_sha256"
```

安装始终保持允许列表原样，即使传入 `--enable`。从可信发布渠道取得二进制摘要，与 `inspect` 显示的 SHA-256 比对，再手动合并到 `~/.agentd/profiles/<profile>/config.yaml`，保留其他已批准的条目。以下值需替换为由 64 个十六进制字符组成的摘要。批准后重新执行 `plugin verify`，并确认目标插件的允许列表状态为 `allowed`。

```yaml
plugin_sha256_allowlist:
  agentd-driver-example: "<已核准的二进制 SHA-256>"
```

离线核验读取磁盘配置。若守护进程仍使用启动时读取的允许列表，按 §6 停止服务并等待 Run 排空，再用更新后的配置启动。允许列表已生效时，可按 §9.4 热重载插件或应用选项变更。

### 9.3 配置类型化选项

用 `options list` 查看插件声明的字符串、布尔、整数与枚举选项。写入前核对必填项、默认值及枚举允许值。示例假定插件声明了 `mode` 和敏感选项 `api_key`，并且 `mode` 允许 `safe`。

```sh
agentd --profile personal plugin options list agentd-driver-example
agentd --profile personal plugin options set agentd-driver-example mode=safe
agentd --profile personal plugin options set agentd-driver-example --key api_key --value-stdin
agentd --profile personal plugin options unset agentd-driver-example mode
```

从受信凭据来源经标准输入提供敏感值，避免将其写入命令行。普通选项写入 Profile 的 `plugins-state.json`。标记 `secret: true` 的值使用 Profile 静态加密写入私有凭据文件，见下文「Profile 凭据静态加密」。查询已配置的密钥时，`is_set` 为真，`source` 为 `secret-store`，`value` 为空。`unset` 移除指定选项的覆盖值或凭据。已加载的插件在下一次加载或重载时读取配置。

### 9.4 启用、停用与排空重载

```sh
agentd --profile personal plugin enable agentd-driver-example
agentd --profile personal plugin reload agentd-driver-example --drain-timeout 30s
agentd --profile personal plugin inspect agentd-driver-example --live
```

重载时可省略插件名以处理全部候选插件。守护进程采用 Stage-then-Swap，先校验候选插件的 SHA-256、启动新代际并完成握手，再切换入口。校验或握手失败时，旧代际继续服务。切换成功后，新 Run 进入新代际，旧代际显示 `DRAINING`，继续处理已有会话、工作区和在途钩子调用。活跃引用归零或达到排空上限后关闭旧代际。守护进程禁止自动重放旧会话。用 `inspect --live` 检查代际与活跃引用数，确认旧实例已退出。

停用时先执行 `agentd --profile personal plugin disable agentd-driver-example`，再对该插件重载并读回状态。在线状态查询与重载使用该 Profile 的本机守护进程主 Bearer Token，Scoped Run Token 调用会被拒绝。

### 9.5 回滚与清理

执行 `agentd --profile personal plugin rollback agentd-driver-example`。回滚会先核对归档二进制的 SHA-256，核验通过后原子恢复上一安装版本。按 §9.2 核对并批准恢复版本的摘要，使更新后的允许列表生效。如当前处于禁用状态且要恢复服务，先执行 `plugin enable`。重载后用 `inspect --live` 确认预期版本已加载。

清理前先完成停用与排空。若多个 Profile 共用同一个 `plugins_dir`，逐个确认该插件已经停用并退出。需要删除私有选项时，先用对应 Profile 的 `options unset` 清除。执行 `agentd --profile personal plugin remove agentd-driver-example --purge` 将删除安装和本地版本归档，随后手动清理对应的允许列表条目，并用 `plugin list` 与 `plugin verify` 复查。

## 10. 可复用密钥库与脱敏还原插件运维手册

以下命令需要包含 v0.13.0 密钥库 CLI 和官方外置插件的构建。示例使用 `personal` Profile。CLI、守护进程和插件应使用同一 OS 账户、Profile 与实际数据目录。

### 10.1 录入、轮换与删除

从受信来源通过标准输入或受限权限的文件提供密钥。以下变量指向已有的受限权限文件。授权范围通过可重复的 `--allow-runtime` 设置，域名规则通过 `--allow-host` 登记，标签通过 `--tag` 登记。域名随 Magpie 规则导出，Runtime 的实际出网范围由网络策略控制。

```sh
agentd --profile personal secret set github_token --env GITHUB_TOKEN \
  --allow-runtime codex --allow-host api.github.com --tag github \
  --value-stdin < "$token_file"
agentd --profile personal secret list
agentd --profile personal secret inspect github_token
agentd --profile personal secret rotate github_token --value-file "$replacement_file"
agentd --profile personal secret inspect github_token
```

`set` 和 `rotate` 各接受一种来源，使用 `--value-stdin` 或 `--value-file`。环境变量名须匹配 `^[A-Z][A-Z0-9_]{0,127}$`，`PATH`、`HOME`、`LD_PRELOAD`、`DYLD_*`、`AGENTD_*` 等系统保留变量会被拒绝。轮换后用 `inspect` 核对版本与指纹，并重新启动需要新值的 Run。下线时先在凭据签发端撤销密钥，再用 `agentd --profile personal secret rm github_token` 删除本机副本。

`<data_dir>/vault-index.json` 保存别名、环境变量名、授权、标签、版本与加盐指纹。密钥值加密后保存在 `<data_dir>/credentials/vault/<name>.secret`。日常查询使用仅展示元数据的 `list` 和 `inspect`。确需查看原文时，在受信本地终端显式执行 `agentd --profile personal secret reveal github_token`，避免将输出写入日志。

#### Profile 凭据静态加密

Vault 密钥及指纹盐、插件的 `secret: true` 选项共用 Profile 的 32 字节数据加密密钥（DEK）。文件以 `agentd-aead-v1:` 开头，随后是 12 字节随机 nonce、AES-256-GCM 密文和认证标签的标准 Base64 编码。每次写入都生成新 nonce，认证数据绑定 Profile 作用域和完整凭据键。凭据文件原子替换，Unix 权限为 `0600`。Windows 从 Profile 目录继承访问控制。

- **显式主密钥**。设置 `AGENTD_MASTER_KEY` 后优先使用该值。提供 32 字节随机值的十六进制或标准 Base64 编码。agentd 使用 HKDF-SHA-256 按 Profile 派生 DEK，主密钥和派生 DEK 只在内存中使用。CLI、守护进程和读取 Vault 的 Hook 需要使用同一个主密钥。子进程可能继承该变量，应在受信的进程环境中注入和使用它。
- **OS 钥匙串**。首次初始化且未设置主密钥时，agentd 优先使用 macOS Keychain、Windows Credential Manager 或 Linux Secret Service，在 Profile 的 `vault_dek_v1` 条目存放随机 DEK。
- **无头环境**。首次初始化时若 OS 钥匙串不可用，随机 DEK 存在 `<data_dir>/credentials/.dek.key`，Unix 权限为 `0600`。后续继续使用该 DEK，每个进程首次使用时记录一条结构化警告。能同时读取 DEK 文件和密文的主体可以解密凭据，备份需按密钥材料保护。

旧版本的明文凭据可直接读取，读取不会触发迁移。要迁移凭据值，使用 `secret set` 或 `secret rotate` 重新写入 Vault 密钥，用 `plugin options set` 重新写入敏感选项。历史 Vault 指纹盐会继续使用，新的 Profile 会加密写入新盐。带版本前缀的文件如果损坏、解密材料丢失或认证失败，读取会报错。

备份时保留原 Profile 名称和绝对 `data_dir`，并单独保护环境主密钥、系统钥匙串 DEK 或 `.dek.key`。添加、移除或更换 `AGENTD_MASTER_KEY` 不会自动重新加密现有文件。切换密钥前保留可恢复的备份，并从可信来源在新 Profile 中重新写入凭据。

### 10.2 安装、审批与热重载

将 `trusted_binary_sha256` 设为从可信发布渠道取得的二进制摘要。本地构建时，用经过审核的构建产物计算并核准摘要。安装默认在当前 Profile 禁用插件。

```sh
agentd --profile personal plugin install bin/agentd-hook-secret-vault \
  --sha256 "$trusted_binary_sha256"
agentd --profile personal plugin inspect agentd-hook-secret-vault
```

比对安装后的摘要，把条目合并到 `~/.agentd/profiles/personal/config.yaml` 的现有允许列表，替换下例摘要并运行 `agentd --profile personal plugin verify`，确认状态为 `allowed`。守护进程若仍使用旧允许列表，按 §9.2 排空并重启以应用新配置。

```yaml
plugin_sha256_allowlist:
  agentd-hook-secret-vault: "<已核准的二进制 SHA-256>"
```

| 选项 | 配置 |
| --- | --- |
| `profile` | 密钥所属 Profile，显式设置为目标 Profile。 |
| `data_dir` | 留空时使用 `~/.agentd/profiles/<profile>`。Profile 配置覆盖了数据目录时，填写同一个绝对路径。 |
| `strict_mode` | 默认 `true`，显式引用的密钥缺失或越权时拒绝请求。 |
| `rewrite_prompt_mode` | 默认 `annotate_env`，在占位符旁标注环境变量名。选择 `keep_placeholder` 保留占位符原样。 |
| `auto_inject_tags` | 默认留空，仅按请求注入。配置逗号分隔的标签后，授权 Runtime 的 Run 会在启动时自动注入匹配项。 |
| `magpie_export_path` | 可选。设置后，启动 Run 时插件尝试刷新仅含元数据的 Magpie 规则文件。 |

```sh
plugin=agentd-hook-secret-vault
agentd --profile personal plugin options set "$plugin" profile=personal
agentd --profile personal plugin options set "$plugin" strict_mode=true
agentd --profile personal plugin options set "$plugin" rewrite_prompt_mode=annotate_env
# 按需配置，可用 options unset 清除
# agentd --profile personal plugin options set "$plugin" "data_dir=$data_dir"
# agentd --profile personal plugin options set "$plugin" auto_inject_tags=github
agentd --profile personal plugin enable "$plugin"
agentd --profile personal plugin reload "$plugin" --drain-timeout 30s
agentd --profile personal plugin inspect "$plugin" --live
agentd --profile personal plugin options list "$plugin"
```

确认预期摘要与选项已生效，旧代际按 §9.4 排空。后续调整选项时，重载并读回新代际。停用、升级与回滚沿用 §9 的步骤。

### 10.3 按 Run 使用与本地还原

```sh
agentd --profile personal run --runtime codex --secret github_token \
  '使用 {{agentd:secret:github_token}} 检查目标 PR。'
agentd --profile personal steer "$run_id" \
  '使用 {{agentd:secret:github_token}} 继续检查下一个 PR。'
agentd --profile personal watch "$run_id"
agentd --profile personal watch "$run_id" --reveal-secrets
```

`run --secret <name>` 可重复指定按别名申请注入的密钥。在 `run` 或 `steer` 使用 `--auto-vault-secrets` 时，CLI 会在发送请求到守护进程前，将已知密钥及识别出的常见凭据转成具名占位符，必要时先在本机入库。优先在命令行使用占位符，避免 Shell 历史与进程参数留存原文。追加输入应引用启动时已注入的密钥，需要新增密钥时启动新 Run。

插件通过 Runtime 进程边界注入授权值，提示词中使用环境变量名或 `{{agentd:secret:<name>}}`。命中已注册密钥的记录以具名占位符写入 SQLite WAL，ControlPlane 的 `full_redacted` 同步沿用脱敏记录。默认用 `watch` 核对占位符。仅在受信本地终端显式使用 `--reveal-secrets`，由 CLI 用本机 Profile 当前的密钥值还原显示。轮换后还原使用当前版本。

### 10.4 与 Magpie LLM 网关联动

```sh
agentd --profile personal secret export-magpie
agentd --profile personal secret export-magpie --out "$rules_file"
agentd --profile personal secret export-magpie --include-values --out "$private_rules_file"
```

默认导出占位符、环境变量名、Runtime 与域名规则等元数据。需要向受信本机 Magpie 提供明文映射时，显式指定 `--include-values` 与 `--out`。含值文件以 Unix `0600` 写入，存放在受限目录并避免纳入版本库。轮换后重新导出并更新网关规则。

agentd 负责 Profile 密钥库、Runtime 边界注入、WAL 与同步记录的具名脱敏，以及本地客户端还原。经 Magpie 转发的 LLM HTTP 请求由网关在出站边界应用脱敏规则，包括工具输出进入模型上下文的流量。

## 11. 编排 Worktree、模型供应商、Skill 与 MCP

本节命令需要包含 `v0.14.0` 增量契约和驱动的构建。CLI、守护进程和 Vault 插件使用同一 Profile。

### 11.1 工作区默认值与清理

在 Profile 的 `config.yaml` 中设置默认工作区模式及 Skill 搜索目录。请求准备工作区时，守护进程用 `default_workspace_mode` 补足未指定的模式，默认是 `git_worktree`，也可设置为 `local_dir`。单独使用 `agentd run --workdir` 会显式选择本地目录。默认的 `skills_dir` 是 `~/.agentd/skills`，多 Profile 部署可以分别指定各自的绝对路径。

```yaml
default_workspace_mode: git_worktree
skills_dir: /absolute/path/to/skills
allowed_workspace_roots:
  - /absolute/path/to/projects
  - /absolute/path/to/worktrees
```

```sh
agentd --profile personal run --runtime codex --local-worktree --workdir "$repo_dir" \
  --worktree-path "$new_worktree" --detach-head --worktree-cleanup on_success \
  '检查测试结果并汇报。'
agentd --profile personal run --runtime codex --reuse-worktree \
  --worktree-path "$existing_worktree" '检查当前变更。'
agentd --profile personal status "$run_id"
agentd --profile personal workspace-cleanup "$run_id" --delete-branch --json
```

- 本地仓库用 `--local-worktree --workdir`，远程仓库用 `--repo-url` 或 `--repo`。用 `--worktree-path` 指定目标路径，路径受 `allowed_workspace_roots` 约束。用 `--detach-head` 创建分离 HEAD 的 worktree。
- `--reuse-worktree` 使用已有 Git worktree，按 `--worktree-path`、`--workdir`（或 `--cwd`）、CLI 当前目录的顺序选择路径，清理由外部编排方负责。
- `--worktree-cleanup` 接受 `keep`（默认保留）、`on_success`（仅在 Run 成功终止后清理）或 `always`（Run 进入终态后尝试清理）。`--delete-branch-on-cleanup` 请求同时删除托管分支。对多轮常驻会话，可在单次 `agentd run` 中追加 `--close-after-turn`（首轮结束后空闲收口并触发 `on_success` 清理），或后续调用 `agentd cancel <run_id>`（加 `--complete-if-idle` 以保留成功终态，或 `--force` 强杀）主动结束 Run。
- `workspace-cleanup` 使用本机主令牌，适用于已终止且由 agentd 托管的工作区。`--delete-branch` 请求一并删除托管分支，`--force` 允许清理尚有未提交改动的托管 worktree。先在 `status <run_id>` 查看实际工作目录、托管状态和策略，再读取清理结果中的 `cleaned`、`branch_deleted` 和 `message`。

### 11.2 通过本机 Magpie 网关使用模型

`--provider-base-url`、`--provider-wire-api` 和可重复的 `--provider-header 'Key=Value'` 组成 Run 级 `ModelProviderConfig`。提供 URL 时，`--provider-id` 默认为 `custom`。API 类型接受 `openai_chat`、`openai_responses` 和 `anthropic_messages`，也可用连字符拼写。驱动通过单次 Run 的配置或进程环境应用供应商设置。

先启动 Magpie 为本机提供模型网关，从其模型目录选取可用的 `MAGPIE_MODEL`，并按 §10.2 启用 Vault Hook。以下覆盖四个驱动，可在允许的本地工作目录运行。OpenAI 兼容客户端的 base URL 带 `/v1`，Claude 使用网关根地址。[Magpie 网关接入文档](https://usemagpie.ai/docs/integrate)

```sh
gateway=${MAGPIE_GATEWAY:-http://127.0.0.1:3425}
model=${MAGPIE_MODEL:?请先从 Magpie 模型目录设置 MAGPIE_MODEL}
agentd --profile personal secret set magpie_key --env MAGPIE_API_KEY \
  --allow-runtime codex --allow-runtime claude --allow-runtime pi --allow-runtime opencode \
  --value-file "${MAGPIE_KEY_FILE:?请指定受限权限的网关密钥文件}"

run_magpie() {
  agentd --profile personal run --runtime "$1" --workdir "$PWD" --model "$model" \
    --provider-id magpie --provider-base-url "$2" --provider-wire-api "$3" \
    --provider-api-key-secret magpie_key '只输出 READY。'
}

run_magpie codex    "$gateway/v1" openai_responses
run_magpie claude   "$gateway"    anthropic_messages
run_magpie pi       "$gateway/v1" openai_chat
run_magpie opencode "$gateway/v1" openai_chat
```

`--provider-api-key-secret magpie_key` 将别名加入 Run 的 Vault 引用，并发送 `{{agentd:secret:magpie_key}}` 供 Hook 解析。也可单独使用 `--provider-api-key-env MAGPIE_API_KEY`，CLI 会读取本地环境变量，变量未设置或为空时会在提交 Run 前结束。

### 11.3 注入 Skill 与 MCP

```sh
agentd --profile personal run --runtime codex --workdir "$repo_dir" \
  --skill review --skill "$skill_package/SKILL.md" --skill "$inline_notes" \
  --mcp 'catalog=https://mcp.example.test/catalog' \
  --mcp 'formatter=stdio:local-mcp,--format,json' \
  '使用已注入的 Skill 检查当前改动。'
```

stdio 的命令使用 `name=stdio:command,arg1,arg2` 形式，例如 `--mcp 'formatter=stdio:local-mcp,--format,json'`。URL 形式用 `http://` 或 `https://` 指定服务端点。含逗号的参数可通过 `--mcp @servers.json` 传递。文件支持单条 ProtoJSON `McpServerSpec`、数组或具名配置，例如 `{"mcpServers":{"catalog":{"url":"https://mcp.example.test/catalog"},"formatter":{"command":"local-mcp","args":["--format","json"]}}}`。

`--skill` 接受含 `SKILL.md` 的目录、`SKILL.md` 文件、普通 Markdown 文件或 `skills_dir` 下的包名。裸包名在 `skills_dir` 中查找，引用当前目录下的包可写 `--skill ./review`。目录包可在 YAML frontmatter 中声明 `name` 和 `description`，普通 Markdown 以内联内容提交。启用工作区目录白名单时，目录包须位于 `skills_dir` 或获准的工作区根目录内。守护进程把 Skill 投影到工作区之外的临时目录，结束会话后清理。支持原生 Skill 的驱动接收路径，其余驱动通过系统指令获得索引。

## 12. 托管目录与工作区快照（v0.15.0）

在启动 daemon 前，将目录与传输限制写入对应 Profile 的 `config.yaml`。以下示例将快照存到已挂载的 NFS 或 K8s PVC。确保挂载在 daemon 进程内可见，且运行账号拥有写权限。每个 Profile 使用各自的目录。

```yaml
scratch_dir: /var/lib/agentd/personal/tmp
artifacts_dir: /mnt/agentd-backup/personal
allowed_artifact_hosts:
  - snapshots.example.com
max_snapshot_bytes: 268435456
```

`scratch_dir` 存放临时运行配置、Skill 投影和暂存文件，默认是 `<data_dir>/tmp`。`artifacts_dir` 是本地存储驱动的快照根，默认是 `<data_dir>/artifacts`。`max_snapshot_bytes` 按字节限制快照大小，默认 128 MiB。仅使用本地存储时，可将 `allowed_artifact_hosts` 留空。启用预签名传输时，填写允许的对象存储主机名。

支持持久化原生会话的 Runtime 使用 Profile 下的 `<data_dir>/runtime-sessions` 保存会话数据。启动时的临时目录清扫仅处理 `scratch_dir` 下的暂存内容。

### 12.1 盘点和清理

```sh
agentd --profile personal storage list --limit 50
agentd --profile personal storage list --status orphan --json
agentd --profile personal gc --older-than 168h --dry-run
agentd --profile personal gc --older-than 168h
agentd --profile personal storage list --include-cleaned
```

查看 `Disk`、汇总体积和警告，先以 `--dry-run` 核对待清理范围，再执行 GC。用 `storage snapshots --run "$run_id"` 查询快照 ID、分支、未提交改动标记和制品 URI。存储命令使用 Profile 的本机主令牌。

盘点将存储驱动中缺少 SQLite 快照记录的制品标记为 `orphan`。GC 按制品创建时间清理超龄孤儿。对启用了 `snapshot_before_cleanup` 的托管工作树，GC 在没有可用快照时先创建快照，失败时保留工作树并回报警告。

### 12.2 清理前存档与回退

```sh
agentd --profile personal workspace-cleanup "$run_id" --snapshot --json
agentd --profile personal workspace-restore "$snapshot_id" --to /srv/workspaces/recovered
agentd --profile personal run --runtime codex --restore-snapshot "$snapshot_id" \
  --snapshot-before-cleanup --worktree-cleanup on_success '从快照继续运行。'
```

对已终止的托管工作区，`workspace-cleanup --snapshot` 先存档再清理。记录返回的 `snapshotId`、`artifactUri` 和完整 `sha256`。还原路径由 daemon 使用，须属于获准的工作区根目录。在远程调用时，传入 daemon 主机上的绝对路径。对新 Run，`--restore-snapshot` 从已有快照启动，`--snapshot-before-cleanup` 在清理策略触发时保存新的快照。

### 12.3 对象存储和隔离环境转移

平台或编排层可生成短时有效的 S3、OSS 或兼容对象存储上传与下载 URL。Profile 的 `allowed_artifact_hosts` 是出网硬上限。该列表为空时，所有预签名 HTTP(S) 上传和下载均被拒绝。平台也下发非空白名单时，请求地址必须同时匹配两份列表。下载必须提供上传结果中的完整 SHA-256。若签名绑定了 HTTP 请求头，用可重复的 `--header 'Key=Value'` 传入对应的值。避免将签名 URL 或认证头写进工单和日志。

```sh
agentd --profile personal storage snapshot "$run_id" \
  --upload-url "$presigned_put" --logical-uri "$artifact_uri" --json
agentd --profile personal workspace-restore --to /srv/workspaces/recovered \
  --download-url "$presigned_get" --sha256 "$snapshot_sha256"
```

隔离环境可经批准的介质转移 `.tar.gz`。导出完成并通过 SHA-256 校验后，CLI 才发布目标文件。导入按顺序分块发送，默认每块 256 KiB，最终块由 daemon 验证归档摘要。

```sh
agentd --profile personal storage snapshot "$run_id" --out ./workspace.tar.gz
# 已有快照也可按 ID 导出
agentd --profile personal storage export "$snapshot_id" --out ./workspace.tar.gz
agentd --profile recovery storage import ./workspace.tar.gz --json
agentd --profile recovery workspace-restore "$imported_snapshot_id" --to /srv/workspaces/recovered
```

## 13. 轻量心跳、凭据隔离、个人并发与排障（v0.19–v0.22+）

### 13.1 轻量心跳模式（`--heartbeat-only`）
只需上报机器在线状态、运行时清单与总占用数时，请为该用途创建**独立 Profile**（避免影响已有编排连接）：

```bash
agentd connect https://cp.example.com/rpc --profile inventory --heartbeat-only --enroll-token "<once>"
agentd daemon run --profile inventory
agentd status --profile inventory
```

该模式固定 `local_sync_mode: off`、`remote_dispatch_mode: disabled`，并在入网与每次注册时协商服务端能力。切换模式或控制面地址前，先停止守护进程并执行 `agentd disconnect --profile inventory`，或新建 Profile。

### 13.2 macOS 登录钥匙串隔离与 `AGENTD_DISABLE_KEYRING`
在 macOS 上使用非登录 `HOME`（例如临时测试目录或隔离环境）启动 `agentd` 时，系统会自动跳过登录钥匙串，改用 Profile 私有 `0600` 凭据文件。Linux / Windows 或使用登录 `HOME` 的无人值守脚本可显式设置 `AGENTD_DISABLE_KEYRING=1`，并确保 `connect`、`daemon`、`disconnect` 进程保持一致。

### 13.3 在线并发上限与空闲常驻会话释放
- 个人独立节点（开启本机鉴权、未配置 `control_plane_endpoint` 且未设置 `AGENTD_MAX_CONCURRENT_RUNS`）可通过 `SetLocalConcurrency` 在线持久化调整 `max_concurrent_runs`（1–64），调低时不会中断已有任务。
- 本机多轮常驻会话完成一轮并进入 `IDLE` 后，会释放 `active_run_count` 与新启动准入名额；追问唤醒时重新检查准入。远端租约运行、未完成首轮的会话、活跃工具/子任务及待处理交互仍占用名额。

### 13.4 自动存储回收水位线与配置溯源
守护进程默认开启周期性存储回收（`auto_gc_enabled: true`，每 360 分钟执行一次，保留 14 天，容量水位线 5 GiB）；超水位线时额外执行一轮半期回收（最短保留 24 小时），并保护活跃 Run、在用工作区与待同步记录。排查配置覆写来源时执行：

```bash
agentd doctor --profile work --explain-config
agentd diag
agentd run inspect "$run_id"
```

## 14. Run 可靠性、Runtime 就绪度与守护进程运维（v0.18.0）

### 14.1 空闲看门狗与人工交互超时

```sh
agentd --profile personal run --runtime codex --user-questions host \
  --idle-timeout 120 --tool-idle-timeout 300 --interaction-timeout 90 \
  '检查变更，遇到需要人工决定的问题时暂停等待。'
```

- `idle_timeout_seconds` 对应 `--idle-timeout`，用于检测 Run 长时间没有活动。触发时可通过 `FAILURE_CODE_IDLE_TIMEOUT` 识别。
- `tool_idle_timeout_seconds` 对应 `--tool-idle-timeout`，给正在执行的工具单独设置空闲时间预算。工具较慢时可按需调大。
- `interaction_timeout_seconds` 对应 `--interaction-timeout`，为等待回答或审批设定期限。收到 `INTERACTION_REQUESTED` 时读取 `timeout_seconds`、`expires_at` 和 `timeout_action`。超时动作默认为 `deny`，协议也支持 `abort_run`。

三个 CLI 参数均以秒为单位。省略参数或传入 `0` 时由 daemon 和策略决定。控制面可通过 `PolicyGuardrails` 下发默认值，以及普通空闲和人工交互超时的上限。

### 14.2 心跳中的 Runtime 就绪度

在 Profile 配置中选择心跳探测级别与最短刷新间隔：

```yaml
heartbeat_probe_level: account
heartbeat_probe_interval_seconds: 60
```

`heartbeat_probe_level` 支持 `none`、`local`、`account` 和 `models`，默认 `local`。默认刷新间隔为 60 秒。`HeartbeatRequest.runtimes` 携带 Runtime 就绪度，控制面可结合 `RuntimeAuthState`、`probed_at` 和 `probe_error` 判断最近一次探测结果。Runtime 提供额度信息时，`quota_windows` 记录使用率、剩余额度、计量单位和重置时间。

在 daemon 主机上执行 `agentd --profile personal runtime list --level account`，从 `AUTH` 列查看 `authenticated`、`unauthenticated`、`not_probed` 或 `probe_failed`。

### 14.3 远程 Skill 包与应用回执

```sh
agentd --profile personal run --runtime codex \
  --skill-bundle "review@1.2.0=${skill_bundle_url}#${skill_bundle_sha256}" \
  '使用 review Skill 审查当前改动。'
```

`--skill-bundle` 可重复使用，格式为 `name=url#sha256` 或 `name@version=url#sha256`。归档可包含 `SKILL.md`、脚本和其他资源。daemon 按 §12.3 的制品传输限制从获准主机获取归档、校验 SHA-256 并按内容摘要缓存。SDK 调用方也可在 `SkillSpec.files` 中附带文件，并用 `executable` 标记需要执行权限的文件。

Run 状态及终态上报中的 `applied_skills` 记录实际使用的 Skill 名称、版本、摘要、来源、文件数和总字节数。检查 `agentd status "$run_id" --json` 可读取完整回执。

### 14.4 终态变更、结构化输出与崩溃后交接

```sh
agentd --profile personal run --runtime codex --output-schema @./result.schema.json \
  --strict-output-schema '检查代码并按指定格式输出结果。'
agentd --profile personal status "$run_id"
```

- 查看 `workspace_summary.diff_stats`，了解工作区清理前的文件改动数、增删行数和未提交变更标记。需要逐文件详情时读取 JSON 中的 `files` 与 `truncated`。
- `--output-schema` 接受内联 JSON 或 `@文件路径`，写入 `output_schema_json`。开启 `--strict-output-schema` 后，校验失败会令 Run 失败。通过 `structured_output` 读取校验结果和失败原因。
- daemon 重启对账后，通过 `recovery_handoff` 读取中断前的状态、工作区和工具活动，以及处置建议。分类包括 `clean_retryable`、`resumable_session`、`dirty_workspace` 和 `side_effects_unknown`。工作区有未提交改动或工具副作用无法确认时，按回执建议核对现场再决定恢复方式。

### 14.5 缓存回收、守护进程状态与日志

```sh
agentd --profile personal gc --older-than 168h --dry-run
agentd --profile personal gc --older-than 168h
agentd --profile personal daemon status --json
agentd --profile personal daemon logs --lines 200 --follow
```

GC 同时报告清理的托管 worktree、bare-repo 缓存和 Skill 缓存数量。执行前可通过 `--dry-run` 核对待清理范围。JSON 响应中对应 `pruned_worktrees`、`pruned_repo_caches` 和 `pruned_skill_caches`。

`daemon status` 同时查询系统服务与本地 API，显示端点、数据目录、日志路径以及在线 daemon 的版本、活跃 Run 数与控制面连接状态。即使 daemon 已停止，查询仍正常退出。脚本可读取 `reachable` 和 `service_status` 分别判断连接与服务状态。本地健康端点仍可访问时，`reachable` 可为 `true`，详细状态查询的错误会写入 `error`。

`daemon logs` 默认读取最近 100 行，`-n` 与 `-f` 分别是 `--lines` 与 `--follow` 的简写。使用 `--json` 时每行日志对应一个 `{"line":"..."}` 对象。默认文件为 `<data_dir>/logs/agentd.log`，可在 Profile 中用 `log_file` 覆盖。文件按 10 MiB 轮转，保留 `.1`、`.2` 两份备份。日志文件无法打开时，daemon 继续向原输出写日志。

### 14.6 Runtime 用量与网关账单

`UsageMetrics.input_tokens` 保留各 Runtime 协议的上报口径。Codex 上报的输入用量包含缓存命中，`cache_read_tokens` 是其中的子集。Claude、Pi 和 OpenCode 按未缓存输入上报，并在协议提供时单列 `cache_read_tokens` 与 `cache_write_tokens`。跨 Runtime 汇总前应按各协议口径换算。

计费和配额以中央 HTTP 网关的用量台账为准。请求取消、连接断开或进程退出时，上游可能已经处理并计费，Runtime 却还未收到最终用量。

Pi 的临时模型配置使用 `${AGENTD_PI_API_KEY}` 和 `${AGENTD_PI_HEADER_<N>}` 引用子进程环境，需要使用支持该模板语法的 Pi 版本。未配置密钥时，Pi 需要一个公开占位值来选择自定义模型，免鉴权端点应忽略该值。OpenCode 的临时模型配置和内联覆盖同样从子进程环境读取凭据。

## 15. 本地回环与回归验证入口速查

| 命令 | 验证范围 | 依赖 |
| --- | --- | --- |
| `make verify` | `lint-proto` + `version-check` + `check-drift` + `vet` + Go (`-race`) / TS / Java / 直连示例 | Go / Node / pnpm / Java 17 / Maven |
| `make test-direct-clients` | TS Connect 与 Java gRPC 双端回环及跨端事件续读 | Go / Node 24 / pnpm / Java 17 / Maven |
| `make test-native-loopback` | Codex、Claude、Pi 真实 CLI 隔离回环与 MCP/分叉验收 | 对应已安装 CLI（零线上推理额度） |
| `make test-opencode-loopback` | OpenCode v2 HTTP MCP Code Mode 与冷恢复 | 已安装 OpenCode CLI |
| `make test-sdk-loopback` | `dsh-native`、`kimi-native`、`qwen-native` 与可选 `cursor-sdk` 回环 | 对应环境变量指定可执行路径 |
| `make test-protocol-loopback` | `bottega`、`droid`、`muse` 与 `qoder`（未登录握手）回环 | 对应环境变量指定可执行路径 |
| `make test-probe-matrix` | Codex / Pi / Claude / OpenCode / Gemini 隔离探测矩阵 | PATH 中已安装 5 种 CLI |
| `make test-daemon-soak` | 隔离守护进程多任务并发、断连、审批及取消压测 | macOS / Linux |
| `make test-upgrade-local` | 本地标签升级、回放、Vault 轮换与回滚演练 | 本地 Git 标签与 Go 模块缓存 |
| `make docs-build DOCS_OUT=<dir>` | 双语 VitePress 文档站构建与全量死链/锚点检查 | Node / pnpm |
