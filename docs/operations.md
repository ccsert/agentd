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

单次本地 Run 可用 `run --sync-mode` 选择更低级别，实际范围受 Profile 和平台策略约束。`remote_dispatch_mode: disabled` 用于只需同步与能力下发的 Profile。`isolated_only` 是默认选项，平台派单必须使用 Worktree 或 Docker 工作区。`allow_all` 允许符合工作区白名单及平台策略的原地目录。远端并发上限为 `0` 时继承总上限。上例将远端限制为一个 Run，以保留本地执行容量。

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

Docker 工作区通过 `StartRun.spec.workspace` 选择 `mode: WORKSPACE_MODE_DOCKER`，设置 `container_image`、`container_workdir` 及所需的 `network_mode`（默认 `none`）。如需挂载本地目录，只使用临时工作区。此模式管理容器工作区，内置 Runtime 进程仍从宿主机启动。要隔离 CLI 的文件访问与钥匙串，应将守护进程和 Runtime 一起运行在独立 OS 用户、容器或 VM 中，避免挂载宿主机 HOME 和凭据目录。

## 5. Pre-1.0 升级与 GoReleaser 发布

升级现有实例前，逐个停止 Profile、等待排空，备份配置和 SQLite 状态（包括仍存在的 `state.db-wal`、`state.db-shm`），并保留旧二进制。在隔离 Profile 中用备份副本验证升级后，再启动实际实例并检查 `status`、`capabilities`、`runs`。需要回滚时使用旧二进制和升级前的对应备份。

`VERSION` 是单一版本事实源。`make version-check` 校验 Go、TS、Java 与 Java 示例的版本一致性。按发布目标选择下表中的版本命令，随后检查并提交同步后的版本声明。

| 命令 | 效果 |
| --- | --- |
| `make version-bump PART=patch` | 发布版递增补丁号。已有预发布后缀时只移除该后缀。 |
| `make version-bump PART=minor` | 递增次版本号并将补丁号归零。 |
| `make version-bump PART=dev` | 从发布版进入下一个 `0.x.0-dev`。已有预发布后缀时沿用当前次版本号。 |
| `make version-bump PART=release` | 移除预发布后缀。 |

1. 运行 `make version-check`、`make check-breaking` 和 `make verify`。兼容检查默认比较本地 `main`，也可用 `BREAKING_AGAINST` 指定已发布的 Buf 基线。运行 `make cross-build`，核对 `bin/cross-build/` 下的 macOS 与 Linux 各两种架构、Windows amd64 共五个目标。
2. 先用 GoReleaser v2 和 Syft 在干净的发布提交上执行 `goreleaser check` 与 `goreleaser release --snapshot --clean`。发布标签必须符合 `v0.*.*`，并与提交中的 `v$(cat VERSION)` 完全一致，可用 `make release-tag-check RELEASE_TAG="v$(cat VERSION)"` 预检。Pre-1.0 门禁要求主版本号保持为 `0`。
3. 推送已核验的标签后，发布工作流会重跑 `make verify`，由 GoReleaser 生成五个平台的归档、SHA-256 校验和、SPDX SBOM 以及包管理器清单。Homebrew cask 和 Scoop 清单的上传分别依赖 `HOMEBREW_TAP` 或 `SCOOP_BUCKET`，两者均需要配置 `PACKAGE_PUBLISH_TOKEN`。
4. 将同一发布的归档、`checksums.txt` 和对应的 `<归档名>.sbom.json` 下载到同一目录。在 Linux 执行 `sha256sum -c checksums.txt`，在 macOS 执行 `shasum -a 256 -c checksums.txt`。确认五个归档均通过校验，并各有一份同名归档对应的 SBOM。将下例的 `archive` 设为要核验的归档文件名，检查 SPDX JSON，按依赖审查要求核对包的版本、许可证和来源，再解压执行 `agentd version` 比对发布标签与 commit。文件命名见 [GoReleaser v2.20.5 SBOM 配置默认值](https://github.com/goreleaser/goreleaser/blob/v2.20.5/internal/pipe/sbom/sbom.go#L57-L82)。

   ```sh
   jq -e '(.spdxVersion | startswith("SPDX-")) and (.packages | type == "array")' \
     "$archive.sbom.json"
   ```
