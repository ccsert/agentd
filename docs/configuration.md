# agentd Profile 配置参考

`agentd` 使用 `koanf/v2` 加载每个 Profile 的独立配置，默认配置文件位于 `~/.agentd/profiles/<profile>/config.yaml`。

配置加载优先级（从低到高）：
1. 内置默认值（`config.DefaultConfig`）
2. `config.yaml`（或 `--config` 指定路径）
3. `AGENTD_*` 环境变量（如 `AGENTD_LISTEN_ADDR`、`AGENTD_CONTROL_PLANE_ENDPOINT`、`AGENTD_LOG_LEVEL`）
4. CLI 命令行标志（如 `--listen`、`--local-auth`）

## 1. 基础与本地监听

| 字段 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `profile` | `string` | `default` | Profile 名称 |
| `data_dir` | `string` | `~/.agentd/profiles/<profile>` | Profile 私有数据目录（存放 `state.db`、`daemon.token`、`repos/`、`workspaces/` 等） |
| `listen_addr` | `string` | `127.0.0.1:17420` | 本机 `DaemonService` 监听地址，支持 `auto`（Unix UDS / Windows Named Pipe）、`unix://...`、`npipe://...` 或 `host:port` |
| `local_auth` | `bool` | `true` | 是否强制本机 API 使用 Profile 高熵 Bearer Token（`daemon.token`）。无鉴权时严禁监听非回环 TCP |
| `trust_tier` | `string` | `personal` | 信任等级：`personal` 或 `shared_isolated` |
| `max_concurrent_runs` | `int` | `4` | 本 Profile 最大并发 Run 数（最小为 `1`） |
| `labels` | `map[string]string` | `{}` | 上报给控制面的机器/Profile 标签，用于调度匹配 |
| `log_level` | `string` | `info` | 日志级别（`debug` / `info` / `warn` / `error`） |
| `log_file` | `string` | `<data_dir>/logs/agentd.log` | 守护进程轮转日志路径（10 MiB 轮转，保留 `.1`、`.2` 两份） |

## 2. 工作区、托管存储与仓库凭据

| 字段 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `default_workspace_mode` | `string` | `git_worktree` | 未显式指定工作区模式时的默认值：`git_worktree` 或 `local_dir` |
| `allowed_workspace_roots` | `[]string` | `[]` | 允许 `localdir`、`gitworktree` 与目录 Skill 包访问的绝对路径白名单（强制 `EvalSymlinks` 防穿越） |
| `scratch_dir` | `string` | `<data_dir>/tmp` | Profile 私有短命临时目录（驱动隔离配置、Skill 投影、暂存），启动对账时自动清扫崩溃残留 |
| `artifacts_dir` | `string` | `<data_dir>/artifacts` | `localfs` 制品存储后端根目录（可挂载 NFS / PVC / 容器卷） |
| `default_storage_driver` | `string` | `localfs` | 默认快照存储驱动名 |
| `max_snapshot_bytes` | `int64` | `134217728`（128 MiB） | 单个工作区快照归档最大字节上限 |
| `max_record_payload_bytes` | `int` | `262144`（256 KiB） | 流式原生帧 JSON、工具参数和结果 JSON、语义文本的单字段上限。`0` 使用默认值，显式上限至少为 `64` 字节 |
| `auto_gc_enabled` | `bool` | `true` | 守护进程运行期间自动执行存储回收 |
| `auto_gc_interval_minutes` | `int` | `360`（6 小时） | 首次和后续回收的等待时间，显式间隔至少 `1` 分钟，`0` 使用默认值 |
| `auto_gc_retention_days` | `int` | `14` | 常规回收保留天数，显式保留期至少 `1` 天，`0` 使用默认值 |
| `auto_gc_max_bytes` | `int64` | `5368709120`（5 GiB） | 托管目录容量水位线，`0` 仅按保留天数清理 |
| `allowed_artifact_hosts` | `[]string` | `[]` | 预签名快照与远端 Skill 包传输的出网主机白名单（默认空，fail-closed 防 SSRF；是不可被远端策略放宽的硬上限） |
| `repo_ca_bundle_path` | `string` | `""` | 可选私有 Git 仓库自定义 CA 证书文件路径 |

记录字段先完整脱敏，再将超限内容替换为 UTF-8 预览。JSON 预览包含截断标记、脱敏后的原字节数和预览内容。回放和订阅读取相同的限长记录，结构化终态摘要仍按现有规则生成。

自动回收先按保留期执行 `RunGC`，再统计 Profile 的制品、临时目录、裸仓缓存和托管工作区的文件逻辑大小。Skill 缓存计入制品目录，SQLite 文件独立处理。超过水位线时额外执行一轮回收，保留期缩短为原来的一半，最短保留 24 小时。两轮均保护活跃 Run、正在使用的工作区和待同步记录。SQLite 回收释放的页可复用，自动回收无需压缩数据库文件。水位线用于触发回收。

**Docker 容器内沙箱（`sandbox` 配置块）。** `WORKSPACE_MODE_DOCKER` 将已适配的 Runtime（`codex`、`claude`、`dsh-native`、`pi`、`acp`）直接运行在非 root 隔离容器内；`default_workspace_mode` 支持设为 `docker`。可在 Profile 配置的 `sandbox` 段声明 `default_image`、`allowed_images`、`default_runtime` / `allowed_runtimes`（`runc`、`runsc`、`kata`）、`default_network`（默认 `bridge`）/ `allowed_networks`、`allow_host_gateway`、`container_user`（禁止 `0:0`）、`default_memory_mb` / `max_memory_mb`、`default_cpus` / `max_cpus`、`default_pids_limit` / `max_pids_limit`、`max_sandbox_containers`、`default_session_idle_ttl_seconds`、`proxy_env` 与 `ca_bundle_path`。完整配置与安全约束见[容器内隔离执行规格](sandbox-execution.md)与[架构与安全边界](architecture.md)。

### 仓库授权和升级顺序

优先升级签发授权的控制面，再升级节点。旧的无范围 JSON、裸令牌或私钥无法直接用于仓库访问。将凭据按仓库和用途拆分，通过 `agentd secret set` 或 `agentd secret rotate` 从受保护的标准输入或文件写入当前 Profile。只在命令行中引用别名。切换前已创建且缺少绑定记录的工作树需要重新准备才能推送。

以下是授权字段示意。实际材料由凭据签发方提供，示例里的占位符和时间需替换。

```json
{
  "remote_url": "https://code.example.org/team/service.git",
  "purposes": ["write"],
  "write_refs": ["refs/heads/review/example"],
  "expires_at": "2026-12-31T12:00:00Z",
  "username": "git",
  "password": "<issued-value>"
}
```

- 读取授权使用 `"purposes": ["read"]`，省略 `write_refs`。短期 `run_cred:` 引用只供工作区准备读取，准备后移除。写入使用 Profile 的独立授权，精确列出完整分支。请在上游也限定实际权限和有效期。节点的本地使用期限不会撤销上游令牌。
- 使用 HTTPS 或 SSH。HTTP 仅可指向本机回环地址。SSH 使用 `ssh_private_key` 和 `ssh_known_hosts`，HTTPS 私有 CA 可用 `ca_bundle_pem`。仓库身份保留协议、路径大小写、SSH 账号和 `.git` 后缀，主机大小写、默认端口和结尾斜线统一处理。
- 授权到期、仓库不匹配、分支未列出或工作树归属变化时拒绝操作。清理、复用或变更 HEAD 后不能沿用先前的推送请求。

## 3. 扩展目录与插件白名单

| 字段 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `runtimes_dir` | `string` | `~/.agentd/runtimes.d` | 零代码声明式 ACP Runtime 清单目录（`*.yaml`；支持 `spec.capabilitiesOverride.disableMcp: true` 禁止注入 MCP） |
| `plugins_dir` | `string` | `~/.agentd/plugins` | 外置 `hashicorp/go-plugin` 插件目录（`agentd-driver-*` / `agentd-workspace-*` / `agentd-hook-*`） |
| `hooks_dir` | `string` | `~/.agentd/hooks.d` | 声明式 ProtoJSON stdio 生命周期钩子目录（`*.yaml`） |
| `skills_dir` | `string` | `~/.agentd/skills` | 裸包名 `--skill <name>` 的默认 Skill 包搜索目录 |
| `plugin_sha256_allowlist` | `map[string]string` | `{}` | 插件二进制文件名到 64 位十六进制 SHA-256 摘要的白名单；非空时严格 fail-closed |

## 4. 控制面隧道、混合同步与心跳探测

| 字段 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `control_plane_endpoint` | `string` | `""` | 远程控制面端点 URL；留空或启动时加 `--local` 则仅运行本机直连模式 |
| `heartbeat_only` | `bool` | `false` | 显式启用轻量注册与心跳模式（固定 `local_sync_mode: off`、`remote_dispatch_mode: disabled`，须经服务端协商确认） |
| `local_sync_mode` | `string` | `off` | 本地发起 Run 的异步上报模式：`off`、`metadata_usage`、`full_redacted` |
| `remote_dispatch_mode` | `string` | `isolated_only` | 远端派单工作区模式策略，可选 `disabled`、`isolated_only`、`allow_all` |
| `max_remote_concurrent_runs` | `int` | `0` | 远端派单独立并发上限（`0` 表示继承 `max_concurrent_runs`） |
| `heartbeat_probe_level` | `string` | `local` | 心跳携带的 Runtime 就绪探测深度：`none` / `local` / `account` / `models` |
| `heartbeat_probe_interval_seconds` | `int` | `60` | 心跳 Runtime 就绪度后台缓存刷新最短间隔（秒） |

## 5. 可选 OpenTelemetry 遥测（`telemetry`）

默认关闭；仅采集结构化指标与链路元信息，不导出对话明文或凭据：

| 字段 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `telemetry.enabled` | `bool` | `false` | 是否开启 OTLP/HTTP 导出 |
| `telemetry.otlp_endpoint` | `string` | `""` | OTLP/HTTP Collector 端点 |
| `telemetry.otlp_insecure` | `bool` | `false` | 是否允许明文 HTTP（仅限受信任内网/本机调试） |
| `telemetry.service_name` | `string` | `agentd` | OTel `service.name` 属性 |
| `telemetry.export_interval_seconds` | `int` | `15` | 指标导出周期（秒） |

## 6. 典型配置模板

### 纯本机开发（推荐默认）

```yaml
listen_addr: auto
local_auth: true
default_workspace_mode: git_worktree
allowed_workspace_roots:
  - /path/to/your-workspace
```

### 本地直连 + 控制面异步融合

```yaml
listen_addr: auto
local_auth: true
control_plane_endpoint: https://control-plane.example.com
local_sync_mode: metadata_usage
remote_dispatch_mode: isolated_only
max_concurrent_runs: 4
max_remote_concurrent_runs: 2
heartbeat_probe_level: account
heartbeat_probe_interval_seconds: 60
allowed_workspace_roots:
  - /srv/workspaces
allowed_artifact_hosts:
  - snapshots.example.com
```

## 7. 常用环境变量

| 环境变量 | 作用 |
|---|---|
| `AGENTD_ENDPOINT` | CLI 或直连 SDK 的默认守护进程地址 |
| `AGENTD_ADDR` | TS / Java 示例直连客户端优先读取的 TCP 端点覆盖（未设置时回退到 `AGENTD_ENDPOINT`） |
| `AGENTD_LOCAL_TOKEN` | 本机主 Bearer Token（覆盖自动读取 Profile `daemon.token`） |
| `AGENTD_RUN_TOKEN` | 短期 Scoped Run Token（仅限同组同伴感知只读/受控调用） |
| `AGENTD_CONTROL_PLANE_ENDPOINT` | 覆盖 `control_plane_endpoint` 配置 |
| `AGENTD_LISTEN_ADDR` | 覆盖 `listen_addr` 配置 |
| `AGENTD_LOG_LEVEL` | 覆盖 `log_level` 配置 |
| `AGENTD_MAX_CONCURRENT_RUNS` | 覆盖 `max_concurrent_runs`（设置时会锁定在线 `SetLocalConcurrency` 修改） |
| `AGENTD_AUTO_GC_ENABLED` | 覆盖 `auto_gc_enabled`（`true` / `false`） |
| `AGENTD_DISABLE_KEYRING` | 设为 `1` 时禁用 OS 钥匙串，用于隔离测试或无交互环境（macOS 下使用非登录 `HOME` 亦自动跳过系统钥匙串） |
| `AGENTD_MASTER_KEY` | 可选静态加密主密钥（32 字节 hex 或标准 Base64，优先于 OS 钥匙串与 `.dek.key`） |
| `AGENTD_LANG` | 默认 CLI 显示语言（`auto` / `zh` / `en`） |
| `NO_COLOR` / `CLICOLOR_FORCE` | 控制终端 ANSI 着色（`--color` 显式指定优先） |

个人独立节点（启用本机鉴权、未配置 `control_plane_endpoint` 且未被 `AGENTD_MAX_CONCURRENT_RUNS` 覆盖）可通过 `SetLocalConcurrency` 在线持久化更新 `max_concurrent_runs`（范围 1–64），无需重启活跃运行。

## 8. 排查配置来源

```sh
agentd doctor --profile work --explain-config
AGENTD_AUTO_GC_ENABLED=false agentd doctor --profile work --config ./config.yaml --explain-config --json
```

终端表格和 JSON 的 `config_provenance` 列出生效值与来源 `default`、`config_file` 或 `env`，并显示用于覆写的环境变量名。嵌套项和映射条目按点分键展示。URL 的用户名、密码、查询参数和片段会从展示值移除。
