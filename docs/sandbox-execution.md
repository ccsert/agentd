# 容器内隔离执行与沙箱调度规格（`WORKSPACE_MODE_DOCKER`）

> **状态**：已实施（基于 `v0.22.0+` 协议增量扩展，严格遵循 `buf breaking` 向后兼容与 [AGENTS.md](../AGENTS.md) 微内核红线）
>
> **目标**：在不引入独立中心调度服务的前提下，将 `WORKSPACE_MODE_DOCKER` 升级为真正的**容器内隔离执行模式**（移除仅宿主机跑 Runtime 的旧伴生容器语义），使单台 `agentd` 具备多用户并发容器级强隔离、个人/团队共享目录组合挂载、跨容器会话冷恢复、主动预备/拉起 Runtime 与节点资源水位上报能力。

---

## 1. 背景与安全语义收敛

`agentd` 同时面向两类典型部署拓扑：

1. **单用户本机客户端**：`agentd` 运行在终端用户自己的电脑上，OS 登录账号天然是安全边界，重点是目录白名单、Git Worktree 防误改与交互审批（使用 `LOCAL_DIR`、`GIT_WORKTREE` 或 `EPHEMERAL` 模式）。
2. **多用户共享服务端节点**：多个业务用户共用部署在若干 Linux 宿主机上的 `agentd` 节点执行 Runtime。此时仅靠宿主机隔离目录无法阻止同 UID 下的文件系统越权、`/proc/<pid>/environ` 短期凭据互读与 CPU/内存互相拖死。

### 移除旧伴生容器语义

早期 `v0.4.0` 的 `WORKSPACE_MODE_DOCKER` 仅启动挂载工作目录的 `sleep infinity` 伴生容器，而内置 Runtime 仍跑在宿主机上——宿主机上的 Runtime 进程可绕过容器直接访问宿主机资源，难以由 `agentd` 约束。

自本规格实施起（Pre-1.0 契约收敛）：
- **彻底移除伴生容器模式**：只要选用 `WORKSPACE_MODE_DOCKER`，Runtime CLI 进程及其派生的全部子进程**一律在隔离容器内部以非 root 运行**；
- **零 `buf breaking` 破坏**：继续沿用 `WORKSPACE_MODE_DOCKER = 3` 与 `container_image` / `container_workdir` / `network_mode` 既有字段，不破坏三端 Wire 契约，只需同步升级 `internal/workspaces/docker` 与对应单测；
- **Fail-Closed 护栏**：未适配容器内执行的 Runtime 驱动在收到 `WORKSPACE_MODE_DOCKER` 请求时，启动前直接返回 `FAILURE_CODE_UNSUPPORTED_OPTION`，绝不静默降级回宿主机执行；
- 运维可在服务端节点 Profile 中配合 `PolicyGuardrails.require_isolated_runtime_for_remote: true` 与 `allowed_workspace_modes: [WORKSPACE_MODE_DOCKER]` 强制所有远端派发任务走容器内隔离执行。

---

## 2. 微内核解耦边界（`internal/spi` 与 `internal/core`）

遵循 [AGENTS.md](../AGENTS.md) 第 2、3 条红线，**`internal/spi` 与 `internal/core` 严禁直接依赖 Docker 实现或硬编码 `"docker"` 分支**：

1. **通用执行环境接口（`internal/spi`）**：
   - 定义可选接口 `spi.SandboxExecutor`（由支持沙箱内执行的 `WorkspaceProvider` 随 `PreparedWorkspace` 返回，并由 `core.Kernel` 透传至 `spi.OpenRequest.Sandbox`）：
     - `Workdir() string`：返回沙箱内规范工作目录路径（如 `/workspace`）。
     - `ResolveStaging(kind spi.SandboxStagingKind) (hostDir, sandboxDir string, err error)`：返回本次 Run 预分配的宿主机暂存路径与沙箱内可见路径（覆盖 `cfg`、`skills`、`session`、`tmp`）。
     - `StartProcess(ctx context.Context, spec spi.SandboxProcessSpec) (spi.ManagedProcess, error)`：在沙箱内以非 root 身份启动目标命令，返回标准 `Stdin` / `Stdout` / `Stderr` 管道、`Wait()`、`Terminate(grace)` 与 `CleanupState()`。
   - 定义可选接口 `spi.SandboxProvisioner`（供主动预备、镜像探测与孤儿清扫使用）：
     - `PrepareImage` / `PrepareStandby`：按镜像与策略预拉镜像或准备有界 TTL 空壳容器；
     - `ReapOrphans(ctx, activeContainerIDs)`：在 `Kernel.ReconcileInterruptedRuns` 阶段按 Profile 归属标签清扫上次崩溃遗留的孤儿容器；
     - `ProbeImageRuntimes(ctx, image, runtimeIDs)`：按镜像 Digest 缓存探测容器镜像内已安装的 Runtime 版本与能力。
2. **宿主模式零回退**：
   - 当 `req.Sandbox == nil`（`LOCAL_DIR` / `GIT_WORKTREE` / `EPHEMERAL`）时，所有驱动继续走原有的 `exec.CommandContext` + `internal/procgroup` 路径，零行为变化。

---

## 3. 协议扩展（`proto/agentd/v1` 向后兼容）

以下字段全部采用增量追加，严格通过 `make lint-proto` 与 `make check-breaking`：

### 3.1 `WorkspaceSpec` 容器沙箱与多挂载扩展（`common.proto`）

```protobuf
enum SandboxLifecycleMode {
  SANDBOX_LIFECYCLE_MODE_UNSPECIFIED = 0;
  // 每个 Run 独立容器，终态立即销毁（默认最安全）。
  SANDBOX_LIFECYCLE_MODE_PER_RUN = 1;
  // 同 Session 多轮复用同一容器，空闲超时自动销毁并保留磁盘目录与会话存储。
  SANDBOX_LIFECYCLE_MODE_PER_SESSION = 2;
}

message SandboxMount {
  string host_path = 1;      // 必须经 EvalSymlinks 校验落在 allowed_workspace_roots 内
  string container_path = 2; // 绝对 POSIX 路径，禁止覆盖保留系统路径与 /run/agentd
  bool read_only = 3;
}

message ContainerResourceLimits {
  int64 memory_mb = 1;
  double cpus = 2;
  int32 pids_limit = 3;
  optional bool read_only_rootfs = 4; // 省略时默认 true（安全只读）；显式传 false 启用可写 rootfs
}

message ContainerSandboxSpec {
  string container_runtime = 1;           // 可选 OCI 运行时，如 runc / runsc / kata
  ContainerResourceLimits limits = 2;
  repeated SandboxMount extra_mounts = 3; // 个人工作区 + 团队共享目录组合挂载
  SandboxLifecycleMode lifecycle_mode = 4;
  int32 idle_ttl_seconds = 5;             // PER_SESSION 容器空闲自动回收阈值
  string sandbox_scope_id = 6;            // 可选不透明隔离域标识，用于隔离 SessionStoreDir
  bool force_new_container = 7;           // 显式强制拉起全新容器，禁止复用既有会话容器
}
```

在 `WorkspaceSpec` 中增量追加 `ContainerSandboxSpec sandbox = 26;`。

### 3.2 策略护栏与动态沙箱镜像清单（`common.proto`）

- **`PolicyGuardrails`** 增量扩展：
  - `bool require_isolated_runtime_for_remote`：远程派发任务必须运行在提供 `SandboxExecutor` 的隔离沙箱中（拒绝宿主机直接执行 Runtime）。
  - `repeated string allowed_container_images`：允许使用的镜像前缀白名单（与 Profile 本地白名单取交集）。
  - `repeated string allowed_container_runtimes`：允许选用的 OCI 运行时白名单。
- **`CapabilityBundle`** 增量扩展：
  - `repeated SandboxImageProfile sandbox_images`（含 `image`、`default_runtime_ids`、`container_runtime`、`default_limits`）：允许控制面在不逐台改本地配置的情况下声明新沙箱镜像（仍须命中本机 Profile 运维白名单）。

### 3.3 主动拉起 / 预备 Runtime 与节点资源水位（`common.proto`、`daemon.proto`、`control_plane.proto`）

1. **主动拉起/预备原语**：
   - 扩展 `PrepareRuntimeRequest` 并新增控制面下行命令 `PrepareRuntimeCommand`（复用现有 `CommandEnvelope` 通道，无新增入站端口），支持可选参数：`runtime_id`、`container_image`、`container_runtime`、`count`（受 Profile 上限截断）、`ttl_seconds`、`pull_if_missing`。
   - 收到指令后，`agentd` 可按策略预拉镜像、准备有界 TTL 空壳容器或预备 Runtime 进程；到期未认领自动回收。
2. **节点资源与沙箱能力水位（`NodeResources`）**：
   - 在 `HeartbeatRequest` 与 `GetStatusResponse` 增量追加可选字段 `NodeResources node_resources`：
     - `memory_total_bytes`、`memory_available_bytes`、`cpu_count`（纯 Go 读取系统信息，`CGO_ENABLED=0`）；
     - `active_sandbox_containers`、`max_sandbox_containers`；
     - `supported_container_runtimes`（如 `["runc", "runsc"]`）。
   - `RuntimeDescriptor` 增量标注 `repeated string execution_targets`（如 `["host"]`、`["container"]`）与已验证的沙箱镜像摘要，供编排方透明识别宿主机与镜像内可用 Runtime。

---

## 4. 关键生命周期与挂载时机设计

### 4.1 预建每 Run 隔离暂存根（解决挂载时机问题）

Docker 容器启动后无法动态追加挂载。因此在 `WORKSPACE_MODE_DOCKER` 下，启动顺序明确收敛为：

1. **准入与策略合并**：完成权限校验、`PolicyGuardrails` 复验与 `BeforeStartRun` Hook（获取本次 Run 短期模型 Key 与锁定 MCP 令牌）。
2. **预分配本次 Run 隔离暂存根**（位于 `<scratch_dir>/sandboxes/<run_id>/`）：
   - `cfg/` → 挂载为容器 `/run/agentd/cfg`（用于驱动临时配置如 `models.json`、`opencode.json`、`mcp.json`）
   - `skills/` → 先完成 `materializeRunSkills` 写入该目录，再以 **只读** 挂载为容器 `/run/agentd/skills:ro`
   - `tmp/` → 挂载为容器 `/run/agentd/tmp`（并设为容器内 `TMPDIR`）
3. **解析隔离 `SessionStoreDir`**：
   - 严禁挂载 Profile 全局 `SessionStoreDir`。
   - 隔离域键 `scopeKey` 取值规则：若调用方提供 `sandbox_scope_id` 则按其规范哈希分区；否则默认按 `session_id` 哈希分区。
   - 宿主机落盘路径 `<data_dir>/sandbox-sessions/<scope_hash>/` → 挂载为容器 `/run/agentd/session`。
4. **准备主工作区与附加挂载**：
   - 主工作区（独立托管目录、Git 独立 clone 或白名单内 `local_path`）→ 挂载为容器 `container_workdir`（默认 `/workspace`）。
   - `extra_mounts`（如团队共享目录 `/data/teams/alpha` → `/shared:ro` 或 `:rw`）逐项校验白名单与符号链接后挂载。
   - 写互斥锁（`WriteConflictKey`）仅作用于主工作区路径；只读或显式共享的 `extra_mounts` 不阻塞同团队多用户并发执行。
5. **启动容器并执行 Runtime**：
   - 容器按配置的 `container_runtime`、非 root `user`、资源限制与网络配置启动；
   - 驱动通过 `req.Sandbox.StartProcess` 发起 `docker exec -i`，**敏感凭据仅通过 `-e KEY` 配合父进程环境注入（绝不写入命令行参数防宿主机 `ps` 泄漏）**，同时全部注册进内核 `Redactor`。
6. **终态清理、空闲回收与崩溃对账**：
   - `PER_RUN`：Run 终态（成功/失败/取消/超时）后立即 `docker rm -f <cid>` 销毁容器并清理 `<scratch_dir>/sandboxes/<run_id>`，宿主机工作区与隔离 `SessionStoreDir` 按清理策略保留或回收。
   - `PER_SESSION`：多轮对话进入 `IDLE` 且超过 `idle_ttl_seconds` 后，由受控内核协程终止 Runtime 并 `docker rm -f <cid>` 释放内存；下次携带 `native_session_handle` 追问时新建容器挂载同一目录与 `/run/agentd/session` 完成冷恢复。
   - **崩溃对账**：所有托管沙箱容器统一打标 `agentd.managed=true`、`agentd.owner=<profile_hash>`、`agentd.role=sandbox`、`agentd.run_id`、`agentd.session`；守护进程启动执行 `ReconcileInterruptedRuns` 时自动清理无主孤儿容器。

---

## 5. 五大主力 Runtime 适配与冷 `resume` 边界

首期容器内执行完整适配以下 5 个内置驱动（均为纯 stdio 协议）；其余未适配驱动收到 `WORKSPACE_MODE_DOCKER` 请求时在启动前 **fail-closed 返回 `FAILURE_CODE_UNSUPPORTED_OPTION`**，严禁静默退回宿主机执行：

| 驱动 ID / 协议族 | 容器内工作路径与配置映射 | 隔离会话持久化路径（`/run/agentd/session/...`） | 跨容器冷 `resume` 与实测说明 |
|---|---|---|---|
| **`codex`** | `cwd=/workspace`；临时 `config.toml` 与 Skill 路径映射至 `/run/agentd/cfg`、`/run/agentd/skills`；容器内禁用嵌套 bubblewrap（外层容器兜底），非 `auto` 审批模式自动提升为 `untrusted` + `approvalsReviewer=user` 确保审批回调生效 | `CODEX_HOME` & `CODEX_SQLITE_HOME` → `/run/agentd/session/codex` | 已在真实 Docker + 统一网关实测通过多租户隔离、审批回调、结构化输出与原生 `thread/resume` |
| **`claude`** | `cwd=/workspace`；`--mcp-config` 指向 `/run/agentd/cfg/...`、`TMPDIR=/run/agentd/tmp` | `CLAUDE_CONFIG_DIR` → `/run/agentd/session/claude` | 固定 `/workspace` 避免项目哈希漂移；已在真实 Docker（Go/TS/Java SDK）实测通过跨容器 `--resume`、常驻 `DeliverInput` 与 HTTP MCP |
| **`dsh-native`** | `cwd=/workspace`；继续遵守 `dsh` 只读预设与凭据边界 | `DSH_HOME` → `/run/agentd/session/dsh-native/<hash(/workspace)>` | 已通过沙箱路径映射与驱动协议单测；DeepSeek 云端实机对话待接入官方账号后复验 |
| **`pi`** | `cwd=/workspace`；`PI_CODING_AGENT_DIR=/run/agentd/cfg/pi`、`--skill` 映射至 `/run/agentd/skills`；双向映射 `/run/agentd/session/pi/*.jsonl` 句柄 | `--session-dir` → `/run/agentd/session/pi` | 已在 macOS 与 Linux x86_64 真实 Docker 实测通过跨容器冷 `resume` 与 `fork_session` |
| **`acp`**（含 `opencode`、`dsh`、`gemini`、`qwen` 等） | `cwd=/workspace`；`XDG_CONFIG_HOME=/run/agentd/cfg/acp`、`OPENCODE_CONFIG_CONTENT` 写容器路径 | `HOME` / `XDG_DATA_HOME` / `XDG_STATE_HOME` / `DSH_HOME` / `GEMINI_CLI_HOME` → `/run/agentd/session/acp` | `opencode` 已在真实 Docker 实测通过 `PER_SESSION` 热复用、`force_new_container` 替换与跨容器冷恢复 |

> `runsc`（gVisor）与 `kata` 运行时参数拼装与白名单护栏已由单测覆盖，生产启用前建议在安装对应运行时的 Linux 宿主机完成目标镜像实测。

---

## 6. 网络互通与安全基线

### 6.1 灵活可控的网络策略

为兼顾容器内访问模型网关、受管 HTTP MCP、Git 仓库、包管理源与内部服务的实际需要，网络策略由 Profile 运维配置主导，而非强制断网：

- Profile 配置 `sandbox.default_network`（默认 `bridge`，可改为运维创建的自定义 Docker 网络名或高敏离线用的 `none`）与 `sandbox.allowed_networks` 允许列表；
- 可选配置 `sandbox.allow_host_gateway: true`（为容器注入 `host.docker.internal:host-gateway` 以便访问宿主机侧代理或网关）；
- 支持运维在 Profile 中配置透传代理环境变量（`HTTP_PROXY` / `HTTPS_PROXY` / `NO_PROXY`，自动同步镜像小写 `http_proxy` / `https_proxy` / `no_proxy` 兼容各类 Linux 工具）与只读挂载企业自定义 CA 证书包（挂载至 `/run/agentd/certs/ca-bundle.crt:ro` 并自动注入 `SSL_CERT_FILE`、`NODE_EXTRA_CA_CERTS`、`GIT_SSL_CAINFO`、`CURL_CA_BUNDLE`、`REQUESTS_CA_BUNDLE`）；
- **跨租户网络防串底线**：始终禁止调用方传入 `container:<id>` 网络模式；`host` 网络默认拒绝（避免共享宿主机 `127.0.0.1` 回环监听端口），仅当运维在 Profile `allowed_networks` 显式放行时才允许。

### 6.2 容器安全与权限基线（Fail-Closed）

1. **非 root 与 UID/GID 对齐**：Profile 通过 `sandbox.container_user` 配置统一非 root `uid:gid`（默认跟随运行 `agentd` 的宿主机非 root UID:GID，或运维指定的统一服务账号如 `1000:1000`，**严格禁止 `0:0`**），确保宿主机目录、共享 NFS 卷与容器内进程三边权限一致。
2. **最小权限、只读根文件系统与容量上限**：强制 `--cap-drop=ALL`、`--security-opt=no-new-privileges:true`、`--pids-limit`、`--memory`、`--cpus`（超上限 fail-closed 拒绝）；`read_only_rootfs` 为 `optional bool`，默认开启 `--read-only` + `--tmpfs /tmp`（显式传 `false` 或 CLI `--sandbox-writable-rootfs` 可放开），仅主工作区、显式可写 `extra_mounts`、`/run/agentd/session` 与 `/run/agentd/tmp` 可写。并发建容器前通过原子占位严格守卫 `max_sandbox_containers`，满额时自动按“最早过期 standby → 最久空闲 `PER_SESSION`”顺序驱逐让位，不让闲置容器饿死活跃任务。
3. **零宿主机敏感凭据暴露**：严禁挂载宿主机 `~/.agentd`、`$HOME`、`/var/run/docker.sock`、宿主机 SSH/Git 凭据或全局 `scratch_dir`/`sessions/`；不向容器透传宿主机全量环境变量。
4. **可插拔强隔离引擎**：通过 Profile 配置 `sandbox.allowed_runtimes` 与 `sandbox.default_runtime` 支持一键切换 `runc`、`runsc`（gVisor，无需 KVM）或 `kata`（独立内核 MicroVM），无需改动上层业务协议。

---

## 7. Profile 配置参考（增量字段）

```yaml
sandbox:
  default_image: "registry.internal/agentd-runtime:latest"
  allowed_images:
    - "registry.internal/agentd-runtime:*"
  default_runtime: "runc"                  # 可切换为 runsc (gVisor) 或 kata
  allowed_runtimes:
    - "runc"
    - "runsc"
  default_network: "bridge"                # 允许 bridge / 命名网络 / none
  allowed_networks:
    - "bridge"
    - "none"
    - "agentd-shared"
  allow_host_gateway: false                # 为 true 时注入 host.docker.internal:host-gateway
  container_user: ""                       # 空值默认跟随宿主机当前非 root uid:gid；禁止 0:0
  max_memory_mb: 4096
  max_cpus: 4.0
  max_pids_limit: 512
  default_memory_mb: 2048
  default_cpus: 2.0
  default_pids_limit: 256
  max_sandbox_containers: 32
  default_session_idle_ttl_seconds: 300
  ca_bundle_path: ""                       # 可选企业 CA 证书包，只读挂载至 /run/agentd/certs/ca-bundle.crt 并注入 5 项 CA 环境变量
  proxy_env:                               # 自动大小写双向镜像
    HTTPS_PROXY: ""
    NO_PROXY: ""
```

---

- **统一网关零配置差异**：当 `RunSpec.model_provider.wire_api` 留空（`UNSPECIFIED`）且 `base_url` 填写统一网关根地址（如 `http://host.docker.internal:3425`）或标准 `/v1` 地址时，四大支持自定义网关的驱动会自动适配各自协议与路径（`claude` 自动走根地址 Anthropic Messages、`codex` 自动补 `/v1` 走 Responses、`opencode`/`pi` 自动补 `/v1` 走 Chat），业务方切换 `runtime_id` 无需修改网关配置。
- **官方非 root 沙箱镜像模板**：仓库内置 [examples/sandbox-image/Dockerfile](../examples/sandbox-image/Dockerfile) 与构建说明 [examples/sandbox-image/README.md](../examples/sandbox-image/README.md)，确保 CLI 安装在 `/usr/local/bin`（`0755`）、绝不放入 `0700` 的 `/root`，并开箱兼容 `--read-only` 与 `--cap-drop ALL`。

## 8. 实施拆分与验证门禁

1. **Phase 1（规格与契约）**：完成本规格文档与 [ROADMAP.md](ROADMAP.md) 更新；修改 `proto/agentd/v1/*.proto` 并通过 `make lint-proto && make check-breaking && make generate && make check-drift`。
2. **Phase 2（微内核 SPI、配置与对账）**：落地 `spi.SandboxExecutor` / `spi.SandboxProvisioner`、`internal/config` 沙箱配置校验、`internal/core` 隔离暂存根与隔离 `SessionStoreDir` 装配、心跳 `NodeResources` 采集与孤儿容器对账；全量通过 `internal/archtest`。
3. **Phase 3（Docker Provider 升级，移除伴生模式）**：在 `internal/workspaces/docker` 全面切换为容器内执行模式，落地 `extra_mounts`、自定义网络白名单、UID/GID、OCI runtime 切换、资源限额、`docker exec -i` 环境变量无泄漏注入、空闲回收与预备能力；同步更新 `architecture.md` / `operations.md` 并补齐假 CLI 单测与真实 Docker 测试。
4. **Phase 4（五大驱动与镜像内探测）**：适配 `codex`、`claude`、`dsh-native`、`pi`、`acp` 接入 `req.Sandbox`，其余驱动 fail-closed 拒绝；补齐按镜像 Digest 缓存的容器内 `Probe`。
5. **Phase 5（主动拉起原语与混沌验收）**：打通本机/控制面 `PrepareRuntime` 预备指令与动态沙箱镜像清单；新增专项混沌测试验证跨用户文件与 `/proc` 隔离、团队共享挂载并发、容器内孙进程强杀、空闲回收后冷 `resume`、`SIGKILL` 后孤儿容器清扫以及越权拦截，全部通过 `make verify && make build`。
