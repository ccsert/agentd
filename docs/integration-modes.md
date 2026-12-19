# agentd 接入模式与一键入网方案指南

> 本文档面向任何希望接入 `agentd` 执行底座的上层控制面（研发协同平台、Spring Boot / Java 后台、TypeScript / Node 编排服务、桌面 IDE 与本地 CLI），系统说明 `agentd.v1` 支持的 **4 种标准接入模式** 与 **一键入网配对流程（`EnrollMachine` + `agentd connect`）**。

---

## 一、4 种标准接入模式总览

| 接入模式 | 拓扑与核心 RPC | 典型场景 | 关键能力保障 |
|---|---|---|---|
| **模式 1 · 平台远程托管（Outbound Tunnel）** | 宿主机主动出站连 `ControlPlaneService`：`RegisterMachine` → `Attach`（HTTP/2 双向流，受限代理自动降级 HTTP/1.1 `ClaimRuns` / `PushEvents` / `PollCommands`） | 网页/工单派单给个人或共享机器、跨机异构标签调度、团队实时围观、多轮 `Steer` / `Compact` / `Fork` 与跨同事接管 | `lease_epoch` 租约围栏、`held_run_ids` 认领对账、`RuntimeAuthState`/`QuotaWindow` 就绪上报、`RecoveryHandoff` 崩溃交接 |
| **模式 2 · 本地优先混合同步（Local-First Hybrid）** | 本地终端或 IDE 直连 `DaemonService`；后台经 `SyncLocalRun` + `PushLocalEvents` 同步脱敏流，经 `SyncCapabilityBundle` 拉取能力包与硬护栏 | 开发者本机运行 `agentd chat` 或 `run`，按 `correlation_ref` 关联平台对象；启用 `full_redacted` 且策略允许时，可用 `agentd share` 开启团队协作 | 本地 Run 无租约，离线 WAL 可续传，能力包可本地缓存 |
| **模式 3 · 并发多 Agent 同组协同（Workspace Group）** | `workspace_group` + `agent_visibility` + `GetRunDiff` + `CheckMergeWorkspaces` + `ApplyWorkspaceMerge` + 宿主 MCP 同组工具 | 复杂任务拆分子代理并行改代码，或双 Agent 同题对比，各自隔离在 `gitworktree` / Shadow Git 并做三方 `merge-tree` 冲突预检 | 原目录零 `.git` 污染、短期 Scoped Run Token 最小权限隔离、未提交改动 Diff 预检 |
| **模式 4 · 统一模型代供与结构化自动化** | `ModelProviderConfig` + `output_schema_json` / `strict_output_schema` + `diff_stats` | 按 Run 注入组织网关凭据，或在 CI 与评审中配置结构化输出 | 驱动能力、凭据隔离方式与实机验证范围详见 [Runtime 兼容性矩阵](runtime-compatibility.md) |

---

## 二、一键入网配对方案（`EnrollMachine` + `agentd connect`）

1. 控制面签发短时一次性 `enrollment_token`，供机器托管人运行 `agentd connect`。
2. CLI 校验命令行地址与本地参数，暂存候选配置，再调用 `EnrollMachine` 提交入网令牌与机器描述。
3. 控制面返回机器身份和后续使用的机器令牌，也可返回推荐策略、初始能力包及可选地址覆盖。地址留空时沿用已校验的命令行地址。非空地址通过校验后覆盖原地址，非法值会中止入网。
4. CLI 将机器令牌存入系统凭据存储或 Profile 本地凭据文件，原子替换 `config.yaml`，随后在 `state.db` 写入机器绑定与带版本号的初始能力包。
5. 运行 `agentd daemon run --profile work` 启用出站连接，或通过 `--install-service` 注册系统后台服务。已运行的守护进程需重启以加载变更。

### 轻量直连

只需节点在线状态与运行时清单时，选用独立 Profile。已有业务控制面的 Profile 保持原连接，由原控制面向需要状态的平台同步。

```bash
agentd connect https://cp.example.com/rpc --profile inventory --heartbeat-only --enroll-token "<once>"
agentd daemon run --profile inventory
```

`--heartbeat-only` 固定本地同步为 `off`、派单为 `disabled`，禁止跳过验证。新绑定默认探测本机安装清单（`local`），已有或显式指定的探测设置优先。请使用最终接入地址，轻量模式拒绝服务端改写地址或环境变量切换绑定。启动后用 `agentd status --profile inventory` 分别检查模式与连接状态。切换模式或控制面前先停止守护进程并解除绑定，或使用新 Profile。旧服务端可能已消费令牌，协商失败后确认服务端版本并重新签发。旧客户端不能用于轻量接入。

### 常用命令

```bash
# 1. 使用一次性令牌入网，并显式启用脱敏同步和隔离派单
agentd connect https://cp.example.com/rpc \
  --profile work \
  --enroll-token "<one_time_token>" \
  --local-sync full_redacted \
  --remote-dispatch isolated_only \
  --label os=macos --label role=backend

# 2. 若需开机自启，附加 --install-service
agentd connect https://cp.example.com/rpc --profile work --enroll-token "<once>" --install-service

# 3. 直接绑定机器令牌，默认向控制面执行一次 RegisterMachine 校验
agentd connect https://cp.example.com/rpc --profile work --machine-token "<machine_token>"
# 仅在需要离线配置时，给上面的命令追加 --skip-verify

# 4. 解除绑定并清除本机凭据
agentd disconnect --profile work
```

### 安全不变量
1. `enrollment_token` 在控制面必须**短时效（建议 10 分钟）、仅存哈希、单次原子消费**。
2. 换取到的 `control_plane_token` 仅绑定单个机器/Profile，由 `agentd` 写入 OS 钥匙串（无桌面环境降级 `0600` 凭据文件），**严禁写入 `config.yaml` 或日志**。
3. 显式 CLI 同步和派单选项优先于控制面的建议，其次使用 Profile 当前值或默认值（`off` 和 `isolated_only`）。`disconnect` 删除本地保存的令牌，默认同时清除配置文件中的地址。服务端令牌吊销由控制面处理。
4. 命令行地址及响应中非空的 `control_plane_endpoint` 均须是带主机的 HTTP(S) 基地址，不含用户名、密码、查询字符串、片段或内部空白。配置文件默认位于所选 Profile 目录，`data_dir` 可单独指定本地凭据文件与 SQLite 的存放目录。

---

## 三、多语言控制面接入检查清单

无论使用 **Go (`connect-go`)**、**Java 17+ (`grpc-java`)** 还是 **TypeScript (`connect-es`)** 实现 `ControlPlaneService`：
1. **入网与鉴权**：`EnrollMachine` 校验一次性入网令牌。其余 12 个 RPC 校验 `Authorization: Bearer <control_plane_token>`，并按凭据关联机器身份。[最小控制面示例](../examples/minimal-control-plane)仅供本地联调，生产控制面须实现真实令牌签发、校验和吊销。
2. **完整隧道双传输兼容**：支持 HTTP/2 `Attach` 双向流（Go 1.26 原生 `http.Protocols` 支持 h2c/TLS），同时实现 `ClaimRuns`/`PushEvents`/`PollCommands`/`Heartbeat` 保障受限代理下的 HTTP/1.1 降级。
3. **分布式不变量**：
   - 模式 1（`lease_epoch > 0`）：`PushEvents`、`RenewLease`、`AckCommand`、`CompleteRun` 严格执行 `lease_epoch` 围栏拒绝与 `(stream_id, seq)` 幂等去重；
   - 模式 2（`RUN_ORIGIN_LOCAL`）：`SyncLocalRun` / `PushLocalEvents` 无 Lease Fencing 干扰，通过 `correlation_ref` 关联业务对象，仅当本地开启 `COLLABORATION_MODE_SHARED` 且策略允许时才下发协作命令；
   - 能力包同步：`HeartbeatResponse.capability_bundle_version` 变更触发宿主机拉取 `SyncCapabilityBundle`。

字段语义见[协议规格](protocol-v1.md)，完整标志位见 [CLI 命令参考](cli-reference.md)，生成客户端见 [SDK 指南](sdk-guide.md)。

### 隔离测试和无交互的凭据存储

macOS 下使用独立 HOME 启动时，agentd 将其与登录账户的主目录对比。当两者不指向同一目录，或无法确认登录主目录时，跳过系统钥匙串。常规登录环境保持现有系统凭据后端。其他系统或使用登录 HOME 的自动化进程可显式设置 `AGENTD_DISABLE_KEYRING=1`。使用独立 Profile，并在 connect、daemon、disconnect 进程中保持相同设置。

禁用时不读取、覆盖或删除登录钥匙串内的新旧条目。控制面令牌使用独立 Profile 的私有文件（目录 0700，文件 0600）。Vault 和插件密钥继续使用原有加密存储，依赖既有系统密钥的密文在隔离模式下不可读取，不能用新密钥覆盖。运行自启服务时，请注意其环境可能与交互式终端不同。
