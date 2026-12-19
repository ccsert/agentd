# 运行时模型目录探测

目录状态独立于安装与认证。探测发生在执行节点，禁止从模型列表、认证方式清单或默认模型反推登录状态。协议只增补字段，旧客户端可以忽略。探测结果不包含上游原始错误、参数、认证材料或本地路径等额外信息。

## 元数据

在 RuntimeDescriptor 末尾增加 model_catalog_state（17，ModelCatalogState）与 model_catalog_issue（18，ModelCatalogIssue）。旧节点均为 UNSPECIFIED，接收端不得推断为已成功返回空集合。

| 状态 | 含义 |
| --- | --- |
| NOT_PROBED | 普通本地安装检查（未显式请求 `catalog_only` 预览）、仅账号探测或未安装时没有请求目录。 |
| AVAILABLE | 成功取得非空的可识别模型列表。 |
| EMPTY | 上游明确返回合法空列表。 |
| PARTIAL | 有部分有效模型，另有分页、字段或请求失败，或只有来自配置等途径补充的模型。不保证完整性。 |
| FAILED | 尝试读取目录但失败，没有确认可用条目。 |
| UNSUPPORTED | 驱动明确不提供目录发现。 |
| STALE | 心跳在原有短期防抖期内保留上次结果，当前探测不能确认该列表。它不能在重注册时当成新鲜成功结果。 |
| UNKNOWN | 握手成功但无法确认是否支持目录，或旧插件未报告目录状态且没有模型。 |

issue 使用固定枚举。正常时为 UNSPECIFIED。其余值分别为 REQUEST_FAILED、TIMEOUT、INVALID_RESPONSE、NOT_REPORTED、TRUNCATED 和 HANDSHAKE_FAILED。未探测与不支持本身不算错误。失败时保留独立的已确认账号状态。模型返回成功也不掩盖账号错误。已有 probe_error 继续描述认证或总体探测错误。输出识别目录状态与问题类型，不依赖解析原始报错。旧插件有非空模型时仅表示获得列表，空列表仍标为未知。

## 驱动和时限

- Pi 的 get_available_models 失败、无模型字段或无效列表与返回 [] 分开处理。若已有明确的默认提供方，目录失败不得跳过独立账号检查。保留已确认的默认模型，不能用默认值伪造完整目录。
- Codex 保留已完成的分页，标出后续失败、重复游标和限页。Claude 根据 initialize 的 models 及后续补充信息区分未报告、空列表和可用目录。ACP 以握手扩展与原生发现的合并结果为准，明确的账号证据独立保留。Cursor 未对接目录时显示不支持。
- 心跳按驱动设置 15 秒预算，包含握手、账号、模型探测及子进程清理预留。注册表主动查询仍为每项至多 40 秒，空闲重连沿用 4 秒总预算。并发上限仍为 3。父级取消后不得写入旧批次结果。超时不能延长旧目录寿命。首次失败短期保留的模型标为 STALE，持续失败清空，不跨安装身份、注销或探测级别复用。已确认的 EMPTY 不标成可用目录。
- 验收包含独立账号与目录状态组合、心跳失效与恢复、旧元数据、CLI 可读及机器输出、子进程退出和协议兼容。外置插件可保留旧报文。不得改动 v1 的已发布字段编号或原有枚举值。

## 验证与排障

- `agentd runtime list --level models` 同时展示认证与目录状态。加全局参数 `--json` 后，`auth_state`、`model_catalog_state` 和非零 `model_catalog_issue` 为协议枚举编号。目录请求成功不代表可以使用账号。上下文窗口缺失时仍保留未知。
- `agentd doctor --deep` 只检查账号。诊断结果中的 `auth_state` 为可读名称，只有明确的已认证或未认证才输出布尔字段 `authenticated`。
- `make test-probe-matrix` 需要能在 PATH 中找到 Codex、Pi、Claude、OpenCode 和 Gemini。该显式测试使用独立临时目录和精简环境，设置本地代理地址以限制外部连接。不会提交推理任务。测试逐项检查探测时限、账号和目录状态，未安装、跳过、超时或探测失败时返回非零。空白账号下的合法空目录可以通过，输出保留实际数量。
- OpenCode 元数据命令优先使用独立模式，旧版不支持时兼容原命令。Gemini 内置预设的探测在成功握手后关闭输入，允许 CLI 完成项目索引写入并释放锁。取消时仍立即终止进程组。探测器不会自行删除 CLI 的锁。

### 界面快速读取

`ProbeRuntimesRequest` 与 `StreamRuntimeProbesRequest` 的 `catalog_only` 仅在显式 `PROBE_LEVEL_LOCAL` 与 `PROBE_LEVEL_MODELS` 级别生效，忽略 `PROBE_LEVEL_ACCOUNT` 与 `PROBE_LEVEL_UNSPECIFIED`（即使后者规范化为 `LOCAL`）。在 `MODELS` 级别下，支持此提示的驱动跳过独立账号、认证与配额补查，保留模型、默认选择、推理强度和上下文等目录元数据；取不到独立账号证据时认证状态为 `NOT_PROBED`，调用方不得据此认为已登录或退出，其他驱动和旧服务端可按原有方式完整探测。在显式 `LOCAL` 级别下，支持此提示的驱动可返回只读 `PARTIAL` 本地缓存预览（仅在 `installed=true`、无错误与问题码、非空列表且模型 ID 非空时保留，受 15 秒短 TTL 上限约束；不表示认证态或目录完整，其余情况回退 `NOT_PROBED`）。请求默认关闭，节点诊断、深度探测与心跳行为不变（`GetStatus`、`ProbeHeartbeat` 与远程心跳路径不设置 `catalog_only`）。结果按 `(runtime_id, level, catalog_only)` 严格区分缓存键，不与普通 `LOCAL` 或完整 `MODELS` 混用，`max_age_seconds=0` 仍然强制读取。
