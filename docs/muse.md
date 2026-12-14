# Muse Code 原生会话

选择 `muse`，每个会话启动一个 `muse serve` 进程，使用 [MSP](https://github.com/meta-models/muse-code-sdk) 的 stdio JSON-RPC。仅探测安装状态，不读取账号或发起推理。保留原生沙箱和工作目录信任检查，不变更用户的遥测与数据共享设置。调用者需自行核实账号的数据使用策略。

- 新建、恢复、分叉均核验工作目录、会话标识与审批模式。使用 `denyUnmatched` 拒绝未经授权的工具请求，只接受默认或 unattended。恢复失败不新建替代会话。
- 仅接受文本，每次一个活动轮次。以原生回执确认开始，以匹配的 turn/completed 为结束，取消发送 turn/interrupt。每个原生变更使用独立 UUIDv7。进程退出、协议损坏和积压会结束会话。
- 不支持额外模型提供商、推理档位、技能、系统指令、图片、结构化输出、独立排队和用户配置排除。
- 可选回环使用官方 CLI 的 echo 模型与隔离 HOME，无需真实账号。运行 `AGENTD_TEST_MUSE=/absolute/path/to/muse go test -race -count=1 -v ./internal/runtimes/muse`。

新会话与恢复支持按会话注入 stdio、Streamable HTTP MCP，需 `sessionMcp` 握手和必选服务的准入回读。分叉拒绝 MCP 覆盖，锁定策略、工具白名单均不支持。成功根轮次用原生 turnId 生成分叉锚点。插话需匹配当前轮次并获得原生确认。

官方 1.4.28 echo 已通过创建、恢复、按首轮分叉与清理。该版本拒绝显式 MCP 准入请求。故探测不声明 MCP 支持，只有实际返回准入名单的兼容服务才能启用。插话、取消和 MCP 回读仅完成协议夹具验证。
