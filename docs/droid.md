# Factory Droid 原生驱动

选择 `droid` 运行 `droid exec --input-format stream-jsonrpc --output-format stream-jsonrpc`。一个进程只服务一个会话。仅探测可执行文件，认证及模型清单保持未知。

- 新建使用 initialize_session，显式指定 normal 和 off，确认回读的权限模式、模型及推理档位后才发提示。恢复使用 load_session，要求现有 UUID、同一工作目录、匹配的配置及空闲状态。禁止静默新建。使用 CLI 现有的本地模型配置。
- 只接收文本。每次仅一个活动轮次，以 messageId 匹配 agent_turn_completed.turnId，透传文本、工具及主轮次用量。原生 interrupt_session 超时后关闭进程组。子任务归因不透明。
- 默认与 ask 请求单次宿主审批。显式 auto 仅可选择原生提供的 proceed_once。unattended 拒绝工具请求。未知回调和过期审批不放行。不支持排队、插话、提问、注入 MCP、技能、模型服务覆盖、结构化输出、配置隔离及分叉。系统指令只适用于新会话。
- 使用官方 Droid 1.33.0 的隔离测试通过临时 HOME 和回环模拟模型验证新建、文本及恢复。运行 `AGENTD_TEST_DROID=/absolute/path/to/droid go test -race -count=1 -v ./internal/runtimes/droid`。不使用真实账户。
