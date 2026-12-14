# Qwen Code 原生通道

选择 `qwen-native` 时，每个会话单独启动一个 Qwen Code SDK 进程。现有 `qwen` 继续使用 ACP。仅本机安装探测，不推断登录状态或模型列表。协议基线为 `@qwen-code/qwen-code@0.28.0`。

- 双向 stream-json 使用 `--channel=SDK`，新建或恢复 UUID。等待同一请求 ID 的 initialize 成功后再发送 user。assistant 文本、工具调用及 user 工具结果按块记录，result 才结束一轮。会话保留原生历史。未知令牌用量不估算。
- AFTER_TURN 忙时由本地 WAL 托管，最多 32 条待发送，可撤回。WHEN_IDLE 忙时拒绝。暂不支持 NOW 和 INTERRUPT 投递。Abort 清空排队并请求 interrupt，最多等 5 秒获得 result，超时关闭会话。初始化最多 30 秒。帧上限 8 MiB，事件积压或协议异常导致显式失败。
- 始终指定原生 default 审批。仅对 CLI 发出的 can_use_tool 请求处理授权，默认或 ask 交由宿主，unattended 拒绝，显式 auto 仅允许该次工具调用。未知控制请求拒绝。宿主需管理交互期限，否则驱动到期拒绝。宿主配置沿用 CLI 本机配置。
- 仅支持文本。未验证的配置包括 fork、结构化输出、自定义模型提供商、用户配置隔离、推理强度、系统指令、技能、MCP allowed_tools 及锁定策略，启动前明确拒绝。
- MCP 支持 initialize.mcpServers 的 stdio 与 Streamable HTTP，凭据只走 stdin，初始化请求只记录脱敏摘要。实际工具发现受 CLI 的网络、配置和启动期限影响。
- 验收使用 Go 协议子进程。设置 AGENTD_TEST_NATIVE_QWEN 指向固定版本 qwen 可执行文件时，额外使用临时 HOME 及本地模拟模型检查真实 CLI，不要求任何账号。

```sh
AGENTD_TEST_NATIVE_QWEN=/absolute/path/to/qwen go test -count=1 -race -timeout 55s -v ./internal/runtimes/qwen
```

本地验收覆盖首次运行与同一 UUID 恢复。每个会话先调用带 Bearer 的 HTTP 工具，再调用 stdio 工具。模拟模型发出完整工具名，测试验证 `system/init` 的工具发现、宿主逐次授权、工具 ID、结果回传及历史消息。CLI 可能只向模型暴露 `tool_search` 等入口，此测试不衡量真实模型的选工具能力。
