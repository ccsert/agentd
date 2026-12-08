# Go Policy Hook

从仓库根目录构建并安装：

```sh
install -d "$HOME/.agentd/plugins"
CGO_ENABLED=0 go build -o "$HOME/.agentd/plugins/agentd-hook-go-hook-policy" ./examples/plugins/go-hook-policy
shasum -a 256 "$HOME/.agentd/plugins/agentd-hook-go-hook-policy"
```

将摘要加入 [插件白名单](../README.md#安装与-sha-256-白名单)。模板通过 gRPC 注册三个生命周期切点，默认失败策略为 `FAIL_CLOSED`，超时 5000 ms，优先级 10。

- `BeforeStartRun` 拒绝设置了 `policy_deny=true` 的运行，其余运行添加 `policy_checked=true`。可通过模板的 `systemInstructions` 字段配置追加指令。
- `EvaluateInteraction` 自动批准带有请求 ID 的 `approval`，条件是提示语完整匹配 `Run the read-only status check?`，或者运行上下文带有 `policy_read_only=true`。接入真实审批时，应由可信来源提供只读标记，并依据结构化操作权限判断是否批准。
- `AfterRunCompleted` 返回 `hook_audited=true` 和 `hook_terminal_state` 终态枚举名。
