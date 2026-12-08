# Go Echo 驱动

此示例用生成的 Go gRPC 服务实现全部插件 RPC。它使用 [共享 Go 入口](../internal/driverkit/server.go) 注册服务，让 HashiCorp go-plugin 完成握手与健康检查。

从仓库根目录执行：

```sh
install -d "$HOME/.agentd/plugins"
CGO_ENABLED=0 go build -o "$HOME/.agentd/plugins/agentd-driver-echo" ./examples/plugins/go-echo
shasum -a 256 "$HOME/.agentd/plugins/agentd-driver-echo"
```

把摘要填入 [插件白名单](../README.md#安装与-sha-256-白名单)。启动 agentd 后，运行 `agentd runtime list` 检查 Runtime ID `echo`。

- 打开会话时会回显 `RunSpec.prompt`，并在 `SESSION_OPENED` 中带上解析后的工作目录。
- `user_questions_mode: host` 时，发送 `/ask` 可保持当前轮次并请求宿主回答。此时 `NOW` 将文本注入当前轮次，`AFTER_TURN` 将输入放入内存队列，`WHEN_IDLE` 返回忙碌。可以撤回队列中的输入、回答请求或中止当前轮次。
- 空闲时发送 `/finish`（使用 `AFTER_TURN` 或 `WHEN_IDLE`）将写入成功终态并结束记录流。队列在插件退出时丢失。
- Go 加载器的端到端测试会从源码编译此示例，并通过真实 gRPC 会话执行上述操作。
- `CompactPluginSession` 接受已打开会话的压缩命令并返回 `DELIVERY_STATUS_STARTED`。Echo 将其作为协议演示，保留原有回放记录。
- `ListPluginSessions` 按 native handle 排序，可按工作目录筛选。将响应的 `nextCursor` 传入下一页请求，空游标表示已到末页。未指定正数 `limit` 时默认返回至多 50 条。
- 派生请求须设置 `forkSession` 和来源 `nativeSessionHandle`。Echo 分配独立句柄并从空历史开始，随后正常处理新提示词。
