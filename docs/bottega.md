# Bottega 原生协议

`bottega` 通过 `bottega serve` 使用协议 1 的双向 JSON 行。仅使用外部已安装的 CLI。配置需显式设置 `approval_mode=auto`，模型为 Anthropic 模型 ID，提供 Anthropic Messages 地址和密钥。驱动使用独立 HOME 与 chat 应用，不向进程传入宿主账号。只在可信工作目录运行，独立配置不等于文件系统隔离。

- 初始化校验协议、模型、应用与指定的推理档位。只在相同工作目录、模型与服务端点下恢复原生句柄。缺少持久目录时只能新建临时会话。
- 文本对话使用 prompt，运行时插话使用 steer。仅确认对应请求后接受。取消使用 cancel，轮次以 turn_ended 为准。只有代理发给会话的 said 作为回答。用量按当前连接累加原生 step 记录，未报告时留空。
- 支持追加系统指令。暂不支持忙时排队、打断后发送、审批回调、附件、MCP、技能、结构化输出、分叉、用户配置继承和额外环境变量。
- 会话结束先请求 dispose，超时或异常均清理进程组。探测本机可执行文件，不推断认证状态。

使用临时目录和模拟 Messages 服务，指定 Bottega 0.3.0 后执行以下回环测试。

```sh
AGENTD_TEST_BOTTEGA=/absolute/path/to/bottega go test -race -count=1 -v ./internal/runtimes/bottega
```

输入文本上限 1 MiB，入站 JSON 每行上限 2 MiB，事件积压超限时显式失败。真实 CLI 回环覆盖插话、用量、跨进程恢复历史和取消，不使用线上模型。
