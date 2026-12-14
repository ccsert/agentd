# DSH 原生协议

显式选用 `dsh-native` 时，每个会话启动一个 `dsh --profile sdk` 进程，使用随 CLI 发布的 SDK JSON-RPC 插件。原有 `dsh` 继续使用 ACP。无需安装额外脚本。兼容性基线为 DSH 0.2.2-rc.1。

- 使用 `initialize` 校验服务身份，模型路由为 `deepseek-official`，缺省模型为 `deepseek-flash`。通过 `DEEPSEEK_API_KEY` 提供凭据。探测只报告安装情况，不推测登录状态。
- 将 DSH_HOME 放在 profile 的会话目录下，按工作目录分区。无持久目录时仅提供临时会话。恢复只接受当前分区中的 UUID，使用 `session/resume`，失败不创建替代会话。
- 通过 `session/prompt` 发送文字，不将文本解析成管理命令。只在空闲时接受后续输入。收到 messageId 表示入队，`session/wait` 完成并收到根轮次成功事件才结束，子任务及中间 idle 不触发完成。取消会终止该进程组。
- 投影助手消息、工具调用与结果、子会话链路和运行时报告的用量。仅统计本次连接的消息，不从提示词猜测用量。保留原生入站帧，交给内核统一脱敏。
- 固定使用 DSH 的 read-only 预设。默认、ask、auto_safe 将原生审批交给宿主，显式 auto 仅允许当前一次调用。unattended 拒绝审批与提问。宿主可以逐项回答原生提问，超时或取消不会授予许可。
- 暂不支持注入 MCP、自定义模型服务、系统指令、技能、附件、分叉及显式排除用户配置。需要 MCP 时仍选用 ACP 路径。不加载真实用户的现有 DSH_HOME 配置。

## 验证

`go test -race ./internal/runtimes/dsh` 覆盖协议映射、审批策略、过期拒绝、回调关联和不支持的选项。安装兼容版本的 DSH 后执行以下命令可额外验证真实插件。

```sh
AGENTD_TEST_DSH_EXECUTABLE="$(command -v dsh)" go test -race -count=1 -v ./internal/runtimes/dsh
```

回环测试为 CLI 设置临时 HOME、独立的 DSH_HOME、测试凭据和本机 Messages 模拟服务。模型响应触发一次原生 subagent 调用，检查工具结果、父子输出归属、用量和清理，再用相同句柄恢复第二轮。该测试不验证线上账号或计费。
