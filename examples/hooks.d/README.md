# 声明式生命周期 Hook

将 [audit-hook.yaml](audit-hook.yaml) 放入 `~/.agentd/hooks.d/`，也可使用配置项 `hooks_dir` 指定目录。先实现并安装清单指定的可执行文件，或将 `spec.executable` 改为实际路径。配置 `sha256` 时填入该文件的 64 位十六进制 SHA-256 摘要。示例中的空字符串表示省略该项校验。

每次触发时，agentd 启动一次可执行文件，按数组传递 `args`，并通过环境变量 `AGENTD_HOOK_POINT` 提供当前生命周期切点。程序从 stdin 读取一个完整的 ProtoJSON 请求，在 stdout 输出一个对应响应后以状态码 0 退出。诊断信息写入 stderr。输出大小受宿主限制，超时或执行失败按 `failurePolicy` 处理。

请求和响应使用 [Hook Protobuf 契约](../../proto/agentd/v1/hook_plugin.proto) 中对应切点的消息类型。示例订阅 `AFTER_RUN_COMPLETED`，读取 `AfterRunCompletedRequest` 并返回 `AfterRunCompletedResponse`，例如：

```json
{"extraMetadata":{"hook_audited":"true"}}
```

其他切点分别使用 `BeforeStartRun`、`AfterWorkspacePrepare`、`BeforeDeliverInput` 和 `EvaluateInteraction` 对应的请求和响应类型。
