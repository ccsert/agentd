# agentd 外置插件模板

外置插件独立运行，通过本机 gRPC 提供对应服务。

| 文件名前缀 | gRPC 服务 | Magic Cookie | 插件键 |
|---|---|---|---|
| `agentd-driver-*` | [DriverPluginService](../../proto/agentd/v1/driver_plugin.proto) | `AGENTD_DRIVER_PLUGIN=agentd-v1-driver-spi` | `agentd_driver` |
| `agentd-hook-*` | [HookPluginService](../../proto/agentd/v1/hook_plugin.proto) | `AGENTD_HOOK_PLUGIN=agentd-v1-hook-spi` | `agentd_hook` |
| `agentd-workspace-*` | [WorkspacePluginService](../../proto/agentd/v1/workspace_plugin.proto) | `AGENTD_WORKSPACE_PLUGIN=agentd-v1-workspace-spi` | `agentd_workspace` |

- [Go Policy Hook](go-hook-policy/README.md) 演示准入、自动审批和终态审计。
- [Go Workspace Sandbox](go-workspace-sandbox/README.md) 演示目录准备、检查和清理。
- [声明式 Hook](../hooks.d/README.md) 演示 ProtoJSON stdio 接入。

以下为驱动模板。

| 模板 | Runtime ID | 示例能力 |
|---|---|---|
| [Go Echo](go-echo/README.md) | `echo` | 插话、排队、撤回、交互、游标回放、压缩、派生与会话分页 |
| [TypeScript / Node Echo](ts-node/README.md) | `ts-echo` | 动态加载 Protobuf、即时回显、游标回放 |
| [Python Echo](python-echo/README.md) | `python-echo` | 生成 Protobuf 绑定、异步 gRPC、游标回放 |
| [Go OAR Bridge](oar-bridge/README.md) | `oar` | 调用外部 NDJSON runner，保留原始记录并投影标准事件 |

## 握手与驱动会话

1. `agentd` 启动插件，为子进程设置上表中对应的 Magic Cookie。插件在接受连接前检查此值。
2. Node 和 Python 监听 `127.0.0.1:0`，绑定成功后在 stdout 输出一行 `1|1|tcp|127.0.0.1:<port>|grpc` 并刷新。Go 模板交由 [HashiCorp go-plugin](https://github.com/hashicorp/go-plugin/blob/v1.8.0/docs/internals.md) 完成握手。该库在 Unix 使用 Unix socket，在 Windows 使用回环 TCP。手工握手的插件应将诊断输出到 stderr。
3. 插件提供标准 `grpc.health.v1.Health`，包括 go-plugin 查询的服务名 `plugin`。健康状态在可接受请求时为 `SERVING`。Go 模板使用库自带的健康检查，Node 和 Python 同时实现 go-plugin 的 `Shutdown` 控制 RPC。
4. `GetPluginManifest` 宣告 Runtime ID，`ProbePluginRuntime` 报告安装状态和能力，`OpenPluginSession` 返回会话 ID、流 ID 和实际生效的能力。每个流的 `seq` 从 1 开始。订阅时从严格大于 `after_seq` 的记录开始回放，此后持续发送新记录。正常结束以 `RUN_TERMINAL` 收尾。宿主主动关闭会话时取消订阅，再发出 `ClosePluginSession`。缺少终态的意外断流会在宿主侧产生 `PROCESS_CRASHED` 终态。
5. 示例的回放记录只保留到会话关闭，并存在插件进程内存中。跨进程持久化和长期回放由 agentd 的记录存储负责。

## 安装与 SHA-256 白名单

将三类插件按上表前缀命名后安装到 `~/.agentd/plugins/`，也可以在配置中设置 `plugins_dir`。Windows 上编译出的 Go 插件可使用 `.exe` 后缀。三类插件共用 `plugin_sha256_allowlist`。白名单的键必须与安装文件的完整 basename 相同。

在 `~/.agentd/profiles/<profile>/config.yaml` 中加入实际摘要。例如安装 Go Echo 后，运行：

```sh
shasum -a 256 "$HOME/.agentd/plugins/agentd-driver-echo"
```

```yaml
plugin_sha256_allowlist:
  agentd-driver-echo: "<上一步输出的 64 位十六进制摘要>"
```

Linux 也可使用 `sha256sum`，PowerShell 可使用 `Get-FileHash -Algorithm SHA256`。启用非空白名单后，agentd 跳过所有未列出的文件。列出的候选文件摘要为空或不匹配时，加载失败。更新插件后计算并登记新摘要，再启动 agentd。

白名单以实际启动文件为校验对象。Node 和 Python 示例的被校验文件是 launcher。插件目录、launcher 引用的运行时和依赖安装目录应由可信账号维护，避免在守护进程运行时原地替换这些文件。握手 Cookie 用于识别宿主启动的子进程，TCP gRPC 示例面向可信的本机运行环境。
