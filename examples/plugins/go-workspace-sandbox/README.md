# Go Workspace Sandbox

从仓库根目录构建并安装：

```sh
install -d "$HOME/.agentd/plugins"
CGO_ENABLED=0 go build -o "$HOME/.agentd/plugins/agentd-workspace-sandbox" ./examples/plugins/go-workspace-sandbox
shasum -a 256 "$HOME/.agentd/plugins/agentd-workspace-sandbox"
```

将摘要加入 [插件白名单](../README.md#安装与-sha-256-白名单)。可用 ProtoJSON 为 `RunSpec.workspace` 指定以下工作区：

```json
{"mode":"WORKSPACE_MODE_PLUGIN","pluginDriver":"sandbox-dir","pluginOptions":{"label":"example"}}
```

插件在 `AGENTD_SANDBOX_ROOT` 指定的目录下为每次准备创建独立子目录。默认根目录为系统临时目录下的 `agentd-sandbox-plugin`。部署时应将根目录配置为插件账号专用目录。提供 `label` 时，插件将其写入 `label.txt`。检查接口返回目录 basename，清理接口可重复调用，只接受根目录下的直接子目录路径。模板提供目录级隔离，进程隔离和资源限制由具体工作区实现提供。
