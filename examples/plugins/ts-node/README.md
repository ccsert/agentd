# TypeScript / Node Echo 驱动

需要 Node.js 22+、npm 和 POSIX shell。安装过程会构建 JavaScript 和对应的 Protobuf 类型，并将契约复制到运行目录。从仓库根目录执行：

```sh
src=examples/plugins/ts-node
kit="$HOME/.agentd/plugin-kits/ts-node"
npm --prefix "$src" ci
npm --prefix "$src" run build
install -d "$kit" "$HOME/.agentd/plugins"
cp -R "$src/dist" "$kit/"
install -m 644 "$src/package.json" "$src/package-lock.json" "$kit/"
npm --prefix "$kit" ci --omit=dev
install -m 755 "$src/agentd-driver-ts-echo" "$HOME/.agentd/plugins/agentd-driver-ts-echo"
shasum -a 256 "$HOME/.agentd/plugins/agentd-driver-ts-echo"
```

在 Profile 的 `config.yaml` 中填入命令输出的摘要：

```yaml
plugin_sha256_allowlist:
  agentd-driver-ts-echo: "<64 位十六进制摘要>"
```

守护进程需要从 `PATH` 找到 `node`。若将应用部署到其他目录，在启动 agentd 前设置 `AGENTD_TS_PLUGIN_DIR`。完整配置说明见[插件开发指南](../README.md)。

`ts-echo` 回显初始提示和 `WHEN_IDLE` / `AFTER_TURN` 投递的文本，发送 `/finish` 结束会话。轮次会立即结束。插话、撤回和宿主问答返回明确拒绝。服务运行时用 `@grpc/proto-loader` 从随包提供的 `agentd/v1/driver_plugin.proto` 加载契约。
