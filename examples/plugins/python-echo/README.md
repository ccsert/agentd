# Python Echo 驱动

需要 Python 3.10+ 和 POSIX shell。Protobuf 绑定在安装时从本仓库的契约生成。从仓库根目录执行：

```sh
src=examples/plugins/python-echo
kit="$HOME/.agentd/plugin-kits/python-echo"
install -d "$kit" "$HOME/.agentd/plugins"
python3 -m venv "$kit/.venv"
"$kit/.venv/bin/python" -m pip install -r "$src/requirements.txt"
"$kit/.venv/bin/python" -m grpc_tools.protoc -I proto --python_out="$kit" --grpc_python_out="$kit" \
  proto/agentd/v1/common.proto proto/agentd/v1/record.proto proto/agentd/v1/driver_plugin.proto
install -m 644 "$src/server.py" "$kit/server.py"
install -m 755 "$src/agentd-driver-python-echo" "$HOME/.agentd/plugins/agentd-driver-python-echo"
shasum -a 256 "$HOME/.agentd/plugins/agentd-driver-python-echo"
```

在 Profile 的 `config.yaml` 中填入命令输出的摘要：

```yaml
plugin_sha256_allowlist:
  agentd-driver-python-echo: "<64 位十六进制摘要>"
```

若将应用部署到其他目录，在启动 agentd 前设置 `AGENTD_PYTHON_PLUGIN_DIR`。完整配置说明见[插件开发指南](../README.md)。

`python-echo` 回显初始提示和 `WHEN_IDLE` / `AFTER_TURN` 投递的文本，发送 `/finish` 结束会话。轮次会立即结束。插话、撤回和宿主问答返回明确拒绝。gRPC AsyncIO 实现允许会话在多个订阅者持续读取时继续接收请求。
