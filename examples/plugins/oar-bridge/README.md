# OAR NDJSON 桥接驱动

本模板用 Apache-2.0 独立实现，将一个外部 OAR runner 的原始记录流接到 agentd。宿主每次打开会话时在解析后的工作目录启动一个进程。runner 可以用 OAR 的 `Session.rawEvents()` 为 stdout 提供 NDJSON，由部署者选择 OAR Runtime，并负责调用其 Prompt API 和会话释放。桥接器自带的 stdin 请求格式如下，runner 应自行适配该入口。参见 [OAR Record Stream 规格](https://github.com/botiverse/oar/blob/77c4e24997b6f445a6ab4ad516080e77973a5219/docs/spec/record-stream.md)。

从仓库根目录执行：

```sh
install -d "$HOME/.agentd/plugins"
CGO_ENABLED=0 go build -o "$HOME/.agentd/plugins/agentd-driver-oar" ./examples/plugins/oar-bridge
shasum -a 256 "$HOME/.agentd/plugins/agentd-driver-oar"

export AGENTD_OAR_COMMAND=/absolute/path/to/runner
export AGENTD_OAR_ARGS='["--runtime","my-runtime"]'
```

将摘要填入 [插件白名单](../README.md#安装与-sha-256-白名单)。`AGENTD_OAR_ARGS` 接受 JSON 字符串数组，并按参数数组直接调用 runner。agentd 的服务进程需要继承这两个环境变量。

runner 从 stdin 读取一行请求，随后收到 EOF：

```json
{"type":"prompt","inputId":"input-1","prompt":"hello"}
```

runner 将原始 OAR envelope 逐行写到 stdout，诊断写到 stderr，并在本轮结束后退出。一个最小原始记录形状如下：

```json
{"kind":"frame","sessionId":"native-1","agentPath":[],"spanId":"turn-1","seq":7,"body":{"type":"result","native":{"message":"hi"},"events":[{"kind":"turn_active","inputId":"input-1"},{"kind":"text_delta","text":"hi"},{"kind":"turn_ended","outcome":{"kind":"completed"}}]}}
```

桥接器将每行内容原样放入 `NativeFrame.raw_json`，只移除 NDJSON 的 LF 分隔符。可识别的同一帧事件紧随原始记录，按观测顺序映射为文本、可读推理、轮次开始或结束；未知事件保留于原始帧。OAR 的源序号也保留在原始帧中，agentd 流为每一条原始记录及投影分配独立、递增的序号。每行上限为 1 MiB（含分隔符），超过上限会报告失败。无效 UTF-8 以 `invalid_utf8_base64` 类型保留。

此模板仅运行打开会话时提供的一次提示。它保留来源提供的 `agentPath` 和原生会话、span 标识，以 `OPAQUE` 声明通用归因能力。它支持通过 agentd 中止 runner 或回收进程组，并明确拒绝新增投递、插话、撤回、resume、MCP 和宿主问答。成功终态需要 runner 正常退出且已有明确的根轮次完成证据。
