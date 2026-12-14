# Kimi 原生协议驱动

显式选择 `kimi-native` 才启动 Kimi Code 的 KAP 服务。原有 `kimi` 继续走 ACP。旧 CLI 或握手不兼容时提示使用 `kimi`，不会静默切换协议。

## 运行契约

- 驱动运行 `kimi web --json --host 127.0.0.1 --port 0`，独占子进程组和临时 HOME。只在启动消息中读取一次临时凭证，校验同源回环地址、KAP 1.0.0、服务身份和 WebSocket 能力，禁用 HTTP 代理与重定向。安装探测只检查本地版本，不证明模型已认证。
- 使用调用者提供的 OpenAI Chat 模型、地址及密钥，通过 Kimi 环境模型显式选择，并核对模型目录。启动后创建新会话并核对工作目录，订阅 main 收到确认后才允许提交文本。每次只接收一个活动提示，使用原生 prompt_id 取消。以主代理 turn.ended 为终态。子任务通过 child_agent_id 与 parent_tool_call_id 关联并单独订阅，子代理结束不结束主轮次。
- HTTP、启动消息与 WebSocket 帧均限制大小，启动和命令有超时；关闭、断流或启动失败须清理进程组及临时目录。任何错误都不回显握手凭证、原始响应或模型密钥。
- 首版限制为显式自动审批、无人值守文本。拒绝结构化输出、恢复、分叉、MCP 注入、自定义系统指令、用户配置继承、技能、图片、额外环境配置、推理强度和自定义模型请求头。KAP 服务只在本机运行，临时 HOME 不提供文件系统沙箱。

协议参考 [Kimi Code KAP schema](https://github.com/MoonshotAI/kimi-code/tree/main/packages/kap-server/schema)。验收覆盖本地模拟协议、真实 CLI 隔离握手与回环模型。

## 使用与验收

驱动接受 2.7.3 起的 2.x 稳定版，实际可用性由运行时握手决定。调用方设置 `approval_mode=auto`，对应 KAP 的 `permission_mode=yolo`，会自动执行工具。仅对可信工作目录启用。驱动提交提示前回读主代理模型与权限，不匹配时立即关闭。若运行中出现需要人工处理的原生交互，驱动结束会话。上下文窗口和用量仅取服务报告值。

普通测试使用本地 HTTP / WebSocket 模拟服务核验子代理、主轮次、提示取消和协议边界。下列可选测试使用调用者指定的官方 CLI 和临时目录，模型由本地 HTTP 模拟服务提供。开发验收使用 2.10.0。

```sh
AGENTD_TEST_KIMI_NATIVE=/absolute/path/to/kimi go test -race -count=1 -v ./internal/runtimes/kimi
```
