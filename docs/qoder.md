# Qoder SDK daemon

`qoder` 使用官方 qodercli 1.1.81 起的 SDK daemon v2，一个进程只打开一个会话。初始化要求 multi_session_v2、daemon_queries_v1、原生会话 UUID、默认权限回读和 get_settings 成功。仅使用 CLI 自有登录，私有握手与设置响应不进入事件流。未登录时返回 AUTH_EXPIRED。旧版 worker、预发布版和无效版本不启用。

接受空闲会话的文本投递、按原生 UUID 恢复、工具事件、宿主审批和 interrupt。仅显式 auto 可以自动批准正常工具请求，unattended 拒绝，其他控制请求默认拒绝。仅根结果结束当前轮次。暂不支持分叉、插话、MCP 注入、指定模型、系统指令、技能、额外凭据、配置隔离及结构化输出。真实 CLI 验收仅覆盖无登录握手，后续协议通过模拟子进程测试。
