# 桌面客户端接入 agentd

入口是 `agentd.dev/agentd/sdk/go/local`。宿主只连接指定 Profile 的 Unix socket 或 Windows 命名管道。一个应用实例为同一个 Profile 持有一个 Host，窗口共享它。每个窗口各自创建和关闭 Host 会导致创建者退出时关掉其他窗口还在使用的进程。

## 连接与关闭

```go
host, err := local.EnsureLocal(ctx, local.Options{
    Profile: "desktop",
    Executable: executablePath, // 受信任的 agentd 绝对路径
})
if err != nil {
    return err
}
```

- 未填 `Executable` 时只连接。自动启动要求专用的 personal Profile，使用默认数据目录，禁止自动启动 default。Profile 独立意味着本地历史和已保存授权也独立。不要把旧配置复制到专用目录。
- SDK 先读取本机凭据并调用 `GetStatus(skip_runtime_probe=true)`。仅端点或凭据文件不存在、连接被拒绝时尝试启动。凭据错误、Profile 不符和启动失败应原样反馈到诊断面板，日志中不要记录令牌。
- 子进程使用 `daemon run --profile desktop --local --listen auto --local-auth --workspace-grants --wait-for-lock 10s`。总就绪期限最多 15 秒，调用方可缩短。并发启动时会核对进程身份。已连接的旧版服务可能未开启动态授权，应读取 `host.Status.GetWorkspaceGrantsEnabled()`。
- 退出应用时用独立的超时上下文调用 `host.Close(ctx)`。借用方只关空闲连接。创建方等待子进程退出，超时后可以重试。不要删除锁、扫描 PID、改写配置或重启别的服务。

## 最小对话

[可运行的 Go 示例](../../../examples/go-local-chat/main.go) 包含服务关闭、错误处理和单轮回复。先在仓库根目录执行 `make build`。下例需要对应的运行时已经安装、登录且支持无人值守。示例会向选中的运行时真实发送消息。

```bash
go run ./examples/go-local-chat -agentd "$PWD/bin/agentd" -runtime "<运行时 ID>" "你好"
```

追加 `-project "/绝对项目路径"`、`-model "<模型 ID>"` 或 `-effort "<推理档位>"` 时，将参数放在消息之前。示例通过 `unattended` 拒绝需要人工确认的操作和问题。交互式客户端应使用符合用户选择的策略并响应交互事件。

下例假定应用已持有 `host`，并以 `local` 导入本包。首次 `Send` 创建任务，后续 `Send` 默认排在当前轮次之后。

```go
session, err := host.NewSession(ctx, local.SessionOptions{
    Runtime: selectedID,
    Directory: projectPath,
    Model: modelID,
    ReasoningEffort: effort,
    ApprovalMode: "ask",
    UserQuestionsMode: "host",
})
if err != nil {
    return err
}
if err := session.Send(ctx, prompt); err != nil {
    return err
}
for event, err := range session.Events(ctx) {
    if err != nil {
        return err
    }
    if event.Text != "" {
        appendAssistantText(event.Text)
    }
    if event.Interaction != nil {
        showInteraction(event.Interaction)
    }
    saveCheckpoint(session.Cursor())
    if event.Terminal {
        return event.Err()
    }
}
```

宿主实现文本渲染、交互面板和游标保存。每个会话只保留一个读者。用户作答后调用 `session.Answer(ctx, answer)`，向 `pb.AnswerInteractionCommand` 传入原始 `RequestId` 及用户选择。此处 `pb` 是 `agentd.dev/agentd/sdk/go/agentd/v1`。审批选择 `auto` 时 SDK 默认仍向宿主转交用户提问。驱动不支持所选策略时会报错。

## 项目和权限

- `Directory` 只传用户亲自选择且同意用于此次工作的绝对路径。不要使用模型输出或外部任务提供的未经确认路径。空值创建按任务隔离的临时目录，任务结束后回收。
- SDK 校验规范路径。启用动态授权时先检查现有权限，缺失时仅授予本进程使用权。重启后临时授权失效。只有明确要求记住项目才调用 `host.Grant(ctx, dir, true)`。撤销时把返回的 `grant.Root` 原样交给 `RevokeWorkspaceAccess`。最多登记 512 个根。
- 已有服务未开启动态授权时沿用服务配置。遇到 `errors.Is(err, local.ErrWorkspaceDenied)` 时向用户展示目录权限问题。不要改 YAML 或重启现有服务。授权仅控制工作区准入，无法隔离运行时进程对文件系统的访问。
- 需要 Git 工作树、插件工作区或定制 RunSpec 的调用方可以继续使用 `host.Client`。启动后通过 `host.Resume(ctx, local.Cursor{RunID: id})` 复用事件与命令处理。

## 运行时和模型

| 操作 | 客户端行为 |
| --- | --- |
| `host.Discover(ctx, visit)` | 每发现一个已安装的运行时就回调，旧服务回退到一元 RPC。渲染已到达的结果，单个驱动失败时保留其他项。 |
| `host.Runtimes(ctx)` | 按 ID 排序返回已安装的本机清单。允许同时返回部分结果与错误。 |
| `host.Models(ctx, selectedID)` | 只探测所选运行时。读取 `Models`、`DefaultModel` 和每个模型的 `ReasoningEfforts`。上游未报告的档位保持未知。 |
| `session.SetReasoningEffort(ctx, level)` | 空闲时请求修改，只在驱动确认后更新界面。 |

本机清单和模型结果分别允许复用 10 秒和 30 秒。强制刷新使用底层 `host.Probes` 并将 `MaxAgeSeconds` 置零。切换运行时时取消旧的模型请求。模型探测出错时仍可检查返回的描述符和目录状态。没有可用运行时 ID 时保留草稿并禁用发送，SDK 也会返回 `ErrRuntimeRequired`。

## 结束、重连与续接

- `event.Text` 仅包含主会话助手的增量回复。工具调用、推理、用量和子任务见 `event.Record`。每轮完成时 `event.TurnEnded` 为真，允许后续输入。一次性任务设置 `SingleTurn: true`。等待 `event.Terminal` 后用 `event.Err()` 核对执行结果。迭代器返回的错误表示订阅失败。
- 中止迭代只断开读取。应用关闭空闲任务用 `session.Finish(ctx)`，取消执行用 `session.Cancel(ctx)`。拒绝的命令会返回包含回执的 `*local.Failure`。需要主动插话时，通过 `SendInput` 显式选择驱动支持的投递模式。每条消息使用唯一 `InputId`，仅当原投递结果未知且需要重试同一条消息时才复用。
- 临时连接故障触发最多五次退避重连。SDK 只续读事件，绝不重发提示。游标在交付事件前推进，应用应在成功处理后再持久化。保存完整的 `RunID`、`StreamID` 和 `AfterSeq`。如处理失败，使用上次持久化的游标调用 `host.Resume(ctx, cursor)`。流不匹配或序号跳跃时返回 `ErrStreamMismatch`。
- 窗口重开时先恢复订阅。若之前收到问题但尚未回答，`session.PendingInteractions(ctx)` 从日志回读完整提示并复核未决状态，不推进当前游标。按请求 ID 合并显示，原有截止时间不变。
- 对已经结束的任务，`Resume` 可以回放历史。需要继续原生模型上下文时，使用 `NewSession` 指定 `ContinueRunID`、相同的运行时和原本的本机项目目录。SDK 检查原生会话句柄，并建立新任务和事件流。能否续接取决于驱动和上游是否仍保留原生会话。

## 显示会话状态

用 `session.Activity(ctx)` 直接获取当前阶段和按钮提示。若已经请求 `session.Status(ctx)` 或 `ListRuns`，直接读返回值的 `GetActivity()` 即可，无需追加 RPC。对于持续会话，`RUNNING` 与 `SESSION_PHASE_IDLE` 可以同时成立。此时 `CanSend` 为真，`CanInterrupt` 和 `IsGenerating` 为假。渲染发送按钮并在草稿为空时禁用。等待交互时优先显示审批或问答面板。旧节点缺少此字段时，`Activity` 返回 Unimplemented，调用方可用根轮次事件降级判断。
