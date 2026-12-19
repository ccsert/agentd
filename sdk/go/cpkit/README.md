# Go control-plane kit

Import `agentd.dev/agentd/sdk/go/cpkit` to embed the remote Run protocol in a Go HTTP service. The daemon negotiates the polling transport. The application provides machine authentication, enrollment or pre-issued credentials, TLS configuration, and orchestration.

```go
kit, err := cpkit.New(cpkit.Config{Authorize: authorizeMachine})
if err != nil {
    return err
}
path, handler := kit.Handler()
mux.Handle(path, handler)

runID, err := kit.StartRun(&agentdv1.RunSpec{
    RunId: "stable-operation-id",
    RuntimeId: "codex",
    Prompt: "Summarize the checked-out project.",
}, "") // An empty target selects an available compatible machine.
if err != nil {
    return err
}
return kit.WatchRun(ctx, runID, cpkit.Callbacks{
    OnInteraction: queueForOperator,
    OnComplete: recordCompletion,
})
```

The authorizer receives the machine ID and Authorization header on each machine RPC. Bind the token to that ID. `SetBundle` selects a versioned bundle for a machine or supplies a default with an empty machine ID. Publish a new version with empty entries to clear a bundle already cached on a daemon.

`GetRun` returns a snapshot including pending interactions. A non-nil `Completion` can precede its terminal event. Check `CompletionReady` before advancing a workflow. It uses the same completion boundary as `WatchRun`, including lease expiry, cancellation before claim and startup failures without a stream. Call `AnswerInteraction` or `CancelRun` with a stable command ID and a context deadline. The returned `CommandResult` is the daemon receipt. Retrying the same command ID and payload waits for the same result. A cancellation receipt can precede terminal completion.

`WatchRun` replays contiguous records and then follows them live. Callbacks receive copies and run outside the kit lock. `OnComplete` waits for both the terminal report and its WAL frame. Startup failures explicitly marked with no event stream complete from the receipt alone. For older agents that omit this marker, read terminal state through `GetRun` if a watch reaches its deadline. Use bounded contexts for operators and consumers. Use `(stream_id, seq)` to deduplicate records across separate watches.

The kit stores state and acknowledges events in memory. A process restart replaces the lease epoch and fences old writes. Integrations needing durable control-plane acknowledgments must provide a durable protocol backend. The kit implements remote Run polling. The full reference example also illustrates HTTP/2 Attach and hybrid local sync.

## 中文接入说明

将 `Handler` 注册到应用的 HTTP 路由，使用 `Authorize` 校验机器身份和 Bearer 凭据。套件负责远程 Run 的轮询、Bundle、租约、命令和事件投影。使用 `StartRun`、`WatchRun`、`AnswerInteraction` 和 `CancelRun` 发起和跟踪任务。为需要重试的 Run 和命令提供稳定 ID，并给等待操作设置截止时间。

轮询时请以 `GetRun` 的 `CompletionReady` 作为可交接信号。仅有 `Completion` 时，根事件流可能仍有缺口。套件在进程内保存并确认事件，重启会更换租约 epoch。需要持久回执时，控制面应提供持久化协议后端。若要清除节点已缓存的 Bundle，请下发具有新版本号的空 Bundle。
