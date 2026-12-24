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

The authorizer receives the machine ID and Authorization header on each machine RPC. Bind the token to that ID. `SetBundle` selects a versioned bundle for a machine or supplies a default with an empty machine ID. Publish a new version with empty entries to clear a bundle already cached on a daemon. `Bundle(machineID)` returns a deep copy of the effective bundle for a machine, falling back to the default (`""`) bundle when no override exists (or `nil` if neither is set).

`GetRun` returns a snapshot including pending interactions. A non-nil `Completion` can precede its terminal event. Check `CompletionReady` before advancing a workflow. It uses the same completion boundary as `WatchRun`, including lease expiry, cancellation before claim and startup failures without a stream.

### Fleet and Run snapshots

- `Machines()` returns a sorted snapshot of registered machines, including heartbeat `ActiveRunCount`, `Labels`, and `NodeResources` (host memory, CPU count, active/max sandbox containers, and supported OCI runtimes). `Machine(machineID)` looks up a single machine.
- `Machine.Online(now, staleAfter)` reports whether a machine has a recent heartbeat within the staleness window.
- `SelectSandboxMachine(req)` picks the best online machine matching required runtime/OCI runtime/labels, minimum available memory, and sandbox container headroom.
- `ListRuns()` returns a sorted snapshot of tracked Runs.
- Completed Runs are guarded against retroactive fencing when the same machine calls `ClaimRuns` again.

### Interactive remote commands

Call these helpers with a stable `commandID` and a context deadline. The returned `CommandResult` is the daemon receipt; retrying the same command ID and payload waits for the same result:

- `DeliverInput(ctx, runID, commandID, sender, input)` — send follow-up input (`NOW` / `AFTER_TURN` / `WHEN_IDLE` / `INTERRUPT`).
- `AbortTurn(ctx, runID, commandID, sender, reason)` — abort the active turn while keeping the session alive.
- `WithdrawInput(ctx, runID, commandID, sender, inputID)` — withdraw a queued input before dispatch.
- `CompactSession(ctx, runID, commandID, sender, instructions)` — request native context compaction.
- `AnswerInteraction(ctx, runID, commandID, sender, answer)` — answer a pending permission request or question.
- `CancelRun(ctx, runID, commandID, sender, reason, force)` — stop the Run (a cancellation receipt can precede terminal completion).

### Streaming and cursor-based polling

- `ReadRunEvents(runID, afterIndex, limit)` performs a non-blocking cursor read of contiguous buffered events.
- `WaitRunEvents(ctx, runID, afterIndex, limit)` long-polls until new events arrive, the Run completes, or the context expires (guarded against spurious waiter wakeups).
- `WatchRun(ctx, runID, callbacks)` replays contiguous records and then follows them live. Callbacks receive copies and run outside the kit lock. `OnComplete` waits for both the terminal report and its WAL frame. Startup failures explicitly marked with no event stream complete from the receipt alone. For older agents that omit this marker, read terminal state through `GetRun` if a watch reaches its deadline. Use bounded contexts for operators and consumers. Use `(stream_id, seq)` to deduplicate records across separate watches.

The kit stores state and acknowledges events in memory. A process restart replaces the lease epoch and fences old writes. Integrations needing durable control-plane acknowledgments must provide a durable protocol backend. The kit implements remote Run polling. The full reference example also illustrates HTTP/2 Attach and hybrid local sync.

## 中文接入说明

将 `Handler` 注册到应用的 HTTP 路由，使用 `Authorize` 校验机器身份和 Bearer 凭据。套件负责远程 Run 的轮询、Bundle、租约、命令和事件投影：

- **车队与任务快照**：`Machines()`、`Machine(machineID)`、`Machine.Online(now, staleAfter)`、`SelectSandboxMachine(req)` 与 `ListRuns()` 返回当前节点与任务快照，并实时跟踪心跳中的 `ActiveRunCount`、`Labels` 与 `NodeResources`（宿主机内存/CPU、活跃与上限沙箱容器数、可用 OCI 运行时），支持按资源余量筛选沙箱节点。同一机器已完成的 Run 在后续 `ClaimRuns` 中不会被误围栏。
- **远程交互控制**：`StartRun`、`DeliverInput`、`AbortTurn`、`WithdrawInput`、`CompactSession`、`AnswerInteraction` 和 `CancelRun`。为需要重试的 Run 和命令提供稳定 ID，并给等待操作设置截止时间。
- **能力包管理**：`SetBundle(machineID, bundle)` 为指定机器或默认（`""`）下发版本化能力包（新版本空条目可清除节点缓存）；`Bundle(machineID)` 返回生效能力包的深拷贝（无覆盖时回退默认能力包，未设置返回 `nil`）。
- **事件流与游标轮询**：`WatchRun` 负责回调式实时跟读；`ReadRunEvents(runID, afterIndex, limit)` 支持非阻塞游标拉取；`WaitRunEvents(ctx, runID, afterIndex, limit)` 支持长轮询等待新事件或终态（内置防虚假唤醒保护）。

轮询时请以 `GetRun` 的 `CompletionReady` 作为可交接信号。仅有 `Completion` 时，根事件流可能仍有缺口。套件在进程内保存并确认事件，重启会更换租约 epoch。需要持久回执时，控制面应提供持久化协议后端。若要清除节点已缓存的 Bundle，请下发具有新版本号的空 Bundle。
