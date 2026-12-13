# Host interaction recovery

## Supported policies

Codex, Claude, ACP, and managed Pi support host approval callbacks. The Cursor print driver rejects unsupported callback modes before starting a process. Pi cannot combine host approval with loading arbitrary user extensions. A rejected option produces a `failed_precondition` error carrying a `FAILURE_CODE_UNSUPPORTED_OPTION` detail.

Automatic handling of an ordinary operation should not create a pending host approval. Questions, sensitive input and upstream permissions are separate concerns. Unattended mode declines operations requiring confirmation. Only the active request can be answered. The kernel enforces the original deadline and rejects late answers from users or hooks.

## Multiple turns and evaluation under load

Return the opaque `request_id` received for the current run and stream. Built-in drivers assign distinct host IDs when a native ID is reused or a multi-question ID collides. Replay and resolution carry the same host ID. Retrying an earlier command returns its receipt. A new command targeting an old request cannot answer the next question.

Plugins reusing native IDs across turns must identify the turn. Older acknowledgements cannot close a newer request. An ambiguous new request ends the run with a policy error. Plugins should use distinct IDs for each interaction.

Each run may evaluate four interactions concurrently and queue another 64 when evaluation hooks are configured. Duplicate notifications for a pending request keep its original deadline. Manual answers remain available while waiting. The kernel checks the pending request before evaluation and again before delivery. Resolved, expired and sensitive requests cannot receive automatic approval. Overflow leaves the interaction with its host and existing timeout policy.

## Reconnect and retry

After reconnecting, inspect the pending requests using `GetRun`. Use `SubscribeEvents` with the last processed sequence to replay the original prompt. An existing pending request retains its deadline. Reuse the same command ID for a retry. A successful resolution retains the originating command ID and sender even when the driver emits its own resolution. Sensitive answers stay out of the receipt.

Polling uses a SQLite outbox reference to the redacted command result. Migration `0010_command_ack_outbox.sql` adds the reference without scheduling any historical results. The receipt is bound to the original machine and endpoint and sent with the original lease epoch. After a transient failure the daemon retries the result even if the run has already completed. An accepted, duplicate, fenced or permanently rejected result leaves the queue. GC can prune expired runs and events while retaining only the pending redacted results until delivery settles. Migration `0011_command_delivery.sql` backfills the original binding from pending entries only. Redelivery uses that binding even after the lease changes. Settled commands keep their binding until the deduplication record expires. Provisional cancellations during startup and messages received over Attach use their existing response paths.

## Verification

Run `go test -race -count=1 ./internal/chaos -run '^TestHost'` to exercise the actual drivers, temporary protocol peers, SQLite, local RPCs and an isolated polling control plane. The peers simulate single-turn and multi-turn requests without executing any proposed tool. No live model account is needed.
