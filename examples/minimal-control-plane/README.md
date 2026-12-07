# Reference control plane

This in-memory example runs on loopback and has unauthenticated admin endpoints. Run it on a trusted local machine. The daemon keeps its own WAL in SQLite. The example's queue, receipts, and event history last for the lifetime of the control-plane process.

From the repository root, start the control plane and then start the daemon in a second terminal.

```sh
make build
bin/minimal-control-plane
```

```sh
AGENTD_CONTROL_PLANE_ENDPOINT=http://127.0.0.1:17430 bin/agentd --profile example daemon run
```

The default control-plane address is `127.0.0.1:17430`. Set `AGENTD_CP_ADDR` to change it and use the corresponding daemon endpoint. Start the control plane with `--poll-only` to force the daemon onto the HTTP/1.1 polling path. Restart the daemon after switching modes to register with the new process.

## Console

Use `machines` to see each machine's installed runtimes and transport mode. The following example uses a machine with Codex installed and configured.

```text
dispatch codex --workdir=/absolute/path Write a short greeting
runs
watch <run-id>
steer <run-id> Make it one sentence
after <run-id> Add a closing line
interrupt <run-id> Start again with a different greeting
abort <run-id> Stop the current turn
cancel <run-id> End the run
fence <run-id>
quit
```

Replace `<run-id>` with the ID returned by dispatch. `watch` and `events` replay history and follow new records while the console accepts commands. `abort` interrupts a turn and `cancel` stops the run. `fence` retires its lease so that later writes from the old owner are rejected. Enable console input even when stdin is piped with `--interactive`. For dispatch options, use `--machine=<id>`, `--model=<name>`, or `--resume=<native-handle>` before the prompt. If a prompt begins with `--`, add a standalone `--` before it.

## HTTP

```sh
base=http://127.0.0.1:17430
curl -sS "$base/admin/machines"
curl -sS "$base/admin/runs" -H 'Content-Type: application/json' \
  -d '{"runtime_id":"codex","prompt":"Write a short greeting","workdir":"/absolute/path"}'
curl -sS "$base/admin/runs"
```

Set `run_id` to the dispatch response's `run_id`. The initial `lease_epoch` identifies the pending assignment. The lease deadline starts when a machine claims it. Run the follow request in a separate terminal to watch while issuing commands.

```sh
curl -sS "$base/admin/runs/$run_id/events"
curl -NsS "$base/admin/runs/$run_id/events?follow=1"
curl -sS "$base/admin/runs/$run_id/steer" -H 'Content-Type: application/json' \
  -d '{"content":"Make it one sentence","mode":"now"}'
curl -sS "$base/admin/commands/$command_id"
curl -sS -X POST "$base/admin/runs/$run_id/abort"
curl -sS -X POST "$base/admin/runs/$run_id/cancel"
```

Set `command_id` from the command response. The receipt gains a `result` once the daemon acknowledges the command. The `steer` endpoint accepts `now`, `after_turn`, `when_idle`, and `interrupt`. Use `POST /admin/runs/{id}/withdraw` with `input_id` or `POST /admin/runs/{id}/answer` with `request_id` and the answer fields for runtimes that support those operations. Dispatch also accepts `machine_id`, `model`, `native_session_handle`, and `user_questions_mode`.

Event history is a JSON array of Protobuf records. Follow returns one record per NDJSON line, starting from the beginning. For a daemon-reported completion, it waits for the terminal WAL record as well as the completion receipt. A duplicate sequence keeps the original record, and a missing sequence holds back the stream cursor. A lost assignment can be replayed with the same lease. Expiry and explicit fencing retire the run.

Runs synced from a daemon appear in the same run list and event endpoints with origin `RUN_ORIGIN_LOCAL`. For a completed local run in `full_redacted` mode, follow waits until the control plane receives the records through the final reported sequence. Active local runs can receive commands when they are shared, sync in `full_redacted` mode, and allow collaboration under the active policy. Command requests can include a `sender` object with `actor_id`, `display_name`, and `kind`.

`GET /admin/capabilities` returns the active capability bundle as Protobuf JSON or an empty object before the first update. Use `PUT /admin/capabilities` to replace it. Change `bundleVersion` on each update so daemons refresh it after their next heartbeat. The server fills in `updatedAt` when omitted.

```sh
curl -sS -X PUT "$base/admin/capabilities" -H 'Content-Type: application/json' \
  -d '{"bundleVersion":"1","policy":{"allowSharedLocalCollaboration":true}}'
curl -sS "$base/admin/capabilities"
```

## Direct client interop

With `bin/agentd daemon run --local` running, the Go, TypeScript, and Java examples can query the same daemon and compare the machine ID and probed runtimes.

```sh
go run ./examples/minimal-control-plane/go-direct-client status
go run ./examples/minimal-control-plane/go-direct-client probe
```

See the [TypeScript](../ts-direct-client/README.md) and [Java](../java-direct-client/README.md) examples for their setup and equivalent commands.
