import assert from "node:assert/strict";
import test from "node:test";
import { create } from "@bufbuild/protobuf";
import { timestampFromMs } from "@bufbuild/protobuf/wkt";
import { ControlEventKind as C, SemanticEventKind as S, FailureCode, RecordEnvelopeSchema, RunState,
  observeRun, diagnoseRun } from "../dist/index.js";

function event(seq, kind, fields = {}, location = {}, semantic = false) {
  return create(RecordEnvelopeSchema, {
    seq: BigInt(seq), streamId: "s", runId: "r", nativeSessionId: "main", observedAt: timestampFromMs(1000 * seq),
    ...location, payload: { case: semantic ? "semanticEvent" : "controlEvent", value: { kind, ...fields } },
  });
}
function semantic(seq, kind, fields, location) {
  return event(seq, kind, fields, location, true);
}

test("late parent links, mixed path and native children, missing parent and cycles", () => {
  const child = (seq, id, parent, path) => semantic(seq, S.SUBAGENT_LINKED,
    { childSessionId: id, attributes: {parent_thread_id: parent} },
    { nativeSessionId: id, agentPath: path, spanId: path.at(-1) });
  const records = [
    event(1, C.SESSION_OPENED),
    child(2, "B", "A", ["b"]),
    child(3, "A", "main", ["a"]),
    semantic(4, S.SUBAGENT_LINKED, { toolCallId: "delegated" }),
    semantic(5, S.SUBAGENT_LINKED, { toolCallId: "nested" }, { agentPath: ["delegated"] }),
    child(6, "missing", "absent", ["n"]),
    child(7, "cycle1", "cycle2", ["x"]),
    child(8, "cycle2", "cycle1", ["y"]),
    child(9, "self", "self", ["z"]),
    child(10, "B", "A", ["a", "b"]),
  ];
  const { sessionTree } = observeRun([...records, ...records]);
  assert.equal(sessionTree.nativeSessionId, "main");
  assert.deepEqual(sessionTree.children.map(n => n.callId), ["a", "delegated"]);
  assert.deepEqual(sessionTree.children[0].children.map(n => n.childSessionId), ["B"]);
  assert.deepEqual(sessionTree.children[1].children.map(n => n.callId), ["nested"]);
  assert.deepEqual(sessionTree.unlinked.map(n => n.childSessionId).sort(), ["cycle1", "cycle2", "missing", "self"]);
  assert.doesNotThrow(() => JSON.stringify(sessionTree));
});

test("turn tools, native anchors and capabilities remain scoped after replay", () => {
  const other = { agentPath: ["A"], nativeSessionId: "child", turnId: "first" };
  const first = { turnId: "first" };
  const call = { toolCallId: "same", toolName: "run" };
  const records = [
    event(1, C.SESSION_OPENED, { capabilities: { supportsSteer: true } }),
    event(2, C.TURN_STARTED, {}, first),
    semantic(3, S.TOOL_CALL_STARTED, call, first),
    event(4, C.TURN_STARTED, {}, other),
    semantic(5, S.TOOL_CALL_COMPLETED, { ...call, isError: true }, other),
    event(6, C.TURN_ENDED, { forkAnchor: "not-root" }, other),
    semantic(7, S.TOOL_CALL_COMPLETED, call, first),
    event(8, C.TURN_ENDED, { forkAnchor: "opaque" }, first),
    event(9, C.CAPABILITIES_UPDATED, { capabilities: { supportsSteer: false, supportsForkAnchor: true } }),
    event(10, C.CAPABILITIES_UPDATED, { capabilities: { supportsSteer: true } }, other),
    event(11, C.TURN_STARTED),
    semantic(12, S.TOOL_CALL_COMPLETED, call),
    event(13, C.TURN_ENDED),
  ];
  const view = observeRun([...records.slice(0, 10), ...records]);
  assert.equal(view.phase, "idle");
  assert.deepEqual(view.turns.map(t => [t.turnId, t.startedSeq, t.endedSeq, t.forkAnchor, t.tools.map(a => a.status)]), [
    ["first", 2n, 8n, "opaque", ["succeeded"]],
    ["first", 4n, 6n, undefined, ["failed"]],
    ["11", 11n, 13n, undefined, ["succeeded"]],
  ]);
  assert.equal(view.tools.length, 3);
  assert.equal(view.capabilities.supportsForkAnchor, true);
  assert.deepEqual(view.capabilityHistory.map(c => [c.seq,c.capabilities.supportsSteer]), [[1n,true],[9n,false]]);
  assert.deepEqual(view.gaps, []);
});

test("diagnostic clock follows real progress, not heartbeats, and never stalls during approval", () => {
  const clock = { nowMs: 6000, stallAfterMs: 4000 };
  const records = [
    event(1, C.TURN_STARTED),
    semantic(2, S.ASSISTANT_TEXT_DELTA, { text: "progress" }),
    event(3, C.CAPABILITIES_UPDATED, { capabilities: { supportsSteer: true } }),
  ];
  const assess = () => diagnoseRun(observeRun(records), clock);
  assert.deepEqual(assess(), { state: "stalled", advice: "inspect_progress", idleMs: 4000 });
  const interaction = { interaction: { requestId: "approval" } };
  records.push(event(4, C.INTERACTION_REQUESTED, interaction));
  assert.equal(assess().state, "waiting");
  records.push(event(5, C.INTERACTION_RESOLVED, interaction), event(6, C.INTERACTION_REQUESTED, interaction));
  assert.deepEqual(assess(), { state: "active", idleMs: 1000 });
  records.push(event(7, C.RUNTIME_ENDED, { runState: RunState.FAILED }));
  assert.equal(assess().state, "draining");
  records.push(event(8, C.RUN_TERMINAL, { runState: RunState.SUCCEEDED }));
  assert.deepEqual(assess(), { state: "terminal" });
  assert.throws(() => diagnoseRun(observeRun([]), { ...clock, stallAfterMs: 0 }), RangeError);
  assert.throws(() => diagnoseRun(observeRun([]), { ...clock, nowMs: NaN }), RangeError);
});

test("partial stream tracks inclusive missing intervals and holds back stall diagnosis", () => {
  const clock = { nowMs: 100000, stallAfterMs: 2000 };
  const records = [event(3, C.TURN_STARTED), event(6, C.WARNING), event(6, C.WARNING), event(8, C.WARNING)];
  const view = observeRun(records);
  assert.deepEqual(view.gaps, [{fromSeq: 1n,toSeq: 2n}, {fromSeq: 4n,toSeq: 5n}, {fromSeq: 7n,toSeq: 7n}]);
  assert.deepEqual(diagnoseRun(view, clock), { state: "incomplete", advice: "backfill" });
  const untimed = event(1, C.TURN_STARTED);
  delete untimed.observedAt;
  assert.deepEqual(diagnoseRun(observeRun([untimed]), clock), {state:"active"});
  assert.equal(diagnoseRun(observeRun([event(1, C.TURN_STARTED), event(2, C.TURN_ENDED)]),clock).state, "idle");
});

test("terminal diagnosis uses root structured failures and always prioritizes reconciliation", () => {
  const clock = { nowMs: 6000, stallAfterMs: 1000 };
  const failure = { code: FailureCode.RATE_LIMITED, message: "timeout", retryAfterSeconds: 20, retryable: true };
  const records = [
    event(1, C.TURN_STARTED),
    event(2, C.WARNING, { failure }),
    event(3, C.RUN_TERMINAL, { failure, runState: RunState.FAILED }, {agentPath:["sub"]}),
  ];
  assert.equal(observeRun(records).failure, undefined);
  const failed = diagnoseRun(observeRun([...records, event(4, C.RUN_TERMINAL, { failure, runState: RunState.FAILED })]), clock);
  assert.equal(failed.advice, "check_quota");
  assert.equal(failed.failure.retryAfterSeconds, 20);
  const unknown = observeRun([...records, event(4, C.RUN_TERMINAL, { failure, runState: RunState.UNKNOWN_RECONCILING })]);
  assert.equal(diagnoseRun(unknown, clock).advice, "reconcile");
});

test("session open and a child with no start must not retire the active root turn", () => {
  const view = observeRun([
    event(1, C.TURN_STARTED, {}, {turnId:"t"}),
    event(2, C.SESSION_OPENED),
    semantic(3, S.TOOL_CALL_STARTED, { toolCallId:"child-call" }, {agentPath:["branch"]}),
    event(4, C.TURN_ENDED, {forkAnchor:"child-only"}, {agentPath:["branch"]}),
  ]);
  assert.equal(view.phase, "active");
  assert.equal(view.turns[0].endedSeq, undefined);
  assert.equal(view.turns[0].forkAnchor, undefined);
  assert.equal(view.turns[0].tools[0].callId, "child-call");
  assert.equal(view.turns[1].endedSeq, 4n);
});
