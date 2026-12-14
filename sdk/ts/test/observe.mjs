import assert from "node:assert/strict";
import test from "node:test";
import { create } from "@bufbuild/protobuf";
import { ControlEventKind as C, SemanticEventKind as S, RecordEnvelopeSchema, RunState, observeRun } from "../dist/index.js";

function record(seq, kind, fields = {}, path = [], semantic = false) {
  return create(RecordEnvelopeSchema, { streamId: "one", seq: BigInt(seq), agentPath: path,
    payload: { case: semantic ? "semanticEvent" : "controlEvent", value: { kind, ...fields } } });
}

test("root context, negotiated capabilities and resolved approvals survive replay", () => {
  const ask = { interaction: { requestId: "r" } };
  const events = [
    record(1, C.SESSION_OPENED, { capabilities: { supportsSteer: true } }),
    record(2, C.INTERACTION_REQUESTED, ask),
    record(3, C.INTERACTION_RESOLVED, ask),
    record(4, C.INTERACTION_REQUESTED, ask),
    record(5, C.CAPABILITIES_UPDATED, { capabilities: { supportsSteer: false } }),
    record(6, C.USAGE_REPORTED, { usage: { modelId: "a", contextWindowTokens: 128000n } }),
    record(7, C.USAGE_REPORTED, { usage: { contextWindowTokens: 32000n } }, ["nested"]),
  ];
  const view = observeRun([...events, ...events]);
  assert.equal(view.context.window, 128000n);
  assert.equal(view.capabilities.supportsSteer, false);
  assert.equal(view.hasGap, false);
  assert.deepEqual(view.pending, []);
  const next = observeRun([...events, record(9, C.USAGE_REPORTED, { usage: { modelId: "b", contextUsedTokens: 200n } })]);
  assert.equal(next.context.window, undefined);
  assert.equal(next.context.used, 200n);
  assert.equal(next.hasGap, true);
  assert.throws(() => observeRun([...events, { ...events[0], streamId: "two" }]), /one run/);
});

test("separate tool scopes, cancelled calls and driver exit from run completion", () => {
  const tool = { toolCallId: "t", toolName: "execute" };
  const events = [
    record(1, S.TOOL_CALL_STARTED, tool, [], true),
    record(2, S.SUBAGENT_LINKED, { childSessionId: "child", toolCallId: "a" }, [], true),
    record(3, S.TOOL_CALL_COMPLETED, { ...tool, attributes: { status: "cancelled" } }, ["a"], true),
    record(4, S.TOOL_CALL_COMPLETED, { ...tool, argumentsJson: "{}" }, [], true),
    record(5, C.RUNTIME_ENDED, { runState: RunState.SUCCEEDED }),
    record(6, C.RUN_TERMINAL, { runState: RunState.FAILED }, ["a"]),
  ];
  const view = observeRun(events);
  assert.equal(view.terminal, undefined);
  assert.equal(view.children[0].childSessionId, "child");
  assert.deepEqual(view.tools.map(x => x.status), ["succeeded", "cancelled"]);
  assert.equal(view.tools[0].argumentsJson, "{}");
  assert.equal(observeRun([...events, record(7, C.RUN_TERMINAL, { runState: RunState.SUCCEEDED })]).terminal, RunState.SUCCEEDED);
});

test("late child attribution enriches one edge, with status independent of parent completion", () => {
  const link = (seq, status, id) => record(seq, S.SUBAGENT_LINKED, {
    childSessionId: "child", toolCallId: id, attributes: status ? { status, parent_session_id: "parent" } : {},
  }, [id || "child"], true);
  const view = observeRun([link(1, "created", ""), link(2, "", "spawn"), link(3, "completed", "spawn")]);
  assert.equal(view.terminal, undefined);
  assert.deepEqual(view.children, [{agentPath: ["spawn"], callId: "spawn", childSessionId: "child",
    status: "completed", parentSessionId: "parent"}]);
});
