import { FailureCode, RunState, type FailureDetail } from "./gen/agentd/v1/common_pb.js";
import type { ObservedRun } from "./observe.js";

export type RunPhase = "unknown" | "idle" | "active" | "waiting" | "draining" | "terminal";
export type RunAdvice = "backfill" | "review_interaction" | "inspect_progress" | "reconcile"
  | "check_runtime" | "check_options" | "check_access" | "check_quota" | "check_workspace"
  | "review_policy" | "inspect_output" | "inspect_timeout" | "inspect_failure";

export interface RunDiagnosis {
  state: RunPhase | "incomplete" | "stalled";
  advice?: RunAdvice;
  idleMs?: number;
  failure?: FailureDetail;
}

function failureAdvice(code?: FailureCode): RunAdvice {
  switch (code) {
    case FailureCode.RUNTIME_NOT_INSTALLED: return "check_runtime";
    case FailureCode.UNSUPPORTED_OPTION: return "check_options";
    case FailureCode.AUTH_EXPIRED: return "check_access";
    case FailureCode.BUDGET_EXCEEDED:
    case FailureCode.RATE_LIMITED: return "check_quota";
    case FailureCode.WORKSPACE_BUSY:
    case FailureCode.WORKSPACE_ERROR: return "check_workspace";
    case FailureCode.HOOK_REJECTED:
    case FailureCode.POLICY_REJECTED:
    case FailureCode.COLLABORATION_DISABLED: return "review_policy";
    case FailureCode.OUTPUT_SCHEMA_INVALID: return "inspect_output";
    case FailureCode.TIMEOUT:
    case FailureCode.IDLE_TIMEOUT:
    case FailureCode.INTERACTION_TIMEOUT: return "inspect_timeout";
    case FailureCode.FENCING_REJECTED:
    case FailureCode.LEASE_EXPIRED:
    case FailureCode.RESUME_REJECTED:
    case FailureCode.RESUME_UNSAFE:
    case FailureCode.PROCESS_CRASHED: return "reconcile";
    default: return "inspect_failure";
  }
}

/** Advisory only. Call with an explicit wall clock (Unix milliseconds) or a
 * replay cursor's time. The SDK does not start timers, retry, or cancel runs. */
export function diagnoseRun(view: ObservedRun, clock: { nowMs: number; stallAfterMs: number }): RunDiagnosis {
  const { nowMs, stallAfterMs } = clock;
  if (!Number.isFinite(nowMs) || !Number.isFinite(stallAfterMs) || stallAfterMs <= 0) {
    throw new RangeError("Expected a finite observation time and a positive finite stall threshold");
  }
  if (view.terminal !== undefined) {
    const diagnosis: RunDiagnosis = { state: "terminal" };
    if (view.failure) diagnosis.failure = view.failure;
    if (view.terminal === RunState.UNKNOWN_RECONCILING) diagnosis.advice = "reconcile";
    else if (view.terminal === RunState.FAILED) diagnosis.advice = failureAdvice(view.failure?.code);
    return diagnosis;
  }
  if (view.hasGap) return { state: "incomplete", advice: "backfill" };
  if (view.phase === "waiting") return { state: "waiting", advice: "review_interaction" };
  if (view.phase !== "active" || view.lastProgressAtMs === undefined) return { state: view.phase };
  const idleMs = Math.max(0, nowMs - view.lastProgressAtMs);
  return idleMs >= stallAfterMs
    ? { state: "stalled", idleMs, advice: "inspect_progress" }
    : { state: "active", idleMs };
}
