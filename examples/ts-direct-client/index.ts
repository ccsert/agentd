import { createConnectTransport } from "../../sdk/ts/node_modules/@connectrpc/connect-web/dist/esm/index.js";
import type * as SDK from "../../sdk/ts/src/index.js";

// The example reuses the SDK's installed dependencies. Node supplies process
// and fetch, and the example only needs these three members of process.
declare const process: {
  argv: string[];
  env: Record<string, string | undefined>;
  exitCode?: number;
};

function print(value: unknown): void {
  console.log(JSON.stringify(value, (_, v: unknown) => typeof v === "bigint" ? v.toString() : v));
}

function printReceipt(response: { result?: { accepted: boolean } }): void {
  print(response);
  if (!response.result?.accepted) process.exitCode = 1;
}

function controlPlaneUrl(value: string): string | undefined {
  const raw = value.trim();
  // Reject malformed authorities before URL parsing can silently repair them.
  const authority = /^https?:\/\/([^/]+)/i.exec(raw)?.[1];
  if (!authority || authority.includes("@") || authority.endsWith(":")
      || /[\s\\?#\p{Cc}]|%(?![0-9a-f]{2})/iu.test(raw)) return;
  const url = URL.parse(raw);
  if (!url?.hostname || url.port === "0") return;
  if (url.protocol === "http:" && !["localhost", "127.0.0.1", "[::1]"].includes(url.hostname)) return;
  return url.href.replace(/\/+$/, "");
}

async function enroll(sdk: typeof SDK): Promise<void> {
  const baseUrl = controlPlaneUrl(process.env.AGENTD_CONTROL_PLANE_URL ?? "");
  const enrollmentToken = process.env.AGENTD_ENROLL_TOKEN?.trim();
  if (!baseUrl) throw new Error("Expected an HTTPS or loopback HTTP base URL in AGENTD_CONTROL_PLANE_URL");
  if (!enrollmentToken) throw new Error("AGENTD_ENROLL_TOKEN is required");
  const requestedMachineId = process.env.AGENTD_MACHINE_ID?.trim() || crypto.randomUUID();
  // The control plane receives a one-time token, never the daemon's local bearer.
  const controlPlane = sdk.createControlPlaneClient(createConnectTransport({ baseUrl, useBinaryFormat: true }));
  const response = await controlPlane.enrollMachine({
    enrollmentToken,
    requestedMachineId,
    machine: { machineId: requestedMachineId, profileName: "ts-direct-client" },
    displayName: process.env.AGENTD_DISPLAY_NAME?.trim() ?? "",
  }, { timeoutMs: 15_000 }).catch(() => {
    // Remote error text may contain secrets. Never retry a single-use token here.
    throw new Error("EnrollMachine failed. Check enrollment status before retrying.");
  });
  const machineId = response.machineId.trim();
  const token = response.controlPlaneToken.trim();
  if (!machineId || !token || machineId.includes(enrollmentToken) || machineId.includes(token)) {
    throw new Error("Invalid EnrollMachine identity or credentials");
  }
  if (response.controlPlaneEndpoint.trim() && !controlPlaneUrl(response.controlPlaneEndpoint)) {
    throw new Error("Invalid control_plane_endpoint in EnrollMachine response");
  }
  print({ machineId });
}

function parseSeq(value: string): bigint {
  if (!/^[0-9]+$/.test(value)) throw new Error("after-seq must be an unsigned decimal uint64");
  const seq = BigInt(value);
  if (seq > 0xffff_ffff_ffff_ffffn) throw new Error("after-seq exceeds uint64");
  return seq;
}

async function main(): Promise<void> {
  const [action, id, ...args] = process.argv.slice(2);
  const content = args.join(" ");
  const allowed = ["status", "capabilities", "runs", "sessions", "probe", "enroll", "models", "run", "once",
    "events", "fork", "steer", "abort", "compact", "diff", "merge-check", "siblings"];
  if (!allowed.includes(action)
      || (["sessions", "run", "once", "events", "fork", "steer", "abort", "compact", "diff", "merge-check"].includes(action) && !id?.trim())
      || (["run", "once", "steer"].includes(action) && !content.trim())
      || (["enroll", "models"].includes(action) && id !== undefined)
      || (action === "events" && (args.length !== 2 || !args[0]?.trim()))) {
    throw new Error("usage: status | capabilities | runs [cursor] | sessions <runtime> [cursor] | probe | enroll | models"
      + " | run <runtime> <prompt> | once <runtime> <prompt> | events <run-id> <stream-id> <after-seq> | fork <source-run-id> [prompt]"
      + " | steer <run-id> <message> | abort <run-id> [reason] | compact <run-id> [instructions]"
      + " | diff <run-id> | merge-check <run-id>... | siblings [run-id] [group]");
  }

  // The SDK emits JavaScript for Node. Its source supplies the types even
  // when the SDK hasn't been built yet.
  const sdkURL = new URL("../../sdk/ts/dist/index.js", import.meta.url);
  const sdk: typeof SDK = await import(sdkURL.href);
  if (action === "enroll") return enroll(sdk);
  const { createDaemonClient, ControlEventKind, DeliveryMode, ProbeLevel, RunState, WorkspaceMode } = sdk;
  const addr = process.env.AGENTD_ADDR || process.env.AGENTD_ENDPOINT || "127.0.0.1:17420";
  const baseUrl = addr.includes("://") ? addr : `http://${addr}`;
  const token = process.env.AGENTD_LOCAL_TOKEN?.trim() || process.env.AGENTD_RUN_TOKEN?.trim();
  const daemon = createDaemonClient(createConnectTransport({
    baseUrl,
    useBinaryFormat: true,
    interceptors: token ? [(next) => (request) => {
      request.header.set("Authorization", `Bearer ${token}`);
      return next(request);
    }] : [],
  }));

  async function events(runId: string, streamId: string, afterSeq: bigint, follow: boolean): Promise<void> {
    for await (const record of sdk.subscribeEventsWithResume(daemon, { runId, streamId, afterSeq, follow })) {
      if (record.runId !== runId || record.streamId !== streamId) {
        throw new Error("Event does not match the requested run and stream");
      }
      print(record);
      if (record.payload.case === "controlEvent" && record.payload.value.kind === ControlEventKind.RUN_TERMINAL) {
        const state = record.payload.value.runState;
        if (state === RunState.FAILED || state === RunState.CANCELLED) process.exitCode = 1;
      }
    }
  }

  switch (action) {
    case "status":
      print(await daemon.getStatus({}));
      break;
    case "capabilities":
      print(await daemon.getEffectiveCapabilities({}));
      break;
    case "runs":
      print(await daemon.listRuns({ limit: 20, cursor: id ?? "" }));
      break;
    case "diff":
      print(await daemon.getRunDiff({ runId: id, includePatch: true }));
      break;
    case "merge-check":
      print(await daemon.checkMergeWorkspaces({ runIds: [id, ...args] }));
      break;
    case "siblings":
      print(await daemon.listSiblingRuns({
        runId: id ?? process.env.AGENTD_RUN_ID ?? "",
        workspaceGroup: args[0] ?? process.env.AGENTD_WORKSPACE_GROUP ?? "",
        limit: 20,
      }));
      break;
    case "sessions":
      print(await daemon.listRuntimeSessions({ runtimeId: id, limit: 20, cursor: args[0] ?? "" }));
      break;
    case "probe":
      print(await daemon.probeRuntimes({ level: ProbeLevel.LOCAL }));
      break;
    case "models": {
      const { runtimes } = await daemon.probeRuntimes({ level: ProbeLevel.MODELS });
      print({ runtimes: runtimes.map(({ runtimeId, defaultModel, models, modelCatalogState, modelCatalogIssue }) =>
        ({ runtimeId, defaultModel, models, modelCatalogState, modelCatalogIssue })) });
      break;
    }
    case "events":
      await events(id, args[0], parseSeq(args[1]), false);
      break;
    case "run":
    case "once": {
      const once = action === "once";
      const path = process.env.AGENTD_WORKDIR;
      const started = await daemon.startRun({
        spec: {
          runtimeId: id, prompt: content, inputId: crypto.randomUUID(),
          closeAfterTurn: once,
          model: once ? process.env.AGENTD_MODEL?.trim() : undefined,
          workspace: once ? { mode: WorkspaceMode.EPHEMERAL }
            : path ? { mode: WorkspaceMode.LOCAL_DIR, localPath: path } : undefined,
        },
      });
      print(started);
      await events(started.runId, started.streamId, 0n, true);
      break;
    }
    case "fork":
      print(await daemon.forkRun({
        sourceRunId: id,
        overrideSpec: content.trim() ? { prompt: content, inputId: crypto.randomUUID() } : undefined,
      }));
      break;
    case "steer":
      printReceipt(await daemon.deliverInput({
        runId: id, commandId: crypto.randomUUID(),
        input: { inputId: crypto.randomUUID(), content, mode: DeliveryMode.NOW },
      }));
      break;
    case "abort":
      printReceipt(await daemon.abortRun({ runId: id, commandId: crypto.randomUUID(), reason: content }));
      break;
    case "compact":
      printReceipt(await daemon.compactRun({ runId: id, commandId: crypto.randomUUID(), instructions: content }));
      break;
  }
}

main().catch((error: unknown) => {
  console.error(error instanceof Error ? error.message : error);
  process.exitCode = 1;
});
