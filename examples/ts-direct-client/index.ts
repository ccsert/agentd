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

async function main(): Promise<void> {
  const [action, id, ...args] = process.argv.slice(2);
  const content = args.join(" ");
  const allowed = ["status", "capabilities", "runs", "sessions", "probe", "run", "fork", "steer", "abort", "compact", "diff", "merge-check", "siblings"];
  if (!allowed.includes(action) || (["sessions", "run", "fork", "steer", "abort", "compact", "diff", "merge-check"].includes(action) && !id?.trim())
      || (["run", "steer"].includes(action) && !content.trim())) {
    throw new Error("usage: status | capabilities | runs [cursor] | sessions <runtime> [cursor] | probe"
      + " | run <runtime> <prompt> | fork <source-run-id> [prompt]"
      + " | steer <run-id> <message> | abort <run-id> [reason] | compact <run-id> [instructions]"
      + " | diff <run-id> | merge-check <run-id>... | siblings [run-id] [group]");
  }

  // The SDK emits JavaScript for Node. Its source supplies the types even
  // when the SDK hasn't been built yet.
  const sdkURL = new URL("../../sdk/ts/dist/index.js", import.meta.url);
  const { createDaemonClient, ControlEventKind, DeliveryMode, ProbeLevel, RunState, WorkspaceMode }: typeof SDK =
    await import(sdkURL.href);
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
    case "run": {
      const path = process.env.AGENTD_WORKDIR;
      const started = await daemon.startRun({
        spec: {
          runtimeId: id, prompt: content, inputId: crypto.randomUUID(),
          workspace: path ? { mode: WorkspaceMode.LOCAL_DIR, localPath: path } : undefined,
        },
      });
      print(started);
      for await (const { record } of daemon.subscribeEvents({
        runId: started.runId, streamId: started.streamId, follow: true,
      })) {
        if (!record) continue;
        print(record);
        if (record.payload.case === "controlEvent" &&
            record.payload.value.kind === ControlEventKind.RUN_TERMINAL) {
          const state = record.payload.value.runState;
          if (state === RunState.FAILED || state === RunState.CANCELLED) process.exitCode = 1;
        }
      }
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
