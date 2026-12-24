import { createClient, type Client, type Transport } from "@connectrpc/connect";
import { ControlPlaneService } from "./gen/agentd/v1/control_plane_pb.js";

export * from "./gen/agentd/v1/common_pb.js";
export * from "./gen/agentd/v1/record_pb.js";
export * from "./gen/agentd/v1/daemon_pb.js";
export * from "./gen/agentd/v1/local_host_pb.js";
export * from "./gen/agentd/v1/control_plane_pb.js";
export * from "./gen/agentd/v1/driver_plugin_pb.js";

export function createControlPlaneClient(transport: Transport): Client<typeof ControlPlaneService> {
  return createClient(ControlPlaneService, transport);
}

export * from "./gen/agentd/v1/hook_plugin_pb.js";
export * from "./gen/agentd/v1/workspace_plugin_pb.js";
export * from "./client.js";
export * from "./session.js";
export * from "./stream.js";
export * from "./observe.js";
export type { ChildLink, SessionNode, SessionTree } from "./session-tree.js";
export * from "./diagnostics.js";
