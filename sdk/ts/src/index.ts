import { createClient, type Client, type Transport } from "@connectrpc/connect";
import { DaemonService } from "./gen/agentd/v1/daemon_pb.js";
import { ControlPlaneService } from "./gen/agentd/v1/control_plane_pb.js";

export * from "./gen/agentd/v1/common_pb.js";
export * from "./gen/agentd/v1/record_pb.js";
export * from "./gen/agentd/v1/daemon_pb.js";
export * from "./gen/agentd/v1/control_plane_pb.js";
export * from "./gen/agentd/v1/driver_plugin_pb.js";

export function createDaemonClient(transport: Transport): Client<typeof DaemonService> {
  return createClient(DaemonService, transport);
}

export function createControlPlaneClient(transport: Transport): Client<typeof ControlPlaneService> {
  return createClient(ControlPlaneService, transport);
}

export * from "./gen/agentd/v1/hook_plugin_pb.js";
export * from "./gen/agentd/v1/workspace_plugin_pb.js";
