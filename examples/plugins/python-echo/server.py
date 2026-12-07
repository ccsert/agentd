# SPDX-License-Identifier: Apache-2.0

import asyncio
import os
import sys
import uuid
from dataclasses import dataclass, field

import grpc
from google.protobuf import empty_pb2, timestamp_pb2
from grpc_health.v1 import health, health_pb2, health_pb2_grpc

from agentd.v1 import common_pb2 as common
from agentd.v1 import driver_plugin_pb2 as plugin
from agentd.v1 import driver_plugin_pb2_grpc as plugin_grpc
from agentd.v1 import record_pb2 as records

RUNTIME_ID = "python-echo"
VERSION = "0.1.0"
CAPABILITIES = common.RuntimeCapabilities(attribution_tier=common.ATTRIBUTION_TIER_NONE)


def timestamp():
    now = timestamp_pb2.Timestamp()
    now.GetCurrentTime()
    return now


def unsupported(message):
    return common.FailureDetail(code=common.FAILURE_CODE_UNSUPPORTED_OPTION, message=message)


@dataclass
class Session:
    run_id: str
    session_id: str
    plugin_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    stream_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    log: list[records.RecordEnvelope] = field(default_factory=list)
    changed: asyncio.Event = field(default_factory=asyncio.Event)
    ended: bool = False

    def append(self, **payload):
        self.log.append(records.RecordEnvelope(
            stream_id=self.stream_id, run_id=self.run_id, session_id=self.session_id,
            seq=len(self.log) + 1, observed_at=timestamp(), **payload,
        ))
        previous = self.changed
        self.changed = asyncio.Event()
        previous.set()

    def turn(self, content, input_id, sender):
        turn_id = str(uuid.uuid4())
        self.append(turn_id=turn_id, control_event=records.ControlEvent(
            kind=records.CONTROL_EVENT_KIND_TURN_STARTED, input_id=input_id, sender=sender,
        ))
        if content != "/finish":
            self.append(turn_id=turn_id, semantic_event=records.SemanticEvent(
                kind=records.SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA, text=content, sender=sender,
            ))
        self.append(turn_id=turn_id, control_event=records.ControlEvent(
            kind=records.CONTROL_EVENT_KIND_TURN_ENDED, run_state=common.RUN_STATE_SUCCEEDED,
        ))
        if content == "/finish":
            self.finish(common.RUN_STATE_SUCCEEDED)

    def finish(self, state):
        if self.ended:
            return
        self.ended = True
        self.append(control_event=records.ControlEvent(
            kind=records.CONTROL_EVENT_KIND_RUN_TERMINAL, run_state=state,
            cleanup_state=common.CLEANUP_STATE_CONFIRMED,
        ))


class EchoService(plugin_grpc.DriverPluginServiceServicer):
    def __init__(self):
        # All session state is mutated on the gRPC AsyncIO event loop.
        self.sessions: dict[str, Session] = {}

    async def _session(self, plugin_session_id, context):
        session = self.sessions.get(plugin_session_id)
        if session is None:
            await context.abort(grpc.StatusCode.NOT_FOUND, "unknown plugin session")
        return session

    async def GetPluginManifest(self, request, context):
        return plugin.GetPluginManifestResponse(
            plugin_name=RUNTIME_ID, plugin_version=VERSION, api_version="1", runtime_ids=[RUNTIME_ID],
        )

    async def ProbePluginRuntime(self, request, context):
        if request.runtime_id != RUNTIME_ID:
            await context.abort(grpc.StatusCode.NOT_FOUND, "unknown runtime")
        return plugin.ProbePluginRuntimeResponse(runtime=common.RuntimeDescriptor(
            runtime_id=RUNTIME_ID, display_name="Python Echo", protocol_family=common.PROTOCOL_FAMILY_PLUGIN,
            installed=True, version=VERSION, source="plugin", capabilities=CAPABILITIES,
        ))

    async def OpenPluginSession(self, request, context):
        spec = request.spec
        if spec.runtime_id != RUNTIME_ID:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "a python-echo run spec is required")
        if spec.native_session_handle or spec.mcp_servers or spec.user_questions_mode == "host":
            await context.abort(grpc.StatusCode.FAILED_PRECONDITION, "resume, MCP, and host questions are unsupported")

        session = Session(spec.run_id, spec.session_id)
        session.append(control_event=records.ControlEvent(
            kind=records.CONTROL_EVENT_KIND_SESSION_OPENED, message=request.resolved_workdir,
        ))
        if spec.prompt:
            session.turn(spec.prompt, spec.input_id, spec.sender if spec.HasField("sender") else None)
        self.sessions[session.plugin_id] = session
        return plugin.OpenPluginSessionResponse(
            plugin_session_id=session.plugin_id, stream_id=session.stream_id, effective_capabilities=CAPABILITIES,
        )

    async def DeliverPluginInput(self, request, context):
        session = await self._session(request.plugin_session_id, context)
        if session.ended:
            await context.abort(grpc.StatusCode.FAILED_PRECONDITION, "session ended")
        if not request.input.input_id:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "input ID is required")

        result = common.CommandResult(
            command_id=request.command_id, run_id=session.run_id, processed_at=timestamp(),
        )
        if request.input.mode in (common.DELIVERY_MODE_WHEN_IDLE, common.DELIVERY_MODE_AFTER_TURN):
            session.turn(request.input.content, request.input.input_id, request.sender if request.HasField("sender") else None)
            result.accepted = True
            result.delivery_status = common.DELIVERY_STATUS_STARTED
        else:
            result.delivery_status = common.DELIVERY_STATUS_REJECTED_UNSUPPORTED
            result.failure.CopyFrom(unsupported("use WHEN_IDLE or AFTER_TURN"))
        return plugin.DeliverPluginInputResponse(result=result)

    async def AbortPluginSession(self, request, context):
        await self._session(request.plugin_session_id, context)
        return plugin.AbortPluginSessionResponse(failure=unsupported("no active turn"))

    async def WithdrawPluginInput(self, request, context):
        await self._session(request.plugin_session_id, context)
        return plugin.WithdrawPluginInputResponse(failure=unsupported("no queued input"))

    async def AnswerPluginInteraction(self, request, context):
        await self._session(request.plugin_session_id, context)
        return plugin.AnswerPluginInteractionResponse(failure=unsupported("no pending question"))

    async def StreamPluginRecords(self, request, context):
        session = await self._session(request.plugin_session_id, context)
        after = request.after_seq
        while True:
            while after < len(session.log):
                record = session.log[after]
                after += 1
                yield plugin.StreamPluginRecordsResponse(record=record)
            if session.ended:
                return
            await session.changed.wait()

    async def ClosePluginSession(self, request, context):
        session = self.sessions.pop(request.plugin_session_id, None)
        if session is not None:
            session.finish(common.RUN_STATE_CANCELLED if request.force else common.RUN_STATE_SUCCEEDED)
        return plugin.ClosePluginSessionResponse(cleanup_state=common.CLEANUP_STATE_CONFIRMED)


async def serve():
    server = grpc.aio.server()
    plugin_grpc.add_DriverPluginServiceServicer_to_server(EchoService(), server)
    health_service = health.aio.HealthServicer()
    health_pb2_grpc.add_HealthServicer_to_server(health_service, server)
    for name in ("", "plugin", "agentd.v1.DriverPluginService"):
        await health_service.set(name, health_pb2.HealthCheckResponse.SERVING)

    stop = asyncio.Event()

    async def shutdown(request, context):
        context.add_done_callback(lambda _: stop.set())
        return empty_pb2.Empty()

    # The host's controller uses an empty protobuf message in both directions.
    server.add_generic_rpc_handlers((grpc.method_handlers_generic_handler("plugin.GRPCController", {
        "Shutdown": grpc.unary_unary_rpc_method_handler(
            shutdown, request_deserializer=empty_pb2.Empty.FromString,
            response_serializer=empty_pb2.Empty.SerializeToString,
        ),
    }),))
    port = server.add_insecure_port("127.0.0.1:0")
    if not port:
        raise RuntimeError("could not bind the plugin's loopback port")
    await server.start()
    print(f"1|1|tcp|127.0.0.1:{port}|grpc", flush=True)
    try:
        await stop.wait()
    finally:
        await server.stop(grace=0)


if __name__ == "__main__":
    if os.environ.get("AGENTD_DRIVER_PLUGIN") != "agentd-v1-driver-spi":
        sys.exit("launch this plugin through agentd")
    asyncio.run(serve())
