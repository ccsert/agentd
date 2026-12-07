// SPDX-License-Identifier: Apache-2.0

import { randomUUID } from 'node:crypto';
import { EventEmitter } from 'node:events';
import { join } from 'node:path';
import * as grpc from '@grpc/grpc-js';
import * as protoLoader from '@grpc/proto-loader';
import { HealthImplementation } from 'grpc-health-check';
import type { ProtoGrpcType } from './generated/driver_plugin';
import type { ActorRef } from './generated/agentd/v1/ActorRef';
import type { DriverPluginServiceHandlers } from './generated/agentd/v1/DriverPluginService';
import type { RecordEnvelope } from './generated/agentd/v1/RecordEnvelope';
import type { RunState } from './generated/agentd/v1/RunState';

const runtimeId = 'ts-echo';
const version = '0.1.0';
const capabilities = { attributionTier: 'ATTRIBUTION_TIER_NONE' } as const;
const rejected = {
  accepted: false,
  failure: { code: 'FAILURE_CODE_UNSUPPORTED_OPTION', message: 'no active turn, queued input, or pending question' },
} as const;

function timestamp() {
  const milliseconds = Date.now();
  return { seconds: Math.floor(milliseconds / 1000), nanos: (milliseconds % 1000) * 1_000_000 };
}

class Session {
  readonly id = randomUUID();
  readonly streamId = randomUUID();
  readonly records: RecordEnvelope[] = [];
  readonly changed = new EventEmitter().setMaxListeners(0);
  ended = false;

  constructor(readonly runId?: string, readonly sessionId?: string) {}

  append(record: RecordEnvelope) {
    this.records.push({
      ...record,
      streamId: this.streamId,
      runId: this.runId,
      sessionId: this.sessionId,
      seq: this.records.length + 1,
      observedAt: timestamp(),
    });
    this.changed.emit('record');
  }

  turn(content: string, inputId?: string, sender?: ActorRef) {
    const turnId = randomUUID();
    this.append({ turnId, controlEvent: { kind: 'CONTROL_EVENT_KIND_TURN_STARTED', inputId, sender } });
    if (content !== '/finish') {
      this.append({ turnId, semanticEvent: { kind: 'SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA', text: content, sender } });
    }
    this.append({ turnId, controlEvent: { kind: 'CONTROL_EVENT_KIND_TURN_ENDED', runState: 'RUN_STATE_SUCCEEDED' } });
    if (content === '/finish') this.finish('RUN_STATE_SUCCEEDED');
  }

  finish(state: RunState) {
    if (this.ended) return;
    this.ended = true;
    this.append({
      controlEvent: {
        kind: 'CONTROL_EVENT_KIND_RUN_TERMINAL', runState: state, cleanupState: 'CLEANUP_STATE_CONFIRMED',
      },
    });
  }
}

const sessions = new Map<string, Session>();
const missing = { code: grpc.status.NOT_FOUND, message: 'unknown plugin session' };
const handlers: DriverPluginServiceHandlers = {
  GetPluginManifest(_call, reply) {
    reply(null, { pluginName: runtimeId, pluginVersion: version, apiVersion: '1', runtimeIds: [runtimeId] });
  },
  ProbePluginRuntime(call, reply) {
    if (call.request.runtimeId !== runtimeId) return reply({ ...missing, message: 'unknown runtime' });
    reply(null, {
      runtime: {
        runtimeId, displayName: 'TypeScript Echo', protocolFamily: 'PROTOCOL_FAMILY_PLUGIN',
        installed: true, version, source: 'plugin', capabilities,
      },
    });
  },
  OpenPluginSession(call, reply) {
    const { spec, resolvedWorkdir } = call.request;
    if (spec?.runtimeId !== runtimeId) return reply({ code: grpc.status.INVALID_ARGUMENT, message: 'a ts-echo run spec is required' });
    if (spec.nativeSessionHandle || spec.mcpServers?.length || spec.userQuestionsMode === 'host') {
      return reply({ code: grpc.status.FAILED_PRECONDITION, message: 'resume, MCP, and host questions are unsupported' });
    }

    const session = new Session(spec.runId, spec.sessionId);
    session.append({ controlEvent: { kind: 'CONTROL_EVENT_KIND_SESSION_OPENED', message: resolvedWorkdir } });
    if (spec.prompt) session.turn(spec.prompt, spec.inputId, spec.sender);
    sessions.set(session.id, session);
    reply(null, { pluginSessionId: session.id, streamId: session.streamId, effectiveCapabilities: capabilities });
  },
  DeliverPluginInput(call, reply) {
    const { pluginSessionId, commandId, input, sender } = call.request;
    const session = sessions.get(pluginSessionId ?? '');
    if (!session) return reply(missing);
    if (session.ended) return reply({ code: grpc.status.FAILED_PRECONDITION, message: 'session ended' });
    if (!input?.inputId) return reply({ code: grpc.status.INVALID_ARGUMENT, message: 'input ID is required' });

    const accepted = input.mode === 'DELIVERY_MODE_WHEN_IDLE' || input.mode === 'DELIVERY_MODE_AFTER_TURN';
    if (accepted) session.turn(input.content ?? '', input.inputId, sender);
    reply(null, {
      result: {
        commandId, runId: session.runId, accepted, processedAt: timestamp(),
        deliveryStatus: accepted ? 'DELIVERY_STATUS_STARTED' : 'DELIVERY_STATUS_REJECTED_UNSUPPORTED',
        failure: accepted ? undefined : { code: 'FAILURE_CODE_UNSUPPORTED_OPTION', message: 'use WHEN_IDLE or AFTER_TURN' },
      },
    });
  },
  AbortPluginSession(call, reply) {
    if (!sessions.has(call.request.pluginSessionId ?? '')) return reply(missing);
    reply(null, rejected);
  },
  WithdrawPluginInput(call, reply) {
    if (!sessions.has(call.request.pluginSessionId ?? '')) return reply(missing);
    reply(null, rejected);
  },
  AnswerPluginInteraction(call, reply) {
    if (!sessions.has(call.request.pluginSessionId ?? '')) return reply(missing);
    reply(null, rejected);
  },
  StreamPluginRecords(call) {
    const session = sessions.get(call.request.pluginSessionId ?? '');
    if (!session) {
      call.emit('error', missing);
      return;
    }

    // The wire cursor is uint64. Convert to an array index only after checking bounds.
    let after = BigInt(call.request.afterSeq ?? '0');
    let blocked = false;
    const unsubscribe = () => session.changed.off('record', pump);
    const pump = () => {
      if (blocked || call.cancelled) return;
      while (after < BigInt(session.records.length)) {
        const record = session.records[Number(after)];
        after++;
        if (!call.write({ record })) {
          blocked = true;
          return;
        }
      }
      if (session.ended) {
        unsubscribe();
        call.end();
      }
    };

    call.on('drain', () => {
      blocked = false;
      pump();
    });
    call.once('cancelled', unsubscribe);
    call.once('close', unsubscribe);
    session.changed.on('record', pump);
    pump();
  },
  ClosePluginSession(call, reply) {
    const id = call.request.pluginSessionId ?? '';
    sessions.get(id)?.finish(call.request.force ? 'RUN_STATE_CANCELLED' : 'RUN_STATE_SUCCEEDED');
    sessions.delete(id);
    reply(null, { cleanupState: 'CLEANUP_STATE_CONFIRMED' });
  },
};

function main() {
  if (process.env.AGENTD_DRIVER_PLUGIN !== 'agentd-v1-driver-spi') {
    throw new Error('launch this plugin through agentd');
  }

  const protoRoot = join(__dirname, 'proto');
  const definition = protoLoader.loadSync('agentd/v1/driver_plugin.proto', {
    includeDirs: [protoRoot], longs: String, enums: String,
  });
  const packages = grpc.loadPackageDefinition(definition) as unknown as ProtoGrpcType;
  const server = new grpc.Server();
  server.addService(packages.agentd.v1.DriverPluginService.service, handlers);
  new HealthImplementation({ '': 'SERVING', plugin: 'SERVING', 'agentd.v1.DriverPluginService': 'SERVING' }).addToServer(server);

  // go-plugin's controller uses an empty protobuf message in both directions.
  const empty = {
    requestStream: false, responseStream: false,
    requestSerialize: () => Buffer.alloc(0), responseSerialize: () => Buffer.alloc(0),
    requestDeserialize: () => ({}), responseDeserialize: () => ({}),
  };
  server.addService({ Shutdown: { path: '/plugin.GRPCController/Shutdown', ...empty } }, {
    Shutdown(_call: grpc.ServerUnaryCall<object, object>, reply: grpc.sendUnaryData<object>) {
      reply(null, {});
      setImmediate(() => server.forceShutdown());
    },
  });

  server.bindAsync('127.0.0.1:0', grpc.ServerCredentials.createInsecure(), (err, port) => {
    if (err) {
      console.error(err);
      process.exitCode = 1;
      return;
    }
    process.stdout.write(`1|1|tcp|127.0.0.1:${port}|grpc\n`);
  });
}

try {
  main();
} catch (err) {
  console.error(err);
  process.exitCode = 1;
}
