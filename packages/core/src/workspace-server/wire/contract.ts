import { defineContract, fallible, procedure } from '@emdash/wire/rpc';
import { z } from 'zod';
import { hostRuntimesDefinitions } from '#services/runtime-broker/api';
import { portForwardsContract } from '../port-forwards/contract';
import {
  wireHealthSchema,
  wireInitializeInputSchema,
  wireInitializeResultSchema,
  wireProtocolIncompatibleSchema,
} from './schemas';

// A desktop serves only this reverse contract on a single negotiated physical channel.
// No live topics, renderer access, persisted credentials or automatic reconnect replay.
export const mcpRelayContract = defineContract({
  acquire: procedure({
    input: z.object({
      runtime: z.enum(['acp', 'pty']),
      conversationId: z.string().max(256),
      providerId: z.string().max(256),
      cwd: z.string().max(8192),
    }),
    output: z
      .object({ credentialId: z.string().uuid(), authorization: z.string().max(256) })
      .nullable(),
  }),
  lifecycle: procedure({
    input: z.object({
      credentialId: z.string().uuid(),
      action: z.enum(['accept', 'touch', 'release']),
    }),
    output: z.void(),
  }),
  request: procedure({
    input: z.object({
      authorization: z.string().max(256),
      method: z.enum(['POST', 'DELETE']),
      body: z.string().max(1024 * 1024),
      protocolVersion: z.string().max(64).optional(),
    }),
    output: z.object({ status: z.int().min(200).max(599), body: z.string().max(1024 * 1024) }),
  }),
});

export const workspaceWireContract = defineContract({
  bindMcpRelay: procedure({
    input: z.object({ proof: z.string().regex(/^[0-9a-f]{64}$/) }),
    output: z.boolean(),
  }),
  health: procedure({ input: z.void().optional(), output: wireHealthSchema }),
  initialize: fallible({
    input: wireInitializeInputSchema,
    data: wireInitializeResultSchema,
    error: wireProtocolIncompatibleSchema,
  }),
  ...hostRuntimesDefinitions,
  portForwards: portForwardsContract,
});
