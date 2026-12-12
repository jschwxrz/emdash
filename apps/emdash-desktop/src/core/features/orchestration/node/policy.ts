import { createHash } from 'node:crypto';
import type { ExpectedIdle } from '@emdash/core/runtimes/acp/api/client';
import { z } from 'zod';
import { runtimeModeSchema, interactionModeSchema } from './permissions';

export const defaultLimits = {
  depth: 1,
  concurrent: 6,
  launches: 12,
  wakes: 6,
  lifetimeMs: 30 * 60_000,
};

export const requestSchema = z.strictObject({
  clientRequestId: z.string().trim().min(1).max(128),
  targetId: z.string().min(1).optional(),
  provider: z.string().min(1),
  mode: runtimeModeSchema.default('inherit'),
  interactionMode: interactionModeSchema.default('inherit'),
  text: z.string().trim().min(1).max(128_000),
  notify: z.boolean().default(true),
});
export type OperationRequest = z.input<typeof requestSchema>;

export function requestDigest({
  targetId,
  provider,
  mode,
  interactionMode,
  text,
  notify,
}: z.output<typeof requestSchema>) {
  return createHash('sha256')
    .update(JSON.stringify([targetId ?? null, provider, mode, interactionMode, text, notify]))
    .digest('hex');
}

export type Turn = { conversationId: string; generation: string; turnId: string; promptId: string };
export type Snapshot = {
  generation: string;
  mode: string;
  active: { promptId: string; turnId: string; transcriptTurnId: string } | null;
  queued: string[];
  // A blocked turn can still be observed or cancelled but cannot issue work.
  blocked: boolean;
};
export type Completion = {
  turnId: string;
  status: 'completed' | 'cancelled' | 'failed' | 'unknown';
  text: string;
};
export interface LocalSessions {
  create(input: {
    id: string;
    projectId: string;
    taskId: string;
    provider: string;
    options: Record<string, string>;
  }): Promise<void>;
  start(conversationId: string, guard: () => Promise<void>): Promise<void>;
  snapshot(conversationId: string): Promise<Snapshot | null>;
  completion(
    conversationId: string,
    generation: string,
    promptId: string
  ): Promise<Completion | null>;
  send(
    conversationId: string,
    promptId: string,
    text: string,
    expectedIdle: ExpectedIdle,
    guard: () => Promise<void>
  ): Promise<void>;
  dequeue(conversationId: string, promptId: string): Promise<void>;
  cancel(conversationId: string, expectedTurnId: string, expectedGeneration: string): Promise<void>;
}
