import { createHash } from 'node:crypto';
import type {
  ExpectedIdle,
  InitialLaunch,
  PreparedLaunch,
} from '@emdash/core/runtimes/acp/api/client';
import { z } from 'zod';
import { runtimeModeSchema, interactionModeSchema } from './permissions';

export const defaultLimits = {
  depth: 1,
  concurrent: 6,
  launches: 12,
  wakes: 6,
  lifetimeMs: 30 * 60_000,
};

const selectionId = z
  .string()
  .trim()
  .min(1)
  .max(256)
  .regex(/^[^\p{Cc}\p{Cf}]+$/u);
export type LaunchSelection = Pick<ExpectedIdle, 'model' | 'effort' | 'fastMode'>;

export const requestSchema = z.strictObject({
  clientRequestId: z.string().trim().min(1).max(128),
  taskId: z.string().min(1).optional(),
  title: z.string().trim().min(1).max(160).optional(),
  model: selectionId.optional(),
  effort: selectionId.optional(),
  fastMode: z.boolean().optional(),
  targetId: z.string().min(1).optional(),
  provider: z.string().min(1),
  mode: runtimeModeSchema.default('inherit'),
  interactionMode: interactionModeSchema.default('inherit'),
  text: z.string().trim().min(1).max(128_000),
  placement: z.enum(['auto', 'queue']).default('auto'),
  notify: z.boolean().default(true),
});
export type OperationRequest = z.input<typeof requestSchema>;

export function requestDigest({
  taskId,
  title,
  model,
  effort,
  fastMode,
  targetId,
  provider,
  mode,
  interactionMode,
  text,
  notify,
  placement,
}: z.output<typeof requestSchema>) {
  return createHash('sha256')
    .update(JSON.stringify([targetId ?? null, provider, mode, interactionMode, text, notify]))
    .update(taskId || title || model ? JSON.stringify([taskId, title, model]) : '')
    .update(effort ? JSON.stringify([effort]) : '')
    .update(fastMode === undefined ? '' : JSON.stringify({ fastMode }))
    .update(placement === 'queue' ? 'queue' : '')
    .digest('hex');
}

export type Turn = {
  destination?: { projectId: string; hostRef: string };
  conversationId: string;
  generation: string;
  turnId: string;
  promptId: string;
};
export type Snapshot = {
  generation: string;
  mode: string;
  active: { promptId: string; turnId: string; transcriptTurnId: string } | null;
  queued: string[];
  // A blocked turn can still be observed or cancelled but cannot issue work.
  pendingApproval?: boolean;
  approvalTitle?: string;
  blocked: boolean;
};
export type Completion = {
  turnId: string;
  status: 'completed' | 'cancelled' | 'failed' | 'unknown';
  text: string;
};
export interface CoordinatorSessions {
  create(input: {
    id: string;
    projectId: string;
    taskId: string;
    provider: string;
    title?: string;
    options: Record<string, string>;
  }): Promise<void>;
  start(
    conversationId: string,
    guard: () => Promise<void>,
    launch: InitialLaunch,
    signal: AbortSignal
  ): Promise<{ sessionId: string; prepared?: PreparedLaunch }>;
  subscribe(conversationId: string, changed: () => void, signal: AbortSignal): Promise<void>;
  commitLaunch(
    conversationId: string,
    prepared: PreparedLaunch,
    expected: ExpectedIdle,
    claim: () => Promise<void>
  ): Promise<void>;
  configure(
    conversationId: string,
    selection: LaunchSelection,
    guard: () => Promise<void>,
    prepared?: PreparedLaunch
  ): Promise<void>;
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
    guard: () => Promise<void>,
    delivery?: boolean
  ): Promise<void>;
  dequeue(conversationId: string, promptId: string): Promise<void>;
  cancel(conversationId: string, expectedTurnId: string, expectedGeneration: string): Promise<void>;
}
