import { createHash } from 'node:crypto';
import { z } from 'zod';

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
  mode: z.string().min(1),
  text: z.string().trim().min(1).max(128_000),
  notify: z.boolean().default(true),
});
export type OperationRequest = z.input<typeof requestSchema>;

export function requestDigest({
  targetId,
  provider,
  mode,
  text,
  notify,
}: z.output<typeof requestSchema>) {
  return createHash('sha256')
    .update(JSON.stringify([targetId ?? null, provider, mode, text, notify]))
    .digest('hex');
}

type Mode = { provider: string; mode: string };

// Only modes with an explicit human reviewer and a known sandbox are comparable.
// Provider labels such as "plan" alone do not describe an OS permission boundary.
function permissions({ provider, mode }: Mode) {
  if (provider === 'codex' && (mode === 'read-only' || mode === 'workspace-write')) {
    return {
      files: mode === 'read-only' ? 0 : 1,
      commands: 'sandbox',
      network: false,
      approval: 'human',
    };
  }
  throw new Error('Unsupported orchestration permission mode');
}

export function checkMode(request: Mode, ...ceilings: Mode[]) {
  const target = permissions(request);
  for (const ceiling of ceilings) {
    const allowed = permissions(ceiling);
    if (
      target.files > allowed.files ||
      target.commands !== allowed.commands ||
      target.network !== allowed.network ||
      target.approval !== allowed.approval
    ) {
      throw new Error('Orchestration permission denied');
    }
  }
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
    mode: string;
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
    expectedIdle: { generation: string; mode: string },
    guard: () => Promise<void>
  ): Promise<void>;
  dequeue(conversationId: string, promptId: string): Promise<void>;
  cancel(conversationId: string, expectedTurnId: string, expectedGeneration: string): Promise<void>;
}
