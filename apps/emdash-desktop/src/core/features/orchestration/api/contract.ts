import { defineContract, liveModel, liveState, procedure } from '@emdash/wire/rpc';
import { z } from 'zod';

const caller = z.object({ conversationId: z.string().min(1) });
const row = z.object({
  operationId: z.string(),
  conversationId: z.string(),
  callerPromptId: z.string(),
  clientRequestId: z.string(),
  providerId: z.string(),
  provider: z.string(),
  title: z.string(),
  status: z.enum([
    'waiting',
    'provisioning',
    'dispatching',
    'queued',
    'running',
    'completed',
    'cancelled',
    'failed',
    'superseded',
    'unknown',
  ]),
  createdAt: z.number(),
  finishedAt: z.number().nullable(),
  available: z.boolean(),
  task: z
    .object({
      id: z.string(),
      name: z.string(),
      projectId: z.string(),
      worktree: z.boolean(),
      pinned: z.boolean(),
      branch: z.string().nullable(),
    })
    .optional(),
  preparing: z.boolean().optional(),
  approval: z.string().optional(),
  interrupted: z.boolean().optional(),
  deliveryUnknown: z.boolean().optional(),
});
const pendingLaunch = z.object({
  operationId: z.string(),
  text: z.string(),
  model: z.string().optional(),
  effort: z.string().optional(),
  fastMode: z.boolean().optional(),
  error: z.string().optional(),
});
export type PendingLaunch = z.infer<typeof pendingLaunch>;
const message = z.object({
  launch: pendingLaunch.optional(),
  withdrawn: z.boolean().optional(),
  promptId: z.string(),
  conversationId: z.string(),
  providerId: z.string(),
  title: z.string(),
  available: z.boolean(),
  report: z
    .object({
      sourcePromptId: z.string(),
      text: z.string(),
      truncated: z.boolean(),
      status: z.string(),
    })
    .optional(),
});
export type AgentMessage = z.infer<typeof message>;
export type ConversationRow = z.infer<typeof row>;
export const orchestrationDomain = 'orchestration' as const;
export const orchestrationContract = defineContract({
  activity: liveModel({
    key: caller,
    states: {
      value: liveState({
        data: z.object({ rows: z.array(row), messages: z.array(message) }),
      }),
    },
  }),
  stop: procedure({
    input: caller.extend({ operationId: z.string().min(1) }),
    output: z.boolean(),
  }),
  resolve: procedure({
    input: caller.extend({ targetId: z.string().min(1) }),
    output: z
      .object({
        projectId: z.string(),
        taskId: z.string(),
        conversationId: z.string(),
      })
      .nullable(),
  }),
});
