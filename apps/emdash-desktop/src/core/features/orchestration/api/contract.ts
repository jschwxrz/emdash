import { defineContract, liveModel, liveState, procedure } from '@emdash/wire/rpc';
import { z } from 'zod';

const caller = z.object({ conversationId: z.string().min(1) });
const row = z.object({
  operationId: z.string(),
  conversationId: z.string(),
  callerPromptId: z.string(),
  clientRequestId: z.string(),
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
});
export type ConversationRow = z.infer<typeof row>;
export const orchestrationDomain = 'orchestration' as const;
export const orchestrationContract = defineContract({
  activity: liveModel({
    key: caller,
    states: {
      value: liveState({
        data: z.object({ rows: z.array(row), deliveryIds: z.array(z.string()) }),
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
