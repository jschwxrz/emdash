import { z } from 'zod';
import { permissionDecisionSchema } from '#runtimes/acp/api/models/permissions';
import { promptInputSchema, queuedPromptSchema } from '#runtimes/acp/api/models/prompt';
import { transcriptTurnSchema } from '#runtimes/acp/api/models/turns';
import { acpSetOptionErrorSchema } from './errors';
import { providerOptionValueSchema, providerOptionValuesSchema } from './models/config';
import { transcriptPositionSchema, transcriptCoverageSchema } from './models/transcript';

export const acpStartInputSchema = z.object({
  conversationId: z.string(),
  providerId: z.string(),
  cwd: z.string(),
  sessionId: z.string().nullable(),
  options: providerOptionValuesSchema.optional(),
  // The desktop can correlate its initial prompts with the foreground turn.
  initialQueue: z.array(promptInputSchema.extend({ promptId: z.uuid().optional() })).optional(),
  env: z.record(z.string(), z.string()).optional(),
});
export type AcpStartInputWire = z.infer<typeof acpStartInputSchema>;

export const acpSessionStartModeSchema = z.enum(['resume', 'fresh']);
export type AcpSessionStartMode = z.infer<typeof acpSessionStartModeSchema>;

export const sendPromptResponseSchema = z.object({ queued: z.boolean() });

export const terminateCommandSchema = z.object({ conversationId: z.string() });
export const promptPlacementSchema = z.enum(['auto', 'queue']);
export type PromptPlacement = z.infer<typeof promptPlacementSchema>;
export const expectedIdleSchema = z.object({
  generation: z.string(),
  providerId: z.string(),
  mode: z.string(),
  model: z.string().optional(),
  effort: z.string().optional(),
  fastMode: z.boolean().optional(),
  /** Unverified adapter permissions require a human decision for this prompt. */
  confirmUntil: z.number().int().positive().optional(),
});
// A launch carries the first prompt to the worker before startup. The
// desktop releases it only after checking the actual activation and mode.
export const initialLaunchSchema = expectedIdleSchema
  .pick({
    model: true,
    effort: true,
    fastMode: true,
  })
  .extend({ promptId: z.uuid(), text: z.string().trim().min(1).max(128_000) });
export type InitialLaunch = z.infer<typeof initialLaunchSchema>;
export const preparedLaunchSchema = z.object({
  promptId: z.uuid(),
  generation: z.string(),
  mode: z.string(),
  entries: providerOptionValuesSchema,
});
export type PreparedLaunch = z.infer<typeof preparedLaunchSchema>;
export const commitLaunchSchema = z.object({
  conversationId: z.string(),
  promptId: z.uuid(),
  expectedIdle: expectedIdleSchema,
});
export type ExpectedIdle = z.infer<typeof expectedIdleSchema>;
export const sendPromptCommandSchema = z.object({
  conversationId: z.string(),
  /** Correlates session acceptance with the queue and transcript. */
  promptId: z.string().uuid(),
  prompt: promptInputSchema,
  /** 'queue' always queues; 'auto' (default) delivers if idle and queues while a turn is active. */
  placement: promptPlacementSchema.optional(),
  /** Refuse an unattended submission if this session changed while routing. */
  expectedIdle: expectedIdleSchema.optional(),
});
export const editQueuedPromptCommandSchema = z.object({
  conversationId: z.string(),
  id: z.string(),
  input: promptInputSchema,
});
export const deleteQueuedPromptCommandSchema = z.object({
  conversationId: z.string(),
  id: z.string(),
});
export const changeQueuePromptOrderCommandSchema = z.object({
  conversationId: z.string(),
  ids: z.array(z.string()),
});
export const cancelTurnCommandSchema = z.object({
  conversationId: z.string(),
  // When supplied, interrupt only cancellable work with the observed turn id. Null
  // covers unprompted output and background work, never a newly started prompt.
  expectedTurnId: z.string().nullable().optional(),
  expectedGeneration: z.string().optional(),
});
export const setOptionCommandSchema = z.object({
  conversationId: z.string(),
  configId: z.string(),
  value: providerOptionValueSchema,
});
export const setOptionResultSchema = z.object({
  reapplyFailures: z.array(z.object({ configId: z.string(), error: acpSetOptionErrorSchema })),
});
export type AcpSetOptionResult = z.infer<typeof setOptionResultSchema>;
export const resolvePermissionCommandSchema = permissionDecisionSchema.extend({
  conversationId: z.string(),
});
export const exportAcpTranscriptCommandSchema = z.object({ conversationId: z.string() });
export const exportRawAcpLogCommandSchema = exportAcpTranscriptCommandSchema;

export const historyPageInputSchema = z.object({
  conversationId: z.string(),
  /** Page a subagent's transcript (its ACP child session id) instead of the conversation's. */
  subagentSessionId: z.string().optional(),
  before: z.number().int().optional(),
  limit: z.number().int(),
});

export const historyPageSchema = z.discriminatedUnion('kind', [
  z.object({
    kind: z.literal('available'),
    turns: z.array(transcriptTurnSchema),
    nextCursor: z.number().int().nullable(),
    position: transcriptPositionSchema,
    coverage: transcriptCoverageSchema,
  }),
  /** History is activation-local and unavailable before activation or during replay. */
  z.object({ kind: z.literal('unavailable') }),
]);
export type HistoryPage = z.infer<typeof historyPageSchema>;

export { queuedPromptSchema };
