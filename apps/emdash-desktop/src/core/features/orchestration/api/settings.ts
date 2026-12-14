import { z } from 'zod';

export const emdashMcpSettingsSchema = z.object({
  enabled: z.boolean(),
  remote: z.boolean().optional(),
});

export type EmdashMcpSettings = z.infer<typeof emdashMcpSettingsSchema>;

export const DEFAULT_EMDASH_MCP_SETTINGS: EmdashMcpSettings = { enabled: false };
