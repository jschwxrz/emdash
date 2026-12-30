import { defineVersionedSchema } from '@emdash/core/primitives/versioned-schema/api';
import { z } from 'zod';

// Owned by the desktop watch. A delegated prompt must never enter the
// unguarded human queue when a renderer attaches or the host reconnects.
export const conversationLaunch = defineVersionedSchema()
  .initial(
    '1',
    z.object({
      version: z.literal('1'),
      title: z.string().optional(),
      text: z.string(),
      model: z.string().optional(),
      effort: z.string().optional(),
      fastMode: z.boolean().optional(),
      inherit: z.boolean(),
    })
  )
  .build();
