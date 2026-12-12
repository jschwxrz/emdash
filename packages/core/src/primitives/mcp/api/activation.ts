import { createController, defineContract, procedure, type ContractClient } from '@emdash/wire/rpc';
import { z } from 'zod';

// Private runtime dependency. Neither the renderer nor the workspace gateway exposes it.
const registrationKey = z.object({ credentialId: z.string().uuid() });
export const activationMcpContract = defineContract({
  acquire: procedure({
    input: z.object({ conversationId: z.string(), providerId: z.string(), cwd: z.string() }),
    output: registrationKey
      .extend({ url: z.string(), authorization: z.string(), stdioBridge: z.string().optional() })
      .nullable(),
  }),
  accept: procedure({ input: registrationKey, output: z.void() }),
  touch: procedure({ input: registrationKey, output: z.void() }),
  release: procedure({ input: registrationKey, output: z.void() }),
});

export type ActivationMcpClient = ContractClient<typeof activationMcpContract>;

// Remote runtimes have no local credentials until a relay is negotiated.
export function disabledActivationMcp() {
  return createController(activationMcpContract, {
    acquire: () => null,
    accept: () => {},
    touch: () => {},
    release: () => {},
  });
}
