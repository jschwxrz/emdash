import { randomUUID } from 'node:crypto';
import type { TuiAgentStartInput } from '#runtimes/tui-agents/api';
import type { ResolvedTuiProvider } from '#services/agent-plugins/api/plugins';
import type { TuiAgentsRuntimeDeps } from './types';

export type TuiMcpLaunch = {
  credentialId: string;
  args?: string[];
  env: Record<string, string>;
};

export async function prepareTuiMcp(
  deps: TuiAgentsRuntimeDeps,
  provider: ResolvedTuiProvider,
  input: TuiAgentStartInput
): Promise<TuiMcpLaunch | undefined> {
  const { activationMcp: source } = deps;
  const { conversationId, providerId, cwd, providerVars, extraArgs } = input;
  if (!source || !provider.activationMcp) return;
  // Never compete with a CLI-level override or replace an existing named server.
  if (extraArgs?.some((arg) => /mcp[-_.]?config|mcp_servers|^--$/.test(arg))) return;
  const vars = new Set(Object.keys(providerVars ?? {}).map((key) => key.toUpperCase()));
  // A static name could also be expanded by a workspace's unrelated MCP configuration.
  const variable = 'EMDASH_MCP_AUTH_' + randomUUID().replaceAll('-', '').toUpperCase();
  try {
    const registration = await source.acquire(
      { conversationId, providerId, cwd },
      { timeoutMs: 3000 }
    );
    if (!registration) return;
    const { credentialId, url, authorization } = registration;
    let handedOff = false;
    try {
      const configured = await deps.agentHost.readMcpServers(providerId, providerVars);
      if (!configured.success || configured.data.some((s) => s.name === 'emdash')) return;
      const { args, env } = provider.activationMcp(url, variable);
      if (Object.keys(env ?? {}).some((key) => vars.has(key.toUpperCase()))) return;
      if (!authorization.startsWith('Bearer ')) return;
      handedOff = true;
      return { credentialId, args, env: { ...env, [variable]: authorization.slice(7) } };
    } finally {
      if (!handedOff) await source.release({ credentialId }, { timeoutMs: 3000 });
    }
  } catch {
    deps.logger.warn('Built-in MCP unavailable for this TUI launch', { providerId });
    return;
  }
}
