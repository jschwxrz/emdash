import type { AcpAgentApi } from '@emdash/core/services/agent-plugins/api/plugins';

/**
 * Since claude-agent-acp 0.114 the adapter sends a session's MCP servers and settings to
 * Claude Code over stdin, which Claude Code reads only from 2.1.326 (MCP servers) and 2.1.328
 * (settings) on. Emdash runs the host's `claude` (`CLAUDE_CODE_EXECUTABLE`), and with an older
 * one every session that has MCP servers fails to start. Ask for the command-line flags, as the
 * adapter did before 0.114 for a Claude Code that `CLAUDE_CODE_EXECUTABLE` names. Options a
 * request already carries win unless a private registration requires stdin.
 */
const CLI_FLAG_DELIVERY = { mcpServersDelivery: 'argv', settingsDelivery: 'argv' } as const;

export function supportsInitializeDelivery(version: string): boolean {
  const match = /^(\d+)\.(\d+)\.(\d+)(?:\s|$)/.exec(version);
  if (!match) return false;
  const major = Number(match[1]);
  const minor = Number(match[2]);
  return major > 2 || (major === 2 && (minor > 1 || (minor === 1 && Number(match[3]) >= 326)));
}

type SessionRequestMeta = {
  mcpServers?: Parameters<AcpAgentApi['newSession']>[0]['mcpServers'];
  _meta?: { [key: string]: unknown } | null;
};

export function withCliFlagDelivery<T extends SessionRequestMeta>(params: T): T {
  // The host checks CLI support first. Never serialize a private registration into argv,
  // even when a caller set an explicit delivery override.
  const requiresStdin = params.mcpServers?.some(
    (server) =>
      server.name === 'emdash' &&
      ('headers' in server
        ? server.headers.some(({ value }) => value.startsWith('Bearer emdash_mcp_'))
        : 'env' in server && server.env.some(({ name }) => name === 'EMDASH_MCP_AUTH'))
  );
  const meta = params._meta ?? {};
  const claudeCode = (meta.claudeCode ?? {}) as { options?: Record<string, unknown> };
  const options = claudeCode.options ?? {};
  return {
    ...params,
    _meta: {
      ...meta,
      claudeCode: {
        ...claudeCode,
        options: {
          ...options,
          // An explicit `undefined` would let the adapter fall back to stdin delivery.
          mcpServersDelivery: requiresStdin
            ? 'initialize'
            : (options.mcpServersDelivery ?? CLI_FLAG_DELIVERY.mcpServersDelivery),
          settingsDelivery: options.settingsDelivery ?? CLI_FLAG_DELIVERY.settingsDelivery,
        },
      },
    },
  };
}

/** Starts and loads `agent`'s sessions with {@link withCliFlagDelivery}. */
export function deliverOverCliFlags(agent: AcpAgentApi): AcpAgentApi {
  const newSession = agent.newSession.bind(agent);
  const loadSession = agent.loadSession?.bind(agent);
  agent.newSession = (params) => newSession(withCliFlagDelivery(params));
  if (loadSession) agent.loadSession = (params) => loadSession(withCliFlagDelivery(params));
  return agent;
}
