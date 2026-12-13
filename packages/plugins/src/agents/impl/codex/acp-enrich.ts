import type { EnrichHook } from '@emdash/core/runtimes/acp/api';
import { z } from 'zod';

// codex-acp reports recoverable stream errors in session metadata. Only
// forward the retry signal, never raw provider error messages or details.
const retry = z.object({
  codex: z.object({
    error: z.object({ willRetry: z.literal(true), codexErrorInfo: z.unknown().optional() }),
  }),
});

const STARTUP_ID_PREFIX = 'mcp_startup.';
const STARTUP_TITLE = /^mcp__(.+)__startup$/s;

/**
 * codex-acp represents startup diagnostics as synthetic failed tool calls titled
 * `mcp__<server>__startup`, with the id `mcp_startup.<encoded server>.<unique suffix>`.
 * The server comes from the title; the id must name the same server.
 */
export const enrichCodexUpdate: EnrichHook = (event, raw) => {
  if (raw.sessionUpdate === 'session_info_update' && event.kind === 'ignored') {
    const result = retry.safeParse(raw._meta);
    if (result.success) {
      return {
        kind: 'response_retry',
        reason:
          result.data.codex.error.codexErrorInfo === 'serverOverloaded' ? 'overloaded' : 'other',
      };
    }
  }
  if (
    event.kind !== 'tool_call' ||
    event.status !== 'failed' ||
    event.toolKind !== 'other' ||
    event.parentToolCallId !== null ||
    !event.toolCallId.startsWith(STARTUP_ID_PREFIX)
  )
    return event;

  const server = STARTUP_TITLE.exec(event.title)?.[1];
  if (!server) return event;
  const serverId = STARTUP_ID_PREFIX + encodeURIComponent(server);
  if (!event.toolCallId.startsWith(`${serverId}.`)) return event;
  const error =
    raw.sessionUpdate === 'tool_call'
      ? raw.content
          ?.flatMap((entry) =>
            entry.type === 'content' && entry.content.type === 'text' ? [entry.content.text] : []
          )
          .join('\n')
      : undefined;
  return {
    kind: 'mcp_startup_failure',
    server,
    error: error || 'MCP server failed to start.',
  };
};
