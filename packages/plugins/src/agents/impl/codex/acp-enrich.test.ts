import type { SessionUpdate } from '@agentclientprotocol/sdk';
import { AcpTranscriptParser, decodeSessionUpdate } from '@emdash/core/runtimes/acp/api';
import { describe, expect, it } from 'vitest';
import { enrichCodexUpdate } from './acp-enrich';

describe('Codex response retries', () => {
  it('keeps an overloaded turn open through backoff and records just the eventual answer', () => {
    const parser = new AcpTranscriptParser({ conversationId: 'test', enrich: enrichCodexUpdate });
    parser.push({ sessionUpdate: 'user_message_chunk', content: { type: 'text', text: 'hi' } }, 0);
    parser.push(
      {
        sessionUpdate: 'session_info_update',
        _meta: { codex: { error: { willRetry: true, codexErrorInfo: 'serverOverloaded' } } },
      },
      1000
    );
    expect(parser.snapshot.activeTurn?.retryReason).toBe('overloaded');
    parser.push(
      { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'Hey!' } },
      351000
    );
    expect(parser.snapshot.activeTurn?.retryReason).toBeUndefined();
    parser.endTurn(352000);
    expect(parser.history).toMatchObject([
      { durationMs: 352000, items: [{ text: 'hi' }, { text: 'Hey!' }] },
    ]);
  });

  const enrich = (error: Record<string, unknown>) => {
    const raw: SessionUpdate = {
      sessionUpdate: 'session_info_update',
      _meta: { codex: { error } },
    };
    return enrichCodexUpdate(decodeSessionUpdate(raw), raw);
  };

  it('only carries the retry category into the transcript', () => {
    expect(
      enrich({ willRetry: true, codexErrorInfo: 'serverOverloaded', message: 'private' })
    ).toEqual({ kind: 'response_retry', reason: 'overloaded' });
    expect(enrich({ willRetry: true })).toEqual({ kind: 'response_retry', reason: 'other' });
  });

  it('does not present a terminal error or malformed notification as a retry', () => {
    expect(enrich({ willRetry: false })).toEqual({ kind: 'ignored' });
    expect(enrich({ willRetry: 'true' })).toEqual({ kind: 'ignored' });
  });
});

const startupFailure = (server: string): SessionUpdate => ({
  sessionUpdate: 'tool_call',
  toolCallId: `mcp_startup.${encodeURIComponent(server)}.2f1c6e0a-6b7d-4b8e-9d55-0c1f3a7e9b21`,
  title: `mcp__${server}__startup`,
  kind: 'other',
  status: 'failed',
  content: [{ type: 'content', content: { type: 'text', text: 'Connection refused' } }],
});

describe('Codex MCP startup diagnostics', () => {
  it('extracts the server identity without parsing diagnostic prose', () => {
    const raw = startupFailure('docs / team_ä');
    expect(enrichCodexUpdate(decodeSessionUpdate(raw), raw)).toEqual({
      kind: 'mcp_startup_failure',
      server: 'docs / team_ä',
      error: 'Connection refused',
    });
  });

  it.each([
    { toolCallId: 'ordinary-tool-call' },
    { toolCallId: 'mcp_startup.%ZZ' },
    { toolCallId: 'mcp_startup.other.2f1c6e0a' },
    { toolCallId: 'mcp_startup.docs' },
    { title: 'mcp__docs__search' },
    { status: 'completed' as const },
    { kind: 'execute' as const },
  ])('preserves nonmatching events: %j', (overrides) => {
    const raw = { ...startupFailure('docs'), ...overrides } as SessionUpdate;
    const decoded = decodeSessionUpdate(raw);
    expect(enrichCodexUpdate(decoded, raw)).toBe(decoded);
  });
});
