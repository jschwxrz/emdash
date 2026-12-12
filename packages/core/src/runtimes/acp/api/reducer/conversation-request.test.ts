import { expect, it } from 'vitest';
import { decodeSessionUpdate } from './decode';
import { AcpTranscriptParser } from './parser';

it.each([
  ['mcp.emdash.start_conversation', { arguments: { clientRequestId: 'review' } }],
  ['mcp__emdash__create_task', { clientRequestId: 'review' }],
] as const)('retains the request ID for replay of %s', (title, rawInput) => {
  const parser = new AcpTranscriptParser({ conversationId: 'parent' });
  parser.beginReplay(0);
  parser.push({ sessionUpdate: 'user_message_chunk', content: { type: 'text', text: 'go' } }, 1);
  parser.push(
    { sessionUpdate: 'tool_call', kind: 'execute', title, toolCallId: 'tool', rawInput },
    2
  );
  expect(parser.activeTurn?.items).toContainEqual(
    expect.objectContaining({ clientRequestId: 'review' })
  );
});

it('ignores client request IDs from unrelated tools', () => {
  expect(
    decodeSessionUpdate({
      sessionUpdate: 'tool_call',
      title: 'other',
      toolCallId: 'tool',
      rawInput: { clientRequestId: 'review' },
    })
  ).not.toHaveProperty('clientRequestId');
});
