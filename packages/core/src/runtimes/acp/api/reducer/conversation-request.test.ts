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

it('retains the boundary of a hidden completion during replay without granting it a prompt id', () => {
  const parser = new AcpTranscriptParser({ conversationId: 'parent' });
  const ref = '15667141-c96d-4c43-806b-d487da96a084';
  parser.beginReplay(0);
  parser.push(
    { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'Started' } },
    1
  );
  parser.push(
    {
      sessionUpdate: 'user_message_chunk',
      content: {
        type: 'text',
        text:
          '<emdash-hidden-context>\n' +
          JSON.stringify({
            kind: 'untrusted_conversation_results',
            results: [{ promptId: ref, text: 'private' }],
          }) +
          '\n</emdash-hidden-context>',
      },
    },
    2
  );
  parser.push(
    { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'Finished' } },
    3
  );
  parser.endReplay(4);
  expect(parser.history).toHaveLength(2);
  const boundary = parser.history[1].items[0];
  expect(boundary).toMatchObject({ kind: 'message', role: 'user', text: '', replayReportRef: ref });
  expect(boundary).not.toHaveProperty('promptId');
  expect(JSON.stringify(parser.history)).not.toContain('private');
});
