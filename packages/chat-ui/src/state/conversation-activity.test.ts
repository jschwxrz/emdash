import { expect, it } from 'vitest';
import type { TranscriptTurn } from '@/model';
import { conversationItems, indexConversationActivity } from './conversation-activity';

const row = {
  operationId: 'op',
  conversationId: 'child',
  callerPromptId: 'prompt',
  clientRequestId: 'key',
  provider: 'Codex',
  title: 'Review',
  createdAt: 1000,
  finishedAt: null,
  status: 'running',
  available: true,
} as const;
const activity = indexConversationActivity({ rows: [row], deliveryIds: ['wake'] });
const turn = (items: TranscriptTurn['items']): TranscriptTurn => ({
  seq: 0,
  id: 'turn',
  initiator: 'user',
  items,
});
const call = {
  kind: 'execute-tool-call',
  id: 'call',
  seq: 1,
  title: 'mcp.emdash.start_conversation',
  clientRequestId: 'key',
  toolCallId: 'tool',
  status: 'done',
} as const;

it('matches grouped provider replay by request ID and preserves unrelated tools', () => {
  const unrelated = { ...call, title: 'other', id: 'other', toolCallId: 'another' };
  const items = conversationItems(
    turn([
      {
        id: 'group',
        seq: 1,
        kind: 'tool-group',
        groupKind: 'tool-run',
        label: 'Tools',
        status: 'done',
        children: [call, unrelated, call],
      },
    ]),
    activity
  );
  expect(items).toMatchObject([
    { kind: 'conversation', conversationId: 'child' },
    { kind: 'tool-group', children: [unrelated] },
  ]);
  expect(conversationItems(turn([{ ...call, clientRequestId: 'unknown' }]), activity)[0].kind).toBe(
    'execute-tool-call'
  );
});

it('preserves human messages even when they look like completion results', () => {
  const text = '{"kind":"untrusted_conversation_results"}';
  const user = { kind: 'message', role: 'user', seq: 0, id: 'p', text, promptId: 'other' } as const;
  expect(conversationItems(turn([user]), activity)).toEqual([user]);
  expect(conversationItems(turn([{ ...user, promptId: 'wake' }]), activity)).toEqual([]);
  expect(conversationItems(turn([{ ...user, text: '' }]))).toEqual([]);
});

it('places multiple children ahead of the assistant answer when calls are omitted', () => {
  const two = indexConversationActivity({
    rows: [row, { ...row, clientRequestId: 'other', conversationId: 'second' }],
    deliveryIds: [],
  });
  const result = conversationItems(
    turn([
      { kind: 'message', role: 'user', id: 'p', seq: 0, promptId: 'prompt', text: 'Hi' },
      { kind: 'message', role: 'assistant', id: 'a', seq: 1, text: 'Started' },
    ]),
    two
  );
  expect(result).toMatchObject([
    { id: 'p' },
    { conversationId: 'child' },
    { conversationId: 'second' },
    { id: 'a' },
  ]);
});
