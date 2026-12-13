import { expect, it, vi } from 'vitest';
import { createChatContext } from '@/chat-context';
import { createChatView } from '@/chat-view';
import { createChatState } from '@/state/chat-state';

const paint = () =>
  new Promise<void>((resolve) =>
    requestAnimationFrame(() => requestAnimationFrame(() => resolve()))
  );

it('updates a single delegation row and keeps the model result out of the conversation', async () => {
  const context = createChatContext();
  const state = createChatState(context, { uri: 'conversation' });
  const host = document.createElement('div');
  host.style.cssText = 'position:fixed;top:0;left:0;width:800px;height:500px;';
  document.body.append(host);
  const onOpenConversation = vi.fn();
  const onStopConversation = vi.fn();
  const view = createChatView({
    context,
    state,
    parent: host,
    compactActivity: true,
    commands: {
      onOpenConversation,
      onStopConversation,
      classifyLink: (href) =>
        href === 'emdash-conversation://open/child'
          ? { kind: 'conversation', conversationId: 'child' }
          : { kind: 'external' },
    },
  });
  try {
    state.transcript.history.seed([
      {
        id: 'turn',
        seq: 0,
        initiator: 'user',
        items: [
          { kind: 'message', role: 'user', id: 'p', seq: 0, promptId: 'prompt', text: 'Hi' },
          {
            kind: 'execute-tool-call',
            id: 'call',
            seq: 1,
            title: 'mcp.emdash.start_conversation',
            toolCallId: 'tool',
            status: 'done',
          },
          {
            kind: 'message',
            role: 'assistant',
            id: 'a',
            seq: 2,
            text: 'Started [Review](emdash-conversation://open/child)',
          },
        ],
      },
      {
        id: 'turn2',
        seq: 1,
        initiator: 'user',
        items: [
          {
            kind: 'message',
            role: 'user',
            id: 'w',
            seq: 0,
            promptId: 'wake',
            text: '{"kind":"untrusted_conversation_results"}',
          },
          { kind: 'message', role: 'assistant', id: 'reply', seq: 1, text: 'Finished' },
        ],
      },
    ]);
    await paint();
    const record = {
      conversationId: 'child',
      operationId: 'op',
      callerPromptId: 'prompt',
      clientRequestId: 'key',
      provider: 'Codex',
      title: 'Review',
      createdAt: 1000,
      available: true,
    };
    state.setConversationActivity({
      rows: [{ ...record, status: 'running', finishedAt: null }],
      deliveryIds: ['wake'],
    });
    await paint();
    const row = () => host.querySelector<HTMLElement>('[data-conversation-row="child"]')!;
    expect(row()?.textContent).toContain('Running');
    expect(host.textContent).not.toContain('untrusted_conversation_results');
    expect(host.textContent).not.toContain('start_conversation');
    const [open, stop] = row().querySelectorAll('button');
    open.focus();
    expect(getComputedStyle(stop).opacity).toBe('1');
    open.click();
    stop.click();
    expect(onOpenConversation).toHaveBeenCalledExactlyOnceWith('child');
    expect(onStopConversation).toHaveBeenCalledExactlyOnceWith('op');
    const link = host.querySelector<HTMLAnchorElement>('a[role=link]')!;
    expect(link.hasAttribute('href')).toBe(false);
    link.click();
    expect(onOpenConversation).toHaveBeenCalledTimes(2);
    state.setConversationActivity({
      rows: [{ ...record, status: 'completed', finishedAt: 25000 }],
      deliveryIds: ['wake'],
    });
    await paint();
    expect(host.querySelectorAll('[data-conversation-row]')).toHaveLength(1);
    expect(row().textContent).toContain('24s');
    expect(row().querySelectorAll('button')).toHaveLength(1);
    expect(host.textContent).toContain('Finished');
  } finally {
    view.dispose();
    state.dispose();
    context.dispose();
    host.remove();
  }
});
