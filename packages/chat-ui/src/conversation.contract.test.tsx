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
  const onPinConversationTask = vi.fn();
  const view = createChatView({
    context,
    state,
    parent: host,
    compactActivity: true,
    commands: {
      onOpenConversation,
      subagentIcon: (id) =>
        id === 'codex'
          ? 'data:image/svg+xml,%3Csvg xmlns="http://www.w3.org/2000/svg"/%3E'
          : undefined,
      onStopConversation,
      onPinConversationTask,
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
            id: 'before',
            seq: 1,
            title: 'before',
            command: 'before',
            toolCallId: 'before',
            status: 'done',
          },
          {
            kind: 'execute-tool-call',
            id: 'call',
            seq: 2,
            title: 'mcp.emdash.start_conversation',
            toolCallId: 'tool',
            status: 'done',
          },
          {
            kind: 'execute-tool-call',
            id: 'after',
            seq: 3,
            title: 'mcp.emdash.emdash_capabilities',
            command: 'mcp.emdash.emdash_capabilities',
            toolCallId: 'after',
            status: 'done',
          },
          {
            kind: 'message',
            role: 'assistant',
            id: 'a',
            seq: 4,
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
      providerId: 'codex',
      title: 'Review',
      createdAt: 1000,
      available: true,
    };
    const messages = [
      {
        conversationId: 'child',
        promptId: 'wake',
        providerId: 'codex',
        title: 'Review',
        available: true,
        report: {
          sourcePromptId: 'result',
          text: 'hello [untrusted](https://example.test)',
          status: 'completed',
          truncated: false,
        },
      },
    ];
    state.setConversationActivity({
      rows: [
        { ...record, available: false, preparing: true, status: 'provisioning', finishedAt: null },
      ],
      messages: [],
    });
    await paint();
    expect(host.textContent).toContain('Preparing…');
    host.querySelector<HTMLButtonElement>('[aria-label="Stop Review"]')!.click();
    expect(onStopConversation).toHaveBeenCalledExactlyOnceWith('op');
    onStopConversation.mockClear();
    state.setConversationActivity({
      rows: [{ ...record, status: 'running', finishedAt: null }],
      messages,
    });
    await paint();
    const row = () => host.querySelector<HTMLElement>('[data-conversation-row="child"]')!;
    expect(row()?.textContent).toContain('Running');
    expect(row().textContent).not.toContain('Codex');
    expect(row().querySelector('img')).not.toBeNull();
    expect(row().querySelector('[data-agent-status="running"]')).not.toBeNull();
    const runningTop = row().getBoundingClientRect().top;
    expect(host.textContent).not.toContain('emdash_capabilities');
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
    const task = {
      id: 'task',
      projectId: 'project',
      name: 'Isolated review',
      branch: 'review-branch',
      worktree: true,
      pinned: false,
    };
    const isolated = { ...record, task, status: 'running', finishedAt: null } as const;
    state.setConversationActivity({
      rows: [{ ...isolated, approval: 'Run tests' }],
      messages,
    });
    await paint();
    expect(row().textContent).toContain('Needs approval');
    expect(row().textContent).toContain('Codex · Isolated review · review-branch · Run tests');
    const pin = () =>
      row().querySelector<HTMLButtonElement>('[aria-label="Pin task Isolated review"]')!;
    pin().click();
    expect(onPinConversationTask).toHaveBeenCalledExactlyOnceWith('child', 'task', true);
    const previousStop = row().querySelector<HTMLButtonElement>('[aria-label="Stop Review"]')!;
    state.setConversationActivity({
      rows: [
        { ...isolated, status: 'superseded', finishedAt: 12000, task: { ...task, pinned: true } },
      ],
      messages,
    });
    await paint();
    expect(row().textContent).toContain('Taken over');
    expect(row().textContent).toContain('Worktree · Isolated review · review-branch');
    expect(row().querySelector('[aria-label="Stop Review"]')).toBeNull();
    expect(pin().getAttribute('aria-pressed')).toBe('true');
    pin().click();
    expect(onPinConversationTask).toHaveBeenLastCalledWith('child', 'task', false);
    state.setConversationActivity({ rows: [{ ...isolated, operationId: 'next' }], messages });
    await paint();
    previousStop.click();
    expect(onStopConversation).toHaveBeenCalledTimes(1);
    row().querySelector<HTMLButtonElement>('[aria-label="Stop Review"]')!.click();
    expect(onStopConversation).toHaveBeenLastCalledWith('next');
    state.setConversationActivity({ rows: [{ ...isolated, interrupted: true }], messages });
    await paint();
    expect(row().textContent).toContain('Connection interrupted');
    expect(row().querySelector('[aria-label="Stop Review"]')).toBeNull();
    const finished = { ...record, status: 'completed', finishedAt: 25000 } as const;
    state.setConversationActivity({ rows: [{ ...finished, deliveryUnknown: true }], messages: [] });
    await paint();
    expect(row().textContent).toContain('Delivery uncertain');
    expect(host.querySelector('[data-agent-message]')).toBeNull();
    state.setConversationActivity({ rows: [{ ...finished, available: false }], messages });
    await paint();
    expect(row().textContent).toContain('Unavailable');
    expect(row().querySelector('button')!.disabled).toBe(true);
    state.setConversationActivity({
      rows: [{ ...record, status: 'completed', finishedAt: 25000 }],
      messages,
    });
    await paint();
    expect(row().getBoundingClientRect().top).toBe(runningTop);
    expect(row().querySelector('[data-agent-status="done"]')).not.toBeNull();
    expect(row().textContent).toContain('Completed');
    expect(row().textContent).toContain('24s');
    expect(row().querySelectorAll('button')).toHaveLength(1);
    row().querySelector('button')!.click();
    expect(onOpenConversation).toHaveBeenCalledTimes(3);
    expect(host.textContent).not.toContain('emdash_capabilities');
    const report = host.querySelector<HTMLElement>('[data-agent-message="child"]')!;
    const bounds = report.getBoundingClientRect();
    expect(bounds.height).toBe(36);
    expect(bounds.width).toBeGreaterThan(115);
    expect(bounds.width).toBeLessThan(400);
    expect(report.textContent).toContain('Review');
    expect(report.textContent).not.toContain('hello');
    expect(host.textContent).toMatch(/Started.*Agent.*Review.*Finished/s);
    const toggle = report.querySelector<HTMLButtonElement>('[data-collapse-id]')!;
    toggle.click();
    await expect.poll(() => report.textContent).toContain('hello');
    await expect.poll(() => report.getBoundingClientRect().height).toBeGreaterThan(bounds.height);
    expect(report.querySelector('a')).toBeNull();
    report.querySelector<HTMLButtonElement>('[aria-label="Open Review"]')!.click();
    expect(onOpenConversation).toHaveBeenCalledTimes(4);
    toggle.click();
    const worked = Array.from(host.querySelectorAll<HTMLElement>('[data-collapse-id]')).find((el) =>
      el.textContent?.includes('Worked')
    )!;
    worked.click();
    await expect.poll(() => host.textContent).toContain('emdash_capabilities');
    expect(host.querySelectorAll('[data-conversation-row]')).toHaveLength(1);
    expect(host.textContent).toContain('Finished');
  } finally {
    view.dispose();
    state.dispose();
    context.dispose();
    host.remove();
  }
});

it('shows a pending assignment as one agent message before and after acceptance', async () => {
  const context = createChatContext();
  const state = createChatState(context, { uri: 'child' });
  const host = document.createElement('div');
  host.style.cssText = 'position:fixed;top:0;left:0;width:800px;height:500px;';
  document.body.append(host);
  const view = createChatView({ context, state, parent: host, commands: {} });
  try {
    const promptId = 'initial';
    state.setConversationActivity({
      rows: [],
      messages: [
        {
          promptId,
          conversationId: 'parent',
          providerId: 'codex',
          title: 'Review',
          available: true,
        },
      ],
    });
    state.session.setPendingPrompt({ id: promptId, text: 'Check build' });
    await paint();
    expect(host.querySelectorAll('[data-agent-message="parent"]')).toHaveLength(1);
    state.transcript.history.seed([
      {
        id: 'first',
        seq: 0,
        initiator: 'user',
        items: [
          { kind: 'message', role: 'user', id: 'recorded', seq: 0, promptId, text: 'Check build' },
        ],
      },
    ]);
    await paint();
    expect(state.session.state.pendingPrompt).toBeNull();
    expect(host.querySelectorAll('[data-agent-message="parent"]')).toHaveLength(1);
  } finally {
    view.dispose();
    state.dispose();
    context.dispose();
    host.remove();
  }
});
