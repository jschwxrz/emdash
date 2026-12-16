import { beforeEach, describe, expect, it, vi } from 'vitest';
import { registerNotificationOpenHandler } from '@core/primitives/notifications/browser/open-handlers';
import { openLinkedConversation } from './open-linked-conversation';

const { resolve, error } = vi.hoisted(() => ({ resolve: vi.fn(), error: vi.fn() }));
vi.mock('@core/features/orchestration/api/browser/client', () => ({
  getOrchestrationClient: async () => ({ resolve }),
}));
vi.mock('@emdash/ui/react/primitives', () => ({ toast: { error } }));

describe('opening delegated chats', () => {
  const parent = { projectId: 'local', taskId: 'original', conversationId: 'parent' };
  const child = { projectId: 'remote', taskId: 'worktree', conversationId: 'child' };
  const open = vi.fn();
  beforeEach(() => {
    vi.resetAllMocks();
    return registerNotificationOpenHandler('task', open);
  });

  it.each([
    [parent, child],
    [child, parent],
  ])('opens a verified link from %o to %o', async (source, target) => {
    resolve.mockResolvedValue(target);
    await openLinkedConversation(source.conversationId, target.conversationId);
    expect(resolve).toHaveBeenCalledWith({
      conversationId: source.conversationId,
      targetId: target.conversationId,
    });
    expect(open).toHaveBeenCalledWith({ kind: 'task', ...target }, target.conversationId);
    expect(error).not.toHaveBeenCalled();
  });

  it('keeps unavailable links closed and replaces repeated errors in place', async () => {
    resolve.mockResolvedValue(null);
    await openLinkedConversation(parent.conversationId, 'missing');
    await openLinkedConversation(parent.conversationId, 'missing');
    expect(open).not.toHaveBeenCalled();
    expect(error).toHaveBeenCalledWith('This conversation is unavailable', {
      id: expect.any(String),
    });
    expect(error.mock.calls[0]).toEqual(error.mock.calls[1]);
  });
});
