import { randomUUID } from 'node:crypto';
import { LOCAL_HOST_REF } from '@emdash/core/primitives/host/api';
import { ok } from '@emdash/shared';
import { createScope } from '@emdash/shared/concurrency';
import { openFixture } from '@tooling/utils/db';
import { expect, it, vi } from 'vitest';
import { createConversationRegistry } from '../api/node/registry';
import { createConversationBackend } from './wire-controller';

it('routes human input, a sibling review and a recovered wake through one desktop backend', async () => {
  const fixture = await openFixture('empty');
  const { db, sqlite } = fixture;
  sqlite.exec(`
    INSERT INTO projects(id,name) VALUES ('project','Project');
    INSERT INTO workspaces(id,type,kind,location,path,observed_git) VALUES ('workspace','local','worktree','local','/tmp/review','{"v":1,"branch":"review"}');
    INSERT INTO tasks(id,project_id,name,status,workspace_id,task_branch) VALUES ('task','project','Task','running','workspace','review');
  `);
  const registry = createConversationRegistry(db);
  for (const id of ['parent', 'reviewer']) {
    registry.register({
      id,
      projectId: 'project',
      taskId: 'task',
      title: 'Review',
      provider: 'codex',
      type: 'acp',
      location: 'local',
      sshConnectionId: null,
    });
  }
  const active = new Map<string, string>();
  const user = (promptId: string) => ({ kind: 'message', role: 'user', promptId });
  const sendPrompt = vi.fn(
    async ({ conversationId, promptId }: { conversationId: string; promptId: string }) => {
      active.set(conversationId, promptId);
      return ok({ queued: false });
    }
  );
  const acp = {
    sendPrompt,
    session: {
      state: ({ conversationId }: { conversationId: string }, name: string) => ({
        async snapshot() {
          if (name === 'config')
            return { data: { options: [{ id: 'mode', currentValue: 'read-only' }] } };
          const promptId = active.get(conversationId);
          return {
            data: {
              activeTurnId: promptId ? 'control' : null,
              transcript: {
                generation: 'gen',
                activeTurn: promptId ? { id: 'exchange', items: [user(promptId)] } : null,
              },
              lifecycle: promptId ? 'working' : 'ready',
              queuedPrompts: [],
              pendingPermissions: [],
              canSubmit: true,
            },
          };
        },
      }),
    },
    loadHistory: async () =>
      ok({
        kind: 'available',
        position: { generation: 'gen' },
        turns: [
          {
            id: 'exchange',
            items: [
              user(sendPrompt.mock.calls[1][0].promptId),
              { kind: 'thinking', text: 'private' },
              { kind: 'message', role: 'assistant', text: 'reviewed' },
            ],
            outcome: { kind: 'done' },
          },
        ],
      }),
    deleteQueuedPrompt: async () => ok(),
  };
  let scope = createScope();
  const backend = () =>
    createConversationBackend({
      db,
      scope,
      logger: { warn: vi.fn() } as never,
      runtimes: { client: async () => ok({ acp }) } as never,
      projects: { requireAttached: () => ok({} as never) },
      workspaceIdentity: { resolve: async () => ({ host: LOCAL_HOST_REF, path: '/tmp/review' }) },
      terminalFileSources: {} as never,
      sessionLaunchContexts: {} as never,
      taskSessions: {} as never,
      telemetry: {} as never,
      withCompensation: async ({ action }) => action(),
      hostIsReachable: () => true,
    });
  try {
    const first = backend();
    const promptId = randomUUID();
    await first.controller.call('acp.sendPrompt', {
      conversationId: 'parent',
      promptId,
      prompt: { text: 'start' },
    });
    const op = await first.coordinator!.request(
      { conversationId: 'parent', generation: 'gen', turnId: 'control', promptId },
      {
        clientRequestId: 'one',
        targetId: 'reviewer',
        provider: 'codex',
        mode: 'approval-required',
        text: 'review',
      }
    );
    expect(op.status).toBe('running');
    expect(sendPrompt.mock.calls[1][0]).toMatchObject({
      promptId: op.promptId,
      expectedIdle: { mode: 'read-only', generation: 'gen' },
    });
    await scope.dispose();
    active.clear();
    scope = createScope();
    const next = backend();
    await next.coordinator!.reconcile();
    expect(next.coordinator!.read('parent', op.promptId)).toMatchObject({
      result: 'reviewed',
      status: 'completed',
    });
    expect(sendPrompt).toHaveBeenCalledTimes(3);
    expect(sendPrompt.mock.calls[2][0]).toMatchObject({
      conversationId: 'parent',
      prompt: { text: '', hiddenContext: expect.stringContaining('reviewed') },
    });
    expect(JSON.stringify(sendPrompt.mock.calls[2][0])).not.toContain('private');
    await next.controller.call('acp.sendPrompt', {
      conversationId: 'parent',
      promptId: randomUUID(),
      prompt: { text: 'take over' },
    });
    await next.coordinator!.reconcile();
    expect(sendPrompt).toHaveBeenCalledTimes(4);
  } finally {
    await scope.dispose();
    fixture.close();
  }
});
