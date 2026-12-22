import { hostRef } from '@emdash/core/primitives/host/api';
import { activationMcpContract } from '@emdash/core/primitives/mcp/api';
import { acpModeKey, type ProviderConfigOption } from '@emdash/core/runtimes/acp/api/client';
import { createScope } from '@emdash/shared/concurrency';
import { remote, snapshot, whenReady } from '@emdash/wire/state';
import { createTestWire } from '@emdash/wire/testing';
import { openFixture } from '@tooling/utils/db';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { listPlugins } from '@core/features/agents/api/node/plugin-registry';
import { createConversationRegistry } from '@core/features/conversations/api/node/registry';
import type { CreateTaskParams } from '@core/primitives/tasks/api';
import { appDbPokes } from '@core/services/app-db/node/pokes';
import { orchestrationDeliveries, orchestrationWatches } from '@core/services/app-db/node/schema';
import { orchestrationContract } from '../api/contract';
import { conversationActivity, resolveConversation } from './activity';
import { conversationScope } from './conversation-scope';
import { OrchestrationCoordinator } from './coordinator';
import { bindToolBackend } from './mcp/backend';
import { EmdashMcpServer } from './mcp/http-server';
import { executeAction, mutations } from './mcp/tools/actions';
import { orchestrationSupport } from './permissions';
import {
  SelectionError,
  defaultLimits,
  type Completion,
  type CoordinatorSessions,
  type Snapshot,
} from './policy';
import { destinations } from './task-scope';
import { createOrchestrationController } from './wire-controller';

const caller = { conversationId: 'parent', promptId: 'human', generation: 'gen', turnId: 'turn' };
const input = {
  clientRequestId: 'key',
  provider: 'codex',
  mode: 'approval-required' as const,
  text: 'review this',
};
const idle = (): Snapshot => ({
  generation: 'gen',
  mode: 'read-only',
  active: null,
  queued: [],
  blocked: false,
});
function active(promptId: string): Snapshot['active'] {
  return { promptId, turnId: 'turn', transcriptTurnId: 'transcript' };
}

function hermesMode(currentValue: string) {
  const option: ProviderConfigOption = {
    id: 'edit_approval_policy',
    category: 'mode',
    type: 'select',
    name: 'Edits',
    currentValue,
    options: ['ask', 'workspace_session', 'session'].map((value) => ({ value, name: value })),
  };
  return acpModeKey([option]);
}

describe('conversation orchestration', () => {
  let fixture: Awaited<ReturnType<typeof openFixture>>;
  let coordinator: OrchestrationCoordinator;
  let sessions: CoordinatorSessions;
  let now: number;
  const states = new Map<string, Snapshot>();
  const completed = new Map<string, Completion>();
  const sent: { conversationId: string; promptId: string; text: string }[] = [];
  const cancel = vi.fn<CoordinatorSessions['cancel']>();
  const report = vi.fn();
  const watches = () => fixture.db.select().from(orchestrationWatches).all();
  const deliveries = () => fixture.db.select().from(orchestrationDeliveries).all();
  function restart(limits = defaultLimits) {
    coordinator?.dispose();
    coordinator = new OrchestrationCoordinator(fixture.db, sessions, report, limits, () => now);
  }
  function seed(id: string, provider = 'codex') {
    createConversationRegistry(fixture.db).register({
      id,
      projectId: 'project',
      taskId: 'task',
      title: 'Review',
      provider,
      type: 'acp',
      location: 'local',
      sshConnectionId: null,
    });
    states.set(id, idle());
  }
  function complete(op: { conversationId: string; promptId: string }, text = 'finished') {
    completed.set(op.promptId, { turnId: 'transcript', status: 'completed', text });
    states.set(op.conversationId, idle());
  }
  function human() {
    coordinator.humanInput('parent', 'human');
    states.set('parent', { ...idle(), active: active('human') });
  }
  beforeEach(async () => {
    now = 1000;
    fixture = await openFixture('empty');
    fixture.sqlite.exec(`
      INSERT INTO projects(id,name) VALUES ('project','Project');
      INSERT INTO workspaces(id,type,kind,location,path,observed_git) VALUES ('workspace','local','worktree','local','/tmp/review','{"v":1,"branch":"review"}');
      INSERT INTO tasks(id,project_id,name,status,workspace_id,task_branch) VALUES ('task','project','Task','running','workspace','review');
    `);
    sent.length = 0;
    states.clear();
    completed.clear();
    vi.clearAllMocks();
    seed('parent');
    sessions = {
      create: async ({ id, provider, options }) => {
        seed(id, provider);
        states.set(id, { ...idle(), mode: options.mode ?? '' });
      },
      configure: vi.fn(async (_id, _selection, guard) => guard()),
      start: async (_, guard) => guard(),
      snapshot: async (id) => states.get(id) ?? null,
      completion: async (_id, _gen, promptId) => completed.get(promptId) ?? null,
      send: async (conversationId, promptId, text, _expected, guard) => {
        await guard();
        sent.push({ conversationId, promptId, text });
        states.set(conversationId, { ...idle(), mode: _expected.mode, active: active(promptId) });
      },
      dequeue: async (id, promptId) => {
        const state = states.get(id);
        if (state) state.queued = state.queued.filter((p) => p !== promptId);
      },
      cancel,
    };
    restart();
    human();
  });
  afterEach(() => {
    coordinator.dispose();
    fixture.close();
  });

  function seedRemote() {
    fixture.sqlite.exec(`
      INSERT INTO ssh_connections(id,name,host,username) VALUES ('ssh-1','Build','build.invalid','dev');
      INSERT INTO workspaces(id,type,kind,location,ssh_connection_id,path)
        VALUES ('remote-root','project-ssh','repository','remote','ssh-1','/remote');
      INSERT INTO projects(id,name,repository_workspace_id,base_ref) VALUES ('remote','Build project','remote-root','main');
      INSERT INTO tasks(id,project_id,name,status,workspace_id,task_branch) VALUES ('remote-task','remote','Remote task','running','remote-root','main');
    `);
  }

  it.each([
    { isolated: false, provider: 'codex' },
    { isolated: true, provider: 'codex' },
    { isolated: true, provider: 'hermes' },
  ])(
    'requires a connected, approved destination and reconciles remote $provider work once (isolated $isolated)',
    async ({ isolated, provider }) => {
      seedRemote();
      const parentMode = provider === 'hermes' ? 'agent-full-access' : 'read-only';
      states.set('parent', { ...idle(), mode: parentMode, active: active('human') });
      const send = vi.spyOn(sessions, 'send');
      const { sqlite, db } = fixture;
      const owner = createScope();
      const source = conversationScope(db, 'parent', 'acp');
      if (!source) throw new Error('missing caller');
      const remote = hostRef('remote', 'ssh-1');
      const confirm = vi.fn(async (_detail: string) => true);
      let connected = false;
      const createTask = vi.fn(
        async (
          params: CreateTaskParams,
          opts: { guard: (host: typeof remote) => Promise<void>; parentTaskId?: string }
        ) => {
          expect(params.projectId).toBe('remote');
          expect(opts.parentTaskId).toBeUndefined();
          await opts.guard(remote);
          sqlite
            .prepare(
              "INSERT INTO workspaces(id,type,kind,location,ssh_connection_id,path) VALUES (?, 'project-ssh','worktree','remote','ssh-1','/remote/new')"
            )
            .run('ws-' + params.id);
          sqlite
            .prepare(
              "INSERT INTO tasks(id,project_id,name,status,workspace_id) VALUES (?,'remote','New task','running',?)"
            )
            .run(params.id, 'ws-' + params.id);
          return { success: true };
        }
      );
      bindToolBackend(owner, db, {
        coordinator,
        attachedHost: () => remote,
        tasks: {
          createTask,
          provisionWorkspace: async () => ({ success: true, data: { sshConnectionId: 'ssh-1' } }),
        } as never,
        catalogs: async () => new Map(),
        cached: () => null,
        runtimes: {} as never,
      });
      sessions.create = async ({ id, provider, taskId, projectId, options }) => {
        expect(projectId).toBe('remote');
        createConversationRegistry(db).register({
          id,
          projectId,
          taskId,
          title: 'Remote review',
          provider,
          type: 'acp',
          location: 'remote',
          sshConnectionId: 'ssh-1',
        });
        states.set(
          id,
          provider === 'hermes'
            ? { ...idle(), mode: hermesMode(options.edit_approval_policy ?? 'ask') }
            : idle()
        );
      };
      const ctx = {
        db,
        caller: source,
        confirm,
        signal: new AbortController().signal,
        check: () => {},
        canTarget: () => connected,
      };
      const args = {
        clientRequestId: 'remote-launch',
        projectId: 'remote',
        provider,
        prompt: 'check the build',
      };
      const run = () =>
        executeAction(
          ctx,
          provider === 'hermes'
            ? {
                name: 'create_task',
                args: mutations.create_task.parse({ ...args, title: 'Remote review' }),
              }
            : {
                name: 'start_conversation',
                args: mutations.start_conversation.parse({
                  ...args,
                  ...(isolated ? { workspace: 'new_worktree' } : { taskId: 'remote-task' }),
                }),
              }
        );
      try {
        expect(destinations(db, source.hostRef, ctx.canTarget)).toEqual([]);
        await expect(run()).rejects.toThrow(/unavailable/);
        expect(confirm).not.toHaveBeenCalled();
        connected = true;
        confirm.mockResolvedValueOnce(false);
        await expect(run()).rejects.toThrow(/approved/);
        expect(sent).toHaveLength(0);
        expect(createTask).not.toHaveBeenCalled();
        const op = await run();
        if (!('conversationId' in op)) throw new Error('missing receipt');
        expect(op).toMatchObject({ hostRef: 'remote:ssh-1', status: 'running' });
        expect(await run()).toEqual(op);
        expect(confirm).toHaveBeenCalledTimes(2);
        if (provider === 'hermes') {
          expect(confirm.mock.calls[1][0]).toContain('Build project');
          expect(confirm.mock.calls[1][0]).toContain('Build');
          expect(confirm.mock.calls[1][0]).toContain('Hermes Agent');
          expect(confirm.mock.calls[1][0]).toContain('check the build');
          expect(confirm.mock.calls[1][0]).not.toMatch(
            /local:local|remote:ssh-1|inherit permissions/
          );
          expect(send.mock.calls[0][3].confirmUntil).toBeUndefined();
          expect(send.mock.calls[0][3].mode).toBe(hermesMode('session'));
        }
        expect(createTask).toHaveBeenCalledTimes(isolated ? 1 : 0);
        expect(watches()[0]).toMatchObject({
          targetHostRef: 'remote:ssh-1',
          targetProjectId: 'remote',
        });
        expect(resolveConversation(db, 'parent', op.conversationId)?.projectId).toBe('remote');
        expect(resolveConversation(db, op.conversationId, 'parent')?.projectId).toBe('project');
        expect(conversationActivity(db, op.conversationId).messages[0]?.available).toBe(true);
        expect(conversationActivity(db, 'parent').rows[0]?.available).toBe(true);
        expect(conversationActivity(db, 'parent').rows[0].task).toMatchObject({
          projectId: 'remote',
          worktree: isolated,
          pinned: false,
        });
        seed('unrelated');
        expect(resolveConversation(db, 'unrelated', op.conversationId)).toBeNull();
        expect(resolveConversation(db, op.conversationId, 'unrelated')).toBeNull();
        const snapshot = sessions.snapshot;
        sessions.snapshot = async (id) => {
          if (id === op.conversationId && !connected) throw new Error('disconnected');
          return snapshot(id);
        };
        connected = false;
        complete(op, 'remote done');
        states.set('parent', { ...idle(), mode: parentMode });
        await coordinator.reconcile();
        expect(watches()[0].status).toBe('running');
        expect(conversationActivity(db, 'parent').rows[0].interrupted).toBe(true);
        expect(sent).toHaveLength(1);
        connected = true;
        restart();
        await coordinator.reconcile();
        await coordinator.reconcile();
        if (provider === 'hermes') {
          // create_task starts independent work, without a completion callback.
          expect(watches()[0].status).toBe('completed');
          expect(deliveries()).toHaveLength(0);
          expect(sent).toHaveLength(1);
          return;
        }
        expect(deliveries()[0]).toMatchObject({ status: 'accepted' });
        expect(sent).toHaveLength(2);
        expect(conversationActivity(db, 'parent').messages[0]?.report?.text).toBe('remote done');
        expect(conversationActivity(db, 'parent').rows[0].interrupted).toBeUndefined();
      } finally {
        await owner.dispose();
      }
    }
  );

  it('keeps a remote wake pending if its route disappears before dispatch', async () => {
    seedRemote();
    createConversationRegistry(fixture.db).register({
      id: 'remote-parent',
      projectId: 'remote',
      taskId: 'remote-task',
      title: 'Remote parent',
      provider: 'codex',
      type: 'acp',
      location: 'remote',
      sshConnectionId: 'ssh-1',
    });
    const remoteTurn = { ...caller, conversationId: 'remote-parent' };
    states.set('remote-parent', { ...idle(), active: active('human') });
    coordinator.humanInput('remote-parent', 'human');
    sessions.create = async ({ id, provider, projectId, taskId }) => {
      createConversationRegistry(fixture.db).register({
        id,
        projectId,
        taskId,
        title: 'Worker',
        provider,
        type: 'acp',
        location: 'remote',
        sshConnectionId: 'ssh-1',
      });
      states.set(id, idle());
    };
    const op = await coordinator.request(remoteTurn, input);
    complete(op);
    states.set('remote-parent', idle());
    const send = sessions.send;
    sessions.send = async () => {
      throw new Error('route unavailable');
    };
    await coordinator.reconcile();
    expect(deliveries()[0].status).toBe('pending');
    sessions.send = send;
    await coordinator.reconcile();
    await coordinator.reconcile();
    expect(deliveries()[0].status).toBe('accepted');
    expect(sent.filter((s) => s.conversationId === 'remote-parent')).toHaveLength(1);
  });

  it.each(['finish', 'cancel', 'takeover', 'restart'] as const)(
    'handles a queued follow-up on %s',
    async (outcome) => {
      const first = await coordinator.request(caller, input);
      const follow = await coordinator.request(caller, {
        ...input,
        clientRequestId: 'next',
        text: 'next',
        targetId: first.conversationId,
        placement: 'queue',
      });
      expect(follow.status).toBe('waiting');
      expect(conversationActivity(fixture.db, 'parent').rows).toMatchObject([
        { operationId: first.operationId, status: 'running' },
      ]);
      expect(sent).toHaveLength(1);
      if (outcome === 'cancel')
        expect(await coordinator.cancel(caller, follow.operationId)).toBe(true);
      if (outcome === 'takeover') coordinator.humanInput(first.conversationId, 'human-takeover');
      if (outcome === 'restart') restart();
      complete(first);
      await coordinator.reconcile();
      expect(sent).toHaveLength(outcome === 'finish' ? 2 : 1);
      if (outcome === 'finish')
        expect(conversationActivity(fixture.db, 'parent').rows).toMatchObject([
          { operationId: follow.operationId, clientRequestId: 'key', status: 'running' },
        ]);
      expect(coordinator.status('parent', follow.operationId).status).toBe(
        {
          finish: 'running',
          cancel: 'cancelled',
          takeover: 'superseded',
          restart: 'unknown',
        }[outcome]
      );
    }
  );

  it('reserves worktree capacity and enforces the ceiling before creating a task', async () => {
    restart({ ...defaultLimits, launches: 1, concurrent: 1 });
    human();
    await expect(
      coordinator.reserveTask(caller, 'bad', 'bad', { provider: 'codex', mode: 'full-access' })
    ).rejects.toThrow();
    const release = await coordinator.reserveTask(caller, 'task', input.clientRequestId, input);
    await expect(coordinator.reserveTask(caller, 'second', 'other')).rejects.toThrow('budget');
    await expect(coordinator.request(caller, { ...input, taskId: 'task' })).resolves.toMatchObject({
      status: 'running',
    });
    release();
    await expect(coordinator.reserveTask(caller, 'third', 'third')).rejects.toThrow('budget');
  });

  it('fails unsupported selections without submitting a prompt or replaying the launch', async () => {
    sessions.configure = vi.fn(async () => {
      throw new SelectionError('Unsupported effort');
    });
    const request = { ...input, model: 'new', effort: 'low' };
    await expect(coordinator.request(caller, request)).rejects.toThrow('Unsupported effort');
    expect(watches()[0].status).toBe('failed');
    await expect(coordinator.request(caller, request)).resolves.toMatchObject({ status: 'failed' });
    await expect(coordinator.request(caller, { ...request, effort: 'high' })).rejects.toThrow();
    await expect(coordinator.request(caller, { ...request, fastMode: false })).rejects.toThrow();
    expect(sessions.configure).toHaveBeenCalledTimes(1);
    expect(sent).toHaveLength(0);
  });

  it('applies an explicit Fast mode opt-out even when no other option is requested', async () => {
    const op = await coordinator.request(caller, { ...input, fastMode: false });
    expect(sessions.configure).toHaveBeenCalledExactlyOnceWith(
      op.conversationId,
      { fastMode: false },
      expect.any(Function)
    );
    await expect(
      coordinator.request(caller, {
        ...input,
        targetId: op.conversationId,
        clientRequestId: 'follow',
        fastMode: true,
      })
    ).rejects.toThrow('Launch options require a new conversation');
  });

  it('stops a launch when activation access is revoked during provisioning', async () => {
    let valid = true;
    sessions.start = async () => {
      valid = false;
    };
    await expect(
      coordinator.request(caller, input, () => {
        if (!valid) throw new Error('revoked');
      })
    ).rejects.toThrow('revoked');
    expect(sent).toHaveLength(0);
  });

  it.each([
    ['read-only', true],
    ['workspace-write', true],
    ['agent', true],
    ['agent-full-access', false],
  ] as const)(
    'checks host setup permissions for %s before provisioning',
    async (mode, required) => {
      states.set('parent', { ...idle(), mode, active: active('human') });
      const confirm = vi.fn(async () => true);
      await coordinator.approve('parent', confirm, 'worktree');
      expect(confirm).toHaveBeenCalledTimes(required ? 1 : 0);
    }
  );

  it('refuses a stale desktop approval when a different prompt takes over', async () => {
    restart();
    await expect(coordinator.approve('parent', async () => false)).rejects.toThrow('declined');
    await expect(
      coordinator.approve('parent', async () => {
        coordinator.humanInput('parent', 'new');
        return true;
      })
    ).rejects.toThrow('superseded');
  });

  it('runs scoped tools through MCP, deduplicates requests, and delivers a sibling result once', async () => {
    const { db, sqlite } = fixture;
    const scope = createScope();
    const confirm = vi.fn(async (_detail: string) => true);
    seedRemote();
    let attached = false;
    const server = new EmdashMcpServer({
      db,
      appVersion: 'test',
      getHostAvailability: () => ({ kind: 'ready', generation: 1 }),
      getSettings: async () => ({ enabled: true, remote: true }),
      logger: { info: vi.fn(), error: vi.fn(), warn: vi.fn() } as never,
      confirm,
    });
    const renameTask = vi.fn(async () => ({ success: true }));
    const createTask = vi.fn(
      async (
        params: CreateTaskParams,
        opts?: { parentTaskId?: string; guard: () => Promise<void> }
      ) => {
        await opts?.guard();
        const ws = 'ws-' + params.id;
        sqlite
          .prepare(
            "INSERT INTO workspaces(id,type,kind,location,path) VALUES (?, 'local','worktree','local',?)"
          )
          .run(ws, '/tmp/' + ws);
        sqlite
          .prepare(
            "INSERT INTO tasks(id,project_id,name,status,workspace_id,parent_task_id) VALUES (?, 'project',?,'running',?,?)"
          )
          .run(params.id, params.taskConfig.name, ws, opts?.parentTaskId ?? null);
        return { success: true };
      }
    );
    const provisionWorkspace = vi.fn(async () => ({ success: true, data: {} }));
    bindToolBackend(scope, db, {
      coordinator,
      attachedHost: () => (attached ? hostRef('remote', 'ssh-1') : undefined),
      tasks: { renameTask, createTask, provisionWorkspace } as never,
      runtimes: {
        client: async () =>
          ({
            success: true,
            data: {
              acp: {
                session: {
                  state: () => ({
                    snapshot: async () => ({
                      data: {
                        options: [
                          {
                            id: 'model',
                            type: 'select',
                            category: 'model',
                            name: 'Model',
                            currentValue: 'gpt-6.1-sol',
                            options: [{ value: 'gpt-6.1-sol', name: '6.1 Sol' }],
                          },
                          {
                            id: 'reasoning_effort',
                            type: 'select',
                            category: 'thought_level',
                            name: 'Effort',
                            currentValue: 'low',
                            options: [{ value: 'low', name: 'Low' }],
                          },
                          {
                            id: 'fast-mode',
                            type: 'boolean',
                            category: 'speed',
                            name: 'Fast mode',
                            currentValue: false,
                          },
                        ],
                      },
                    }),
                  }),
                },
              },
              git: {
                checkout: {
                  getChangedFiles: async () => ({
                    success: true,
                    data: { files: [{ path: 'src/main.ts', additions: 3 }, { path: 'other' }] },
                  }),
                },
              },
            },
          }) as never,
      },
      catalogs: async () => new Map(),
      cached: () => null,
    });
    sessions.create = async ({ id, provider, taskId }) => {
      createConversationRegistry(db).register({
        id,
        projectId: 'project',
        taskId,
        title: 'Review',
        provider,
        type: 'acp',
        location: 'local',
        sshConnectionId: null,
      });
      states.set(id, idle());
    };
    const wire = createTestWire(activationMcpContract, server.controller);
    try {
      const reg = await wire.client.acquire({
        conversationId: 'parent',
        providerId: 'codex',
        cwd: '/tmp/review',
      });
      if (!reg) throw new Error('missing registration');
      async function call(name: string, args: Record<string, unknown> = {}) {
        const res = await fetch(reg!.url, {
          method: 'POST',
          headers: {
            Authorization: reg!.authorization,
            'Content-Type': 'application/json',
            Accept: 'application/json, text/event-stream',
          },
          body: JSON.stringify({
            jsonrpc: '2.0',
            id: 1,
            method: 'tools/call',
            params: { name, arguments: args },
          }),
        });
        const body = (await res.json()) as {
          result: { content: { text: string }[]; isError?: boolean };
        };
        const text = body.result.content[0].text;
        if (body.result.isError) throw new Error(text);
        return JSON.parse(text);
      }
      const start = {
        clientRequestId: 'review',
        prompt: 'review',
        title: 'Review',
        model: 'gpt-6.1-sol',
        effort: 'low',
        fastMode: true,
      };
      attached = true;
      await expect(call('emdash_capabilities')).rejects.toThrow('Inactive conversation');
      attached = false;
      await expect(call('start_conversation', start)).rejects.toThrow();
      expect(confirm).not.toHaveBeenCalled();
      await wire.client.accept({ credentialId: reg.credentialId });
      sqlite.exec("INSERT INTO projects(id,name) VALUES ('private','other');");
      expect((await call('list_projects')).projects).toHaveLength(1);
      attached = true;
      const destinations = (await call('list_projects')).projects;
      expect(destinations[1]).toMatchObject({
        projectId: 'remote',
        machine: 'Build',
        hostRef: 'remote:ssh-1',
      });
      expect(JSON.stringify(destinations)).not.toContain('build.invalid');
      const listed = await call('list_tasks', { projectId: 'remote' });
      expect(listed.tasks).toEqual([
        { taskId: 'remote-task', name: 'Remote task', branch: 'main' },
      ]);
      const catalog = await call('emdash_capabilities', { projectId: 'remote' });
      expect(catalog.providerHost).toBe('remote:ssh-1');
      expect(catalog.orchestration.requiresConfirmation).toBe(true);
      expect(catalog.providers.find((p: { id: string }) => p.id === 'codex')?.modelSource).not.toBe(
        'live'
      );
      expect((await call('list_tasks')).tasks[0].conversations[0].conversationId).toBe('parent');
      await expect(call('list_tasks', { projectId: 'private' })).rejects.toThrow();
      await expect(
        call('start_conversation', { ...start, taskId: 'task', workspace: 'new_worktree' })
      ).rejects.toThrow();
      expect(await call('get_task_diff', { statOnly: true, paths: ['src'] })).toMatchObject({
        baseRef: 'HEAD',
        changedFiles: [{ path: 'src/main.ts', additions: 3 }],
      });
      expect((await call('emdash_capabilities')).providers).toContainEqual(
        expect.objectContaining({
          id: 'codex',
          modelIds: [start.model],
          modelSource: 'live',
          models: [{ id: start.model, name: '6.1 Sol', efforts: ['low'], fastMode: true }],
        })
      );
      const send = vi.spyOn(sessions, 'send');
      const op = await call('start_conversation', start);
      expect(op.link).toBe('[Review](emdash-conversation://open/' + op.conversationId + ')');
      expect(send.mock.calls[0][3]).toMatchObject({
        model: start.model,
        effort: start.effort,
        fastMode: true,
      });
      expect(op.status).toBe('running');
      expect(sessions.configure).toHaveBeenCalledExactlyOnceWith(
        op.conversationId,
        { model: start.model, effort: 'low', fastMode: true },
        expect.any(Function)
      );
      await expect(call('start_conversation', { ...start, fastMode: false })).rejects.toThrow(
        /Conflicting/
      );
      await expect(call('start_conversation', { ...start, effort: 'high' })).rejects.toThrow(
        /Conflicting/
      );
      expect(await call('start_conversation', start)).toEqual(op);
      await expect(call('start_conversation', { ...start, prompt: 'different' })).rejects.toThrow(
        /Conflicting/
      );
      expect(confirm).not.toHaveBeenCalled();
      const target = { conversationId: op.conversationId };
      expect((await call('get_conversation_status', target)).operation.promptId).toBe(op.promptId);
      complete(op);
      await coordinator.reconcile();
      expect((await call('read_conversation', { ...target, promptId: op.promptId })).result).toBe(
        'finished'
      );
      const follow = await call('send_message', {
        ...target,
        clientRequestId: 'follow',
        message: 'continue',
        notifyOnComplete: false,
      });
      expect(follow.status).toBe('running');
      const cancellation = { ...target, clientRequestId: 'stop', operationId: follow.operationId };
      expect((await call('cancel_conversation', cancellation)).cancelled).toBe(true);
      await call('cancel_conversation', cancellation);
      expect(cancel).toHaveBeenCalledTimes(1);
      const rename = { clientRequestId: 'name', title: 'New name' };
      await call('rename_task', rename);
      await call('rename_task', rename);
      expect(renameTask).toHaveBeenCalledExactlyOnceWith('project', 'task', 'New name');
      const task = { clientRequestId: 'new', title: 'Top level' };
      expect(confirm).not.toHaveBeenCalled();
      confirm.mockResolvedValueOnce(false);
      await expect(call('create_task', task)).rejects.toThrow('not approved');
      expect(createTask).not.toHaveBeenCalled();
      expect(confirm.mock.calls[0][0]).toContain('setup scripts');
      confirm.mockClear();
      const created = await call('create_task', task);
      expect(await call('create_task', task)).toEqual(created);
      expect(createTask).toHaveBeenCalledTimes(1);
      expect(createTask.mock.calls[0][1]?.parentTaskId).toBeUndefined();
      const isolated = await call('start_conversation', {
        ...start,
        workspace: 'new_worktree',
        clientRequestId: 'isolated',
      });
      expect(isolated.status).toBe('running');
      expect(isolated.taskId).not.toBe('task');
      expect(resolveConversation(db, 'parent', isolated.conversationId)).toEqual({
        projectId: 'project',
        taskId: isolated.taskId,
        conversationId: isolated.conversationId,
      });
      expect(createTask.mock.calls[1][1]?.parentTaskId).toBe('task');
      expect(provisionWorkspace).toHaveBeenCalledTimes(2);
      expect(confirm).toHaveBeenCalledTimes(2);
      const launchedTask = await call('create_task', {
        ...task,
        clientRequestId: 'task-launch',
        prompt: 'review',
        fastMode: false,
      });
      expect(launchedTask.status).toBe('running');
      expect(confirm.mock.calls.at(-1)?.[0]).toContain('Fast mode off');
      expect(send.mock.calls.at(-1)?.[3].fastMode).toBe(false);
      confirm.mockClear();
      states.set('parent', idle());
      await coordinator.reconcile();
      await coordinator.reconcile();
      expect(sent.filter((s) => s.conversationId === 'parent')).toHaveLength(1);
      expect(send.mock.calls.find(([id]) => id === 'parent')?.[5]).toBe(true);

      seed('unmapped', 'opencode');
      coordinator.humanInput('unmapped', 'manual');
      states.set('unmapped', { ...idle(), mode: 'build', active: active('manual') });
      const unmapped = conversationScope(db, 'unmapped', 'acp');
      if (!unmapped) throw new Error('Missing caller');
      confirm.mockResolvedValueOnce(false);
      await expect(
        executeAction(
          { caller: unmapped, db, check: () => {}, confirm, signal: scope.signal },
          { name: 'create_task', args: mutations.create_task.parse(task) }
        )
      ).rejects.toThrow('not approved');
      expect(confirm).toHaveBeenCalledTimes(1);
      expect(createTask).toHaveBeenCalledTimes(3);
    } finally {
      await wire.dispose();
      await server.dispose();
      await scope.dispose();
    }
  });
  it.each(
    listPlugins()
      .filter((p) => p.capabilities.acp.kind === 'supported')
      .map((p) => p.metadata.id)
  )('starts %s with a provider-appropriate selection and a guarded follow-up', async (provider) => {
    const create = vi.spyOn(sessions, 'create');
    const send = vi.spyOn(sessions, 'send');
    const op = await coordinator.request(caller, { ...input, provider, mode: 'inherit' });
    expect(op.status).toBe('running');
    const expected = send.mock.calls[0][3];
    expect(expected.providerId).toBe(provider);
    if (orchestrationSupport(provider).confirmEachPrompt) {
      expect(expected.confirmUntil).toBe(now + defaultLimits.lifetimeMs);
      expect(create.mock.calls[0][0].options).toEqual({});
    } else {
      expect(expected.confirmUntil).toBeUndefined();
      expect(expected.mode).toBe(provider === 'codex' ? 'read-only' : 'default');
    }
    complete(op);
    states.set(op.conversationId, { ...idle(), mode: expected.mode });
    await coordinator.reconcile();
    const next = await coordinator.request(caller, {
      ...input,
      provider,
      clientRequestId: 'next',
      targetId: op.conversationId,
    });
    expect(next.status).toBe('running');
    expect(create).toHaveBeenCalledTimes(1);
    expect(send.mock.calls[1][3]).toEqual(expected);
  });
  it.each([
    ['agent-full-access', 'inherit', 'ask', true],
    ['agent-full-access', 'inherit', '', true],
    ['agent-full-access', 'approval-required', 'session', false],
    ['workspace-write', 'inherit', 'session', false],
    ['read-only', 'inherit', 'ask', false],
  ] as const)(
    'keeps the Hermes handoff guard for %s / %s when ACP reports %s',
    async (mode, request, live, setEdits) => {
      states.set('parent', { ...idle(), mode, active: active('human') });
      const create = vi.spyOn(sessions, 'create');
      const send = vi.spyOn(sessions, 'send');
      sessions.start = async (id, guard) => {
        await guard();
        states.set(id, { ...idle(), mode: live && hermesMode(live) });
      };
      const op = await coordinator.request(caller, { ...input, provider: 'hermes', mode: request });
      expect(op.status).toBe('running');
      expect(create.mock.calls[0][0].options).toEqual(
        setEdits ? { edit_approval_policy: 'session' } : {}
      );
      expect(send.mock.calls[0][3].confirmUntil).toBe(now + defaultLimits.lifetimeMs);
    }
  );

  it('starts Antigravity in Auto under full access without a redundant permission handoff', async () => {
    states.set('parent', { ...idle(), mode: 'agent-full-access', active: active('human') });
    const create = vi.spyOn(sessions, 'create');
    const send = vi.spyOn(sessions, 'send');
    const op = await coordinator.request(caller, {
      ...input,
      provider: 'antigravity',
      mode: 'inherit',
      model: 'gemini-4-neon',
    });
    expect(op.status).toBe('running');
    expect(create.mock.calls[0][0].options).toEqual({ mode: 'auto' });
    expect(send.mock.calls[0][3]).toMatchObject({ mode: 'auto', model: 'gemini-4-neon' });
    expect(send.mock.calls[0][3].confirmUntil).toBeUndefined();
  });

  it('requires a new confirmation when returning to an unmapped caller', async () => {
    seed('other', 'opencode');
    coordinator.humanInput('other', 'manual');
    states.set('other', { ...idle(), mode: 'build', active: active('manual') });
    const send = vi.spyOn(sessions, 'send');
    const op = await coordinator.request(
      { ...caller, conversationId: 'other', promptId: 'manual' },
      input
    );
    complete(op);
    states.set('other', { ...idle(), mode: 'build' });
    await coordinator.reconcile();
    expect(send.mock.calls[1][3]).toMatchObject({
      providerId: 'opencode',
      mode: 'build',
      confirmUntil: now + defaultLimits.lifetimeMs,
    });
  });

  it('refuses dispatch when the caller takes over during the final target snapshot', async () => {
    const send = sessions.send;
    sessions.send = async (...args) => {
      const targetId = args[0];
      const snapshot = sessions.snapshot;
      sessions.snapshot = async (id) => {
        const state = await snapshot(id);
        if (id === targetId) {
          await new Promise<void>((resolve) => setImmediate(resolve));
          coordinator.humanInput('parent', 'new-human-prompt');
        }
        return state;
      };
      return send(...args);
    };
    await expect(coordinator.request(caller, input)).rejects.toThrow();
    expect(sent).toHaveLength(0);
  });

  it('reserves once under concurrent retries and rejects conflicting keys and cycles', async () => {
    const [a, b] = await Promise.all([
      coordinator.request(caller, input),
      coordinator.request(caller, { ...input, text: ' review this ', notify: true }),
    ]);
    expect(a.operationId).toBe(b.operationId);
    expect(a.status).toBe('running');
    expect(sent).toHaveLength(1);
    expect(a.acceptedAt).toBe(now);
    await expect(coordinator.request(caller, { ...input, text: 'different' })).rejects.toThrow(
      'Conflicting'
    );
    await expect(
      coordinator.request(caller, { ...input, targetId: 'parent', clientRequestId: 'cycle' })
    ).rejects.toThrow('cycle');
    expect(() => coordinator.status('other', a.operationId)).toThrow();
    expect(() => coordinator.read('other', a.promptId)).toThrow();
  });

  it('fails closed on mode escalation, privileged options, ambiguous activity and untrusted origins', async () => {
    for (const mode of ['auto-accept-edits', 'auto', 'full-access'] as const) {
      await expect(coordinator.request(caller, { ...input, mode })).rejects.toThrow();
    }
    await expect(
      coordinator.request(caller, { ...input, ...{ autoApprove: true } })
    ).rejects.toThrow();
    states.set('parent', { ...idle(), active: active('human'), blocked: true });
    await expect(coordinator.request(caller, input)).rejects.toThrow('foreground');
    states.set('parent', { ...idle(), active: active('human') });
    coordinator.humanInput('parent', 'queued');
    await expect(coordinator.request(caller, input)).rejects.toThrow('origin');
    await expect(coordinator.request({ ...caller, promptId: 'queued' }, input)).rejects.toThrow(
      'foreground'
    );
    expect(watches()).toHaveLength(0);
  });

  it('rechecks authority after provisioning and retains the original intent on restart', async () => {
    sessions.start = async () => {
      coordinator.humanInput('parent', 'new');
    };
    await expect(coordinator.request(caller, input)).rejects.toThrow();
    expect(sent).toHaveLength(0);
    expect(watches()[0]).toMatchObject({ status: 'unknown', notify: false });
    fixture.sqlite.exec("UPDATE orchestration_watches SET status='provisioning',finished_at=NULL");
    restart();
    await coordinator.reconcile();
    expect(watches()[0].status).toBe('unknown');
    expect(sent).toHaveLength(0);
  });

  it('reserves concurrency and lifetime budget for silent follow-ups and preserves stalls', async () => {
    restart({ ...defaultLimits, concurrent: 1, launches: 1 });
    human();
    seed('sibling');
    const op = await coordinator.request(caller, { ...input, targetId: 'sibling', notify: false });
    expect(op.conversationId).toBe('sibling');
    states.get('sibling')!.blocked = true;
    await coordinator.reconcile();
    expect(coordinator.status('parent', op.operationId).status).toBe('running');
    complete(op);
    await coordinator.reconcile();
    await expect(
      coordinator.request(caller, { ...input, clientRequestId: 'next' })
    ).rejects.toThrow('budget');
    expect(deliveries()).toHaveLength(0);
    expect(coordinator.read('parent', op.promptId).result).toBe('finished');
  });

  it('limits concurrent operations and inherited depth even without notifications', async () => {
    restart({ ...defaultLimits, concurrent: 1 });
    human();
    const op = await coordinator.request(caller, input);
    const child = { ...caller, conversationId: op.conversationId, promptId: op.promptId };
    await expect(coordinator.request(child, { ...input, notify: false })).rejects.toThrow('budget');
    await expect(
      coordinator.request(caller, { ...input, clientRequestId: 'another' })
    ).rejects.toThrow('Concurrent');
  });

  it('publishes the live row and resolves only available project conversations', async () => {
    const scope = createScope();
    const wire = createTestWire(
      orchestrationContract,
      createOrchestrationController(fixture.db, scope)
    );
    const key = { conversationId: 'parent' };
    const activity = remote(orchestrationContract.activity, wire.client.activity, { scope })(key)
      .states.value;
    try {
      await whenReady(activity, { scope });
      expect(snapshot(activity).value?.rows).toEqual([]);
      const op = await coordinator.request(caller, input);
      const targetId = op.conversationId;
      await vi.waitFor(() =>
        expect(snapshot(activity).value?.rows).toEqual([
          expect.objectContaining({
            conversationId: targetId,
            operationId: op.operationId,
            status: 'running',
            title: 'Review',
            available: true,
          }),
        ])
      );
      expect(conversationActivity(fixture.db, targetId).messages).toEqual([
        {
          promptId: op.promptId,
          conversationId: 'parent',
          title: 'Review',
          providerId: 'codex',
          available: true,
        },
      ]);
      expect(await wire.client.resolve({ ...key, targetId })).toEqual({
        projectId: 'project',
        taskId: 'task',
        conversationId: targetId,
      });
      expect(await wire.client.resolve({ ...key, targetId: 'missing' })).toBeNull();
      complete(op);
      states.set('parent', idle());
      await coordinator.reconcile();
      await vi.waitFor(() =>
        expect(snapshot(activity).value).toMatchObject({
          rows: [{ status: 'completed', operationId: op.operationId }],
          messages: [
            {
              promptId: deliveries()[0].id,
              conversationId: targetId,
              report: { sourcePromptId: op.promptId, text: 'finished', status: 'completed' },
            },
          ],
        })
      );
    } finally {
      await wire.dispose();
      await scope.dispose();
    }
  });

  it('projects approval for only the owned turn and drops it on takeover', async () => {
    const op = await coordinator.request(caller, input);
    const row = () => conversationActivity(fixture.db, 'parent').rows[0];
    const state = states.get(op.conversationId);
    if (!state) throw new Error('Missing child');
    states.set(op.conversationId, {
      ...state,
      blocked: true,
      pendingApproval: true,
      approvalTitle: 'Run\n tests',
    });
    await coordinator.reconcile();
    expect(row()).toMatchObject({
      approval: 'Run tests',
      status: 'running',
      task: { name: 'Task', branch: 'review', worktree: false },
    });
    states.set(op.conversationId, state);
    await coordinator.reconcile();
    expect(row().approval).toBeUndefined();
    states.set(op.conversationId, { ...state, pendingApproval: true });
    await coordinator.reconcile();
    expect(row().approval).toBe('Review requested action');
    coordinator.humanInput(op.conversationId, 'human-takeover');
    expect(row().status).toBe('superseded');
    expect(row().approval).toBeUndefined();
    expect(await coordinator.stopFromChat('parent', op.operationId)).toBe(false);
    expect(cancel).not.toHaveBeenCalled();
  });

  it('refreshes pinned worktrees without rewriting the task parent, operation or report', async () => {
    const { db, sqlite } = fixture;
    sqlite.exec(`
      INSERT INTO workspaces(id,type,kind,location,path,observed_git) VALUES ('ws2','local','worktree','local','/tmp/child','{"version":"2","branch":"work","dirty":false,"diffStats":null,"ahead":null,"behind":null,"locked":false,"prunable":false,"headOid":null,"upstream":null,"prBreadcrumb":null}');
      INSERT INTO tasks(id,project_id,name,status,workspace_id,parent_task_id) VALUES ('child-task','project','Isolated review','running','ws2','task');
    `);
    sessions.create = async ({ id, options, provider, projectId, taskId }) => {
      createConversationRegistry(db).register({
        id,
        provider,
        projectId,
        taskId,
        type: 'acp',
        title: 'Review',
        location: 'local',
        sshConnectionId: null,
      });
      states.set(id, { ...idle(), mode: options.mode ?? '' });
    };
    const op = await coordinator.request(caller, { ...input, taskId: 'child-task' });
    complete(op);
    states.set('parent', idle());
    await coordinator.reconcile();
    coordinator.humanInput('parent', 'new');
    const scope = createScope();
    const wire = createTestWire(orchestrationContract, createOrchestrationController(db, scope));
    const activity = remote(orchestrationContract.activity, wire.client.activity, { scope })({
      conversationId: 'parent',
    }).states.value;
    try {
      await whenReady(activity, { scope });
      expect(snapshot(activity).value?.rows[0].task).toMatchObject({
        worktree: true,
        pinned: false,
        branch: 'work',
      });
      sqlite.exec("UPDATE tasks SET is_pinned = 1 WHERE id = 'child-task'");
      appDbPokes.tasks.poke({ projectId: 'project', taskId: 'child-task' });
      await vi.waitFor(() =>
        expect(snapshot(activity).value).toMatchObject({
          rows: [{ operationId: op.operationId, task: { pinned: true } }],
          messages: [{ report: { text: 'finished' } }],
        })
      );
      expect(
        sqlite.prepare("SELECT parent_task_id FROM tasks WHERE id='child-task'").get()
      ).toEqual({ parent_task_id: 'task' });
      expect(deliveries()[0].status).toBe('suppressed');
      await expect(
        coordinator.request({ ...caller, promptId: deliveries()[0].id }, input)
      ).rejects.toThrow();
    } finally {
      await wire.dispose();
      await scope.dispose();
    }
  });

  it('requires a matching acceptance before retaining a suppressed report', async () => {
    const op = await coordinator.request(caller, input);
    complete(op);
    states.set('parent', idle());
    await coordinator.reconcile();
    coordinator.humanInput('parent', 'next');
    const messages = () => conversationActivity(fixture.db, 'parent').messages;
    expect(messages()).toHaveLength(1);
    const id = deliveries()[0].id;
    fixture.sqlite
      .prepare("UPDATE orchestration_inbox SET generation='other' WHERE prompt_id=?")
      .run(id);
    expect(messages()).toEqual([]);
    fixture.sqlite
      .prepare('UPDATE orchestration_inbox SET generation=?, accepted_at=NULL WHERE prompt_id=?')
      .run(deliveries()[0].generation, id);
    expect(messages()).toEqual([]);
  });

  it('allows Stop after the parent settles, only for the same child operation', async () => {
    const op = await coordinator.request(caller, input);
    states.set('parent', idle());
    expect(await coordinator.stopFromChat('other', op.operationId)).toBe(false);
    const child = states.get(op.conversationId);
    if (!child) throw new Error('Missing child');
    states.set(op.conversationId, { ...child, generation: 'other' });
    expect(await coordinator.stopFromChat('parent', op.operationId)).toBe(false);
    states.set(op.conversationId, child);
    expect(await coordinator.stopFromChat('parent', op.operationId)).toBe(true);
    coordinator.humanInput(op.conversationId, 'next');
    expect(await coordinator.stopFromChat('parent', op.operationId)).toBe(false);
    expect(cancel).toHaveBeenCalledExactlyOnceWith(op.conversationId, 'turn', 'gen');
  });

  it('cancels only an owned operation with the bound control turn and generation', async () => {
    const op = await coordinator.request(caller, input);
    await expect(coordinator.cancel(caller, op.operationId)).resolves.toBe(true);
    expect(cancel).toHaveBeenCalledWith(op.conversationId, 'turn', 'gen');
    states.get(op.conversationId)!.active = active('later-human');
    await expect(coordinator.cancel(caller, op.operationId)).resolves.toBe(false);
    expect(cancel).toHaveBeenCalledTimes(1);
    completed.set(op.promptId, { turnId: 'later', status: 'completed', text: 'unrelated' });
    await coordinator.reconcile();
    expect(coordinator.read('parent', op.promptId)).toMatchObject({
      status: 'unknown',
      result: null,
    });
  });

  it.each(['queued', 'running'])(
    'supersedes %s target on takeover and ignores late signals',
    async (status) => {
      if (status === 'queued') {
        sessions.send = async (id, promptId) => {
          states.set(id, { ...idle(), queued: [promptId, 'user'] });
        };
      }
      const op = await coordinator.request(caller, input);
      expect(op.status).toBe(status);
      coordinator.humanInput(op.conversationId, 'user');
      if (status === 'queued')
        await vi.waitFor(() => expect(states.get(op.conversationId)?.queued).toEqual(['user']));
      complete(op);
      states.set('parent', idle());
      await coordinator.reconcile();
      expect(coordinator.read('parent', op.promptId).status).toBe('superseded');
      expect(deliveries()).toHaveLength(0);
      expect(cancel).not.toHaveBeenCalled();
    }
  );

  it('batches concurrent results once after restart with a bounded Unicode-safe envelope', async () => {
    const [a, b] = await Promise.all([
      coordinator.request(caller, input),
      coordinator.request(caller, { ...input, clientRequestId: 'other' }),
    ]);
    const text = '🐈"\n'.repeat(20_000);
    complete(a, text);
    complete(b);
    await coordinator.reconcile();
    expect(deliveries()).toHaveLength(0);
    expect(coordinator.read('parent', a.promptId).result).toBe(text);
    expect(coordinator.status('parent', b.operationId).status).toBe('completed');
    restart();
    states.set('parent', idle());
    await Promise.all([coordinator.reconcile(), coordinator.reconcile()]);
    const [d] = deliveries();
    expect(d.status).toBe('accepted');
    expect(Buffer.byteLength(d.body)).toBeLessThanOrEqual(16384);
    expect(JSON.parse(d.body).results).toHaveLength(2);
    expect(
      JSON.parse(d.body)
        .results.find((r: { promptId: string }) => r.promptId === a.promptId)
        .text.isWellFormed()
    ).toBe(true);
    expect(watches().map((w) => w.deliveryId)).toEqual([d.id, d.id]);
    expect(sent).toHaveLength(3);
    fixture.sqlite.exec("UPDATE orchestration_deliveries SET status='pending'");
    restart();
    await coordinator.reconcile();
    expect(deliveries()[0].status).toBe('accepted');
    expect(sent).toHaveLength(3);
    coordinator.humanInput('parent', 'new');
    expect(coordinator.read('parent', a.promptId).result).toBe(text);
  });

  it('preserves launch and wake limits on completion turns and defers human authority', async () => {
    restart({ ...defaultLimits, wakes: 1, launches: 2 });
    human();
    const op = await coordinator.request(caller, input);
    complete(op);
    states.set('parent', idle());
    await coordinator.reconcile();
    const wake = { ...caller, promptId: deliveries()[0].id };
    const next = await coordinator.request(wake, { ...input, clientRequestId: 'next' });
    await expect(coordinator.request(wake, { ...input, clientRequestId: 'last' })).rejects.toThrow(
      'budget'
    );
    complete(next);
    states.set('parent', idle());
    await coordinator.reconcile();
    expect(deliveries()).toHaveLength(1);
    expect(watches()[1].rootId).toBe('human');
  });

  it.each([true, false])(
    'recovers interrupted dispatch only with exact evidence (%s)',
    async (present) => {
      const op = await coordinator.request(caller, input);
      fixture.sqlite.exec(
        "UPDATE orchestration_watches SET status='dispatching',target_turn_id=NULL,transcript_turn_id=NULL; UPDATE orchestration_inbox SET accepted_at=NULL"
      );
      if (!present) states.set(op.conversationId, idle());
      restart();
      await coordinator.reconcile();
      expect(coordinator.status('parent', op.operationId)).toMatchObject({
        status: present ? 'running' : 'unknown',
        acceptedAt: present ? now : null,
      });
      expect(sent).toHaveLength(1);
    }
  );

  it('does not retry a claimed wake without a verifiable receipt', async () => {
    const op = await coordinator.request(caller, input);
    complete(op);
    states.set('parent', idle());
    await coordinator.reconcile();
    fixture.sqlite.exec(
      "UPDATE orchestration_deliveries SET status='pending'; UPDATE orchestration_inbox SET accepted_at=NULL WHERE conversation_id='parent'"
    );
    states.set('parent', idle());
    restart();
    await coordinator.reconcile();
    expect(deliveries()[0].status).toBe('unknown');
    expect(conversationActivity(fixture.db, 'parent').rows[0]).toMatchObject({
      status: 'completed',
      deliveryUnknown: true,
    });
    expect(conversationActivity(fixture.db, 'parent').messages).toEqual([]);
    expect(sent).toHaveLength(2);
  });

  it('recovers lost launch and wake acknowledgements without a second submission', async () => {
    const send = sessions.send;
    sessions.send = async (...args) => {
      await send(...args);
      throw new Error('lost acknowledgement');
    };
    await expect(coordinator.request(caller, input)).rejects.toThrow('lost acknowledgement');
    await coordinator.reconcile();
    const op = await coordinator.request(caller, input);
    expect(op.status).toBe('running');
    complete(op);
    states.set('parent', idle());
    await coordinator.reconcile();
    expect(coordinator.status('parent', op.operationId).delivery).toBe('pending');
    await coordinator.reconcile();
    expect(coordinator.status('parent', op.operationId).delivery).toBe('accepted');
    expect(sent).toHaveLength(2);
  });

  it('suppresses an idle wake on caller takeover while leaving the result readable', async () => {
    const op = await coordinator.request(caller, input);
    complete(op);
    await coordinator.reconcile();
    expect(coordinator.status('parent', op.operationId).delivery).toBe('pending');
    coordinator.humanInput('parent', 'new');
    states.set('parent', idle());
    await coordinator.reconcile();
    expect(coordinator.read('parent', op.promptId).result).toBe('finished');
    expect(sent).toHaveLength(1);
  });

  it('cancels the exact queued prompt without interrupting the foreground', async () => {
    sessions.send = async (id, promptId) => {
      states.set(id, { ...idle(), queued: ['other', promptId] });
    };
    const op = await coordinator.request(caller, input);
    expect(await coordinator.cancel(caller, op.operationId)).toBe(true);
    expect(states.get(op.conversationId)?.queued).toEqual(['other']);
    expect(cancel).not.toHaveBeenCalled();
    expect(coordinator.status('parent', op.operationId).status).toBe('cancelled');
  });

  it('expires stalled work without sending a wake or cancelling a later turn', async () => {
    const op = await coordinator.request(caller, input);
    now += defaultLimits.lifetimeMs;
    states.set('parent', idle());
    await coordinator.reconcile();
    expect(coordinator.status('parent', op.operationId).status).toBe('unknown');
    expect(deliveries()).toHaveLength(0);
    expect(cancel).not.toHaveBeenCalled();
  });
});
