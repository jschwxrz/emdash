import { openFixture } from '@tooling/utils/db';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { listPlugins } from '@core/features/agents/api/node/plugin-registry';
import { createConversationRegistry } from '@core/features/conversations/api/node/registry';
import { orchestrationDeliveries, orchestrationWatches } from '@core/services/app-db/node/schema';
import { OrchestrationCoordinator } from './coordinator';
import { orchestrationSupport } from './permissions';
import { defaultLimits, type Completion, type LocalSessions, type Snapshot } from './policy';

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

describe('local conversation orchestration', () => {
  let fixture: Awaited<ReturnType<typeof openFixture>>;
  let coordinator: OrchestrationCoordinator;
  let sessions: LocalSessions;
  let now: number;
  const states = new Map<string, Snapshot>();
  const completed = new Map<string, Completion>();
  const sent: { conversationId: string; promptId: string; text: string }[] = [];
  const cancel = vi.fn<LocalSessions['cancel']>();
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
      expect(expected.mode).toBe(provider === 'claude' ? 'default' : 'read-only');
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
