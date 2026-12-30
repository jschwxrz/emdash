import { isOk } from '@emdash/shared';
import { peek, remote, snapshot } from '@emdash/wire/state';
import { createTestWire } from '@emdash/wire/testing';
import { describe, expect, it, vi } from 'vitest';
import {
  acpApiContract,
  acpTerminateErrorSchema,
  acpRuntimeErrorSchema,
  historyPageSchema,
  sessionConfigStateSchema,
  sessionStateSchema,
  sessionUsageSchema,
  transcriptTurnSchema,
} from '#runtimes/acp/api';
import { makeAcpHarness, makeStartInput } from '#runtimes/acp/node/acp-test-support';
import { AcpRuntime } from '#runtimes/acp/node/runtime/runtime';
import { createAcpController } from './controller';

describe('ACP API contract schemas', () => {
  it('parses runtime live model snapshots with the public schemas', async () => {
    const h = makeAcpHarness();
    const rt = new AcpRuntime(h.deps);
    const started = await rt.startSession(
      makeStartInput({ conversationId: 'conv-contract' }),
      'resume'
    );
    expect(isOk(started)).toBe(true);

    const live = rt.sessionLiveModels('conv-contract');
    if (!live) throw new Error('expected live models');

    expect(acpApiContract.session.id).toBe('session');
    expect(() => sessionStateSchema.parse(peek(live.states.state))).not.toThrow();
    expect(() => sessionConfigStateSchema.parse(peek(live.states.config))).not.toThrow();
    expect(() => sessionUsageSchema.nullable().parse(peek(live.states.usage))).not.toThrow();
    expect(() =>
      transcriptTurnSchema.nullable().parse(peek(live.states.state)?.transcript?.activeTurn ?? null)
    ).not.toThrow();
  });

  it('exposes an unsent manual assignment on attach and consumes it on first activation only', async () => {
    const h = makeAcpHarness();
    const rt = new AcpRuntime(h.deps);
    const wire = createTestWire(acpApiContract, createAcpController(rt));
    const promptId = '00000000-0000-4000-8000-000000000006';
    const input = makeStartInput({ initialQueue: [{ promptId, text: 'manual' }] });
    try {
      expect(await wire.client.attach(input)).toMatchObject({
        success: true,
        data: { pendingInitialPrompt: { id: promptId, text: 'manual' } },
      });
      expect(h.agent.newSession).not.toHaveBeenCalled();
      await wire.client.startSession({ ...input, mode: 'resume' });
      await vi.waitFor(() => expect(h.agent.prompt).toHaveBeenCalledOnce());
      const attached = await wire.client.attach(input);
      expect(attached).toMatchObject({ success: true, data: { hasPendingInitialQueue: false } });
      expect(attached.success && attached.data.pendingInitialPrompt).toBeUndefined();
      await wire.client.startSession({ ...input, mode: 'resume' });
      expect(h.agent.prompt).toHaveBeenCalledOnce();
    } finally {
      wire.dispose();
      await rt.dispose();
    }
  });

  it('stages the exact first assignment, resolves dependent controls locally and releases only once', async () => {
    const h = makeAcpHarness();
    const rt = new AcpRuntime(h.deps);
    const wire = createTestWire(acpApiContract, createAcpController(rt));
    const input = makeStartInput();
    const { conversationId, providerId } = input;
    const promptId = '00000000-0000-4000-8000-000000000004';
    const launch = {
      promptId,
      text: 'first assignment',
      model: 'chosen',
      effort: 'low',
      fastMode: false,
    };
    const catalog = (model: string, effort = 'high', speed = true) => [
      {
        id: 'models',
        name: 'Model',
        category: 'model',
        type: 'select',
        currentValue: model,
        options: [
          { value: 'default', name: 'Default' },
          { value: 'chosen', name: 'Chosen' },
        ],
      },
      ...(model === 'chosen'
        ? [
            {
              id: 'level',
              name: 'Reasoning',
              category: 'thought_level',
              type: 'select',
              currentValue: effort,
              options: [
                { value: 'low', name: 'Low' },
                { value: 'high', name: 'High' },
              ],
            },
            { id: 'fast', name: 'Fast', category: 'speed', type: 'boolean', currentValue: speed },
          ]
        : []),
    ];
    h.agent.newSession.mockResolvedValue({
      sessionId: 'session-1',
      configOptions: catalog('default'),
    });
    h.agent.setSessionConfigOption
      .mockResolvedValueOnce({ configOptions: catalog('chosen') })
      .mockResolvedValueOnce({ configOptions: catalog('chosen', 'low') })
      .mockResolvedValueOnce({ configOptions: catalog('chosen', 'low', false) });
    try {
      await wire.client.attach(input);
      const result = await wire.client.startSession({ ...input, mode: 'resume', launch });
      if (!result.success || !result.data.prepared) throw new Error(JSON.stringify(result));
      const { generation, mode, entries } = result.data.prepared;
      expect(entries).toEqual({ models: 'chosen', level: 'low', fast: false });
      expect(h.agent.prompt).not.toHaveBeenCalled();
      await wire.client.attach(input);
      await wire.client.startSession({ ...input, mode: 'resume' });
      expect(h.agent.newSession).toHaveBeenCalledOnce();
      expect(h.agent.prompt).not.toHaveBeenCalled();
      const expectedIdle = {
        generation,
        mode,
        providerId,
        model: 'chosen',
        effort: 'low',
        fastMode: false,
      };
      const release = { conversationId, promptId, expectedIdle };
      expect(
        (
          await wire.client.commitLaunch({
            ...release,
            expectedIdle: { ...expectedIdle, generation: 'other' },
          })
        ).success
      ).toBe(false);
      expect(h.agent.prompt).not.toHaveBeenCalled();
      const results = await Promise.all([
        wire.client.commitLaunch(release),
        wire.client.commitLaunch(release),
      ]);
      expect(results.filter((r) => r.success)).toHaveLength(1);
      await vi.waitFor(() => expect(h.agent.prompt).toHaveBeenCalledOnce());
      expect(h.agent.prompt.mock.calls[0][0].prompt).toContainEqual({
        type: 'text',
        text: launch.text,
      });
    } finally {
      wire.dispose();
      await rt.dispose();
    }
  });

  it('fails unsupported first-turn choices without releasing on a later resume', async () => {
    const h = makeAcpHarness();
    const rt = new AcpRuntime(h.deps);
    const wire = createTestWire(acpApiContract, createAcpController(rt));
    const input = makeStartInput();
    const launch = {
      promptId: '00000000-0000-4000-8000-000000000005',
      text: 'do not send',
      fastMode: true,
    };
    try {
      await expect(
        wire.client.startSession({ ...input, mode: 'resume', launch })
      ).resolves.toMatchObject({
        success: false,
        error: { type: 'invalid_state', message: expect.stringContaining('Fast mode') },
      });
      await wire.client.startSession({ ...input, mode: 'resume' });
      expect(h.agent.prompt).not.toHaveBeenCalled();
    } finally {
      wire.dispose();
      await rt.dispose();
    }
  });

  it('round-trips procedures and live state over a wire transport', async () => {
    const h = makeAcpHarness();
    const rt = new AcpRuntime(h.deps);
    const wire = createTestWire(acpApiContract, createAcpController(rt));
    const contractClient = wire.client;
    const sessions = remote(acpApiContract.sessions, contractClient.sessions);
    const sessionRemote = remote(acpApiContract.session, contractClient.session);
    const summaries = sessions(undefined);

    try {
      await summaries.states.list.refresh();
      const input = makeStartInput({ conversationId: 'conv-wire' });
      const started = await contractClient.startSession({ ...input, mode: 'resume' });
      expect(started).toEqual({ success: true, data: { sessionId: 'session-1' } });

      await vi.waitFor(() => {
        expect(snapshot(summaries.states.list).value?.['conv-wire']).toMatchObject({
          conversationId: 'conv-wire',
          lifecycle: 'ready',
        });
      });

      const session = sessionRemote({ conversationId: 'conv-wire' });
      await session.states.state.refresh();
      expect(snapshot(session.states.state).value).toMatchObject({ lifecycle: 'ready' });
    } finally {
      await sessions.dispose();
      await sessionRemote.dispose();
      wire.dispose();
    }
  });

  it('starts explicitly before loading history and keeps dormant settings non-waking', async () => {
    const h = makeAcpHarness({ lifecycle: { connectionIdleTtlMs: 0 } });
    const rt = new AcpRuntime(h.deps);
    const wire = createTestWire(acpApiContract, createAcpController(rt));
    const input = makeStartInput({ conversationId: 'conv-wire-suspended' });

    try {
      await wire.client.startSession({ ...input, mode: 'resume' });
      await rt.stopSession(input.conversationId);
      h.agent.loadSession.mockClear();
      h.agent.newSession.mockClear();
      await wire.client.startSession({ ...input, mode: 'resume' });

      await expect(
        wire.client.loadHistory({
          conversationId: input.conversationId,
          limit: 50,
        })
      ).resolves.toMatchObject({
        success: true,
        data: { turns: [], nextCursor: null },
      });
      expect(h.agent.loadSession).toHaveBeenCalled();
      expect(h.agent.newSession).not.toHaveBeenCalled();

      await rt.stopSession(input.conversationId);

      h.agent.loadSession.mockRejectedValue(new Error('replay failed'));

      await expect(
        wire.client.sendPrompt({
          conversationId: input.conversationId,
          promptId: '00000000-0000-4000-8000-000000000001',
          prompt: { text: 'wake' },
        })
      ).resolves.toMatchObject({
        success: false,
        error: {
          type: 'invalid_state',
          message: expect.stringContaining('saved session has been preserved'),
        },
      });
      expect(h.agent.newSession).not.toHaveBeenCalled();
      h.agent.loadSession.mockClear();
      h.agent.newSession.mockClear();
      await expect(
        wire.client.setOption({
          conversationId: input.conversationId,
          configId: 'mode',
          value: 'agent',
        })
      ).resolves.toEqual({ success: true, data: { reapplyFailures: [] } });
      await expect(
        wire.client.setOption({
          conversationId: input.conversationId,
          configId: 'reasoning_effort',
          value: 'high',
        })
      ).resolves.toEqual({ success: true, data: { reapplyFailures: [] } });
      expect(h.agent.loadSession).not.toHaveBeenCalled();
      expect(h.agent.newSession).not.toHaveBeenCalled();
    } finally {
      wire.dispose();
    }
  });

  it('returns a missing saved session error over the wire', async () => {
    const h = makeAcpHarness();
    const rt = new AcpRuntime(h.deps);
    const wire = createTestWire(acpApiContract, createAcpController(rt));
    const input = makeStartInput({ conversationId: 'conv-missing-wire', sessionId: 'missing' });
    h.agent.loadSession.mockRejectedValueOnce(
      Object.assign(new Error('Resource not found: missing'), {
        code: -32002,
        data: { uri: 'missing' },
      })
    );
    try {
      await wire.client.attach(input);
      await expect(wire.client.startSession({ ...input, mode: 'resume' })).resolves.toMatchObject({
        success: false,
        error: { type: 'session_not_found' },
      });
      expect(await wire.client.startSession({ ...input, mode: 'fresh' })).toMatchObject({
        success: true,
      });
      expect(
        await wire.client.loadHistory({ conversationId: input.conversationId, limit: 50 })
      ).toMatchObject({ success: true, data: { turns: [] } });
      expect(h.agent.loadSession).toHaveBeenCalledOnce();
      expect(h.agent.newSession).toHaveBeenCalledOnce();
    } finally {
      wire.dispose();
      await rt.dispose();
    }
  });

  it('accepts auth_required runtime errors', () => {
    expect(() =>
      acpRuntimeErrorSchema.parse({
        type: 'auth_required',
        cause: { name: 'RequestError', message: 'Authentication required' },
      })
    ).not.toThrow();
  });

  it('accepts typed durable intent failures from kill', () => {
    expect(() =>
      acpTerminateErrorSchema.parse({
        type: 'intent_persistence_failed',
        message: 'Failed to remove the durable session intent for conv-1',
        cause: { name: 'SessionIntentError', message: 'disk full' },
      })
    ).not.toThrow();
  });

  it('represents suspended transcripts and unavailable history explicitly', () => {
    expect(() =>
      sessionStateSchema.parse({
        lifecycle: 'closed',
        suspended: true,
        activeTurnId: null,
        transcript: null,
        pendingPermissions: [],
        lastStopReason: null,
        lastTurnErrored: false,
        queuedPrompts: [],
        agentTurnActive: false,
        backgroundAgentCount: 0,
        isGenerating: false,
        canSubmit: true,
        canCancel: false,
      })
    ).not.toThrow();
    expect(() =>
      historyPageSchema.parse({
        kind: 'unavailable',
      })
    ).not.toThrow();
  });

  it('requires an authoritative position and coverage on available history', () => {
    expect(historyPageSchema.safeParse({ turns: [], nextCursor: null }).success).toBe(false);
    const page = {
      kind: 'available',
      turns: [],
      nextCursor: null,
      position: { generation: 'one', historyRevision: 0, lastCommittedTurnSeq: null },
      coverage: { fromSeq: null, beforeSeq: null },
    };
    expect(historyPageSchema.safeParse(page).success).toBe(true);
    expect(historyPageSchema.safeParse({ ...page, position: undefined }).success).toBe(false);
    expect(historyPageSchema.safeParse({ ...page, coverage: undefined }).success).toBe(false);
  });
});
