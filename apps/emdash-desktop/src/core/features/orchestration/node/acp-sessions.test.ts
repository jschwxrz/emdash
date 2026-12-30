import type { ProviderConfigOption } from '@emdash/core/runtimes/acp/api/client';
import { describe, expect, it, vi } from 'vitest';
import { acpSessions } from './acp-sessions';
import { modelCatalog } from './mcp/tools/capabilities';

function select(
  category: string,
  id: string,
  currentValue: string,
  values: string[]
): ProviderConfigOption {
  return {
    category,
    id,
    type: 'select',
    name: id,
    currentValue,
    options: [
      {
        group: 'available',
        name: 'Available',
        options: values.map((value) => ({ value, name: value })),
      },
    ],
  };
}
const sol = 'gpt-6.1-sol';
const neon = 'gemini-4-neon';
const model = (value: string) => select('model', 'model', value, ['default', value]);
const level = (id: string) => select('thought_level', id, 'high', ['low', 'high']);

const fast = (id: string, currentValue: boolean): ProviderConfigOption => ({
  id,
  currentValue,
  type: 'boolean',
  category: 'speed',
  name: 'Fast mode',
});

describe('ACP model discovery', () => {
  it('uses the live model list and only matching, newest effort observations', () => {
    const live = [model(sol), level('reasoning_effort'), fast('fast-mode', false)];
    const cached = [
      [model(neon), level('thought_level')],
      [model('default'), select('thought_level', 'level', 'auto', ['auto'])],
    ];
    const hints = { old: { name: 'Legacy' } };
    expect(modelCatalog(live, cached, hints)).toEqual({
      modelSource: 'live',
      modelIds: ['default', sol],
      models: [
        { id: 'default', name: 'default', efforts: ['auto'], fastMode: false },
        { id: sol, name: sol, efforts: ['low', 'high'], fastMode: true },
      ],
    });
    expect(modelCatalog(undefined, cached, hints)).toMatchObject({
      modelSource: 'observed',
      modelIds: ['default', neon],
    });
    expect(modelCatalog(undefined, [], hints)).toMatchObject({
      modelSource: 'bundled',
      modelIds: ['old'],
    });
    expect(modelCatalog([model(sol)], [live], hints).models[1].efforts).toEqual([]);
  });
});

function harness(
  target: string,
  effortId: string,
  ignoreEffort = false,
  speed: ProviderConfigOption[] = []
) {
  let options = [{ ...model(target), currentValue: 'default' } as ProviderConfigOption, ...speed];
  const setOption = vi.fn(
    async ({ configId, value }: { configId: string; value: string | boolean }) => {
      if (typeof value === 'boolean') {
        options = options.map((option) =>
          option.id === configId ? fast(configId, value) : option
        );
      } else if (configId === 'model') options = [model(value), level(effortId), ...speed];
      else if (!ignoreEffort)
        options = [
          model(target),
          select('thought_level', effortId, value, ['low', 'high']),
          ...speed,
        ];
      return { success: true, data: { reapplyFailures: [] } };
    }
  );
  const patchConfig = vi.fn(async () => ({ success: true, data: { skippedKeys: [] } }));
  const acp = {
    commitLaunch: vi.fn(),
    session: { state: vi.fn(() => ({ snapshot: async () => ({ data: { options } }) })) },
    setOption,
  };
  const sessions = acpSessions(
    {
      client: async () => ({ success: true, data: { acp, conversations: { patchConfig } } }),
    } as never,
    { create: vi.fn(), start: vi.fn(), send: vi.fn() },
    () => ({ type: 'remote', id: 'machine' })
  );
  return {
    sessions,
    setOption,
    patchConfig,
    state: acp.session.state,
    commitLaunch: acp.commitLaunch,
  };
}

describe('ACP launch configuration', () => {
  it('distinguishes a rejected release from a missing provider acknowledgement', async () => {
    const { sessions, commitLaunch } = harness(sol, 'reasoning_effort');
    const claim = vi.fn(async () => {});
    const release = () =>
      sessions.commitLaunch(
        'child',
        { promptId: 'p', generation: 'g', mode: 'read-only', entries: {} },
        { providerId: 'codex', generation: 'g', mode: 'read-only' },
        claim
      );
    commitLaunch.mockResolvedValueOnce({ success: false, error: { type: 'invalid_state' } });
    await expect(release()).rejects.toThrow('No prompt was sent');
    commitLaunch.mockResolvedValueOnce({ success: false, error: { type: 'prompt_failed' } });
    await expect(release()).rejects.toThrow('Could not confirm initial prompt acceptance');
    expect(commitLaunch).toHaveBeenCalledTimes(2);
  });

  it('persists the worker receipt without fetching or reconfiguring a remote session', async () => {
    const { sessions, state, setOption, patchConfig } = harness(sol, 'reasoning_effort');
    const entries = { model: sol, reasoning_effort: 'low', fast: false };
    const guard = vi.fn(async () => {});
    await sessions.configure('child', { model: sol, effort: 'low', fastMode: false }, guard, {
      promptId: 'p',
      generation: 'g',
      mode: 'read-only',
      entries,
    });
    expect(state).not.toHaveBeenCalled();
    expect(setOption).not.toHaveBeenCalled();
    expect(guard).toHaveBeenCalledOnce();
    expect(patchConfig).toHaveBeenCalledWith(
      expect.objectContaining({
        mapPatch: {
          field: 'options',
          entries,
          expected: { model: undefined, reasoning_effort: undefined, fast: undefined },
        },
      })
    );
  });
  it.each([
    [sol, 'reasoning_effort'],
    [neon, 'thought_level'],
  ])('selects %s before resolving %s', async (target, id) => {
    const { sessions, setOption, patchConfig } = harness(target, id);
    const guard = vi.fn(async () => {});
    await sessions.configure('child', { model: target, effort: 'low' }, guard);
    expect(setOption.mock.calls).toEqual([
      [{ conversationId: 'child', configId: 'model', value: target }],
      [{ conversationId: 'child', configId: id, value: 'low' }],
    ]);
    expect(patchConfig).toHaveBeenCalledWith(
      expect.objectContaining({
        mapPatch: expect.objectContaining({ entries: { model: target, [id]: 'low' } }),
      })
    );
    expect(guard).toHaveBeenCalledTimes(3);
  });
  it.each([
    ['fast-mode', true],
    ['fast', false],
  ] as const)('sets and persists %s without changing defaults', async (id, value) => {
    const { sessions, setOption, patchConfig } = harness(sol, 'reasoning_effort', false, [
      fast(id, !value),
    ]);
    await sessions.configure('child', { fastMode: value }, async () => {});
    expect(setOption).toHaveBeenCalledExactlyOnceWith({
      conversationId: 'child',
      configId: id,
      value,
    });
    expect(patchConfig).toHaveBeenCalledWith(
      expect.objectContaining({
        mapPatch: expect.objectContaining({ entries: { [id]: value } }),
      })
    );
  });
  it.each([
    { speed: [] },
    { speed: [fast('mode', false)] },
    { speed: [fast('fast', false), fast('fast-mode', true)] },
    { speed: [select('speed', 'fast', 'off', ['on', 'off'])] },
  ])('refuses unavailable or ambiguous speed controls', async ({ speed }) => {
    const { sessions, setOption, patchConfig } = harness(sol, 'reasoning_effort', false, speed);
    await expect(sessions.configure('child', { fastMode: true }, async () => {})).rejects.toThrow(
      /Fast mode/
    );
    expect(setOption).not.toHaveBeenCalled();
    expect(patchConfig).not.toHaveBeenCalled();
  });
  it.each(['missing', 'mode', 'ignored'])(
    'rejects a %s choice without persisting it',
    async (reason) => {
      const { sessions, setOption, patchConfig } = harness(
        sol,
        reason === 'mode' ? 'mode' : 'reasoning_effort',
        reason === 'ignored'
      );
      await expect(
        sessions.configure(
          'child',
          { model: sol, effort: reason === 'missing' ? 'unsupported' : 'low' },
          async () => {}
        )
      ).rejects.toThrow(/No prompt was sent/);
      expect(setOption).toHaveBeenCalledTimes(reason === 'ignored' ? 2 : 1);
      expect(patchConfig).not.toHaveBeenCalled();
    }
  );
});
