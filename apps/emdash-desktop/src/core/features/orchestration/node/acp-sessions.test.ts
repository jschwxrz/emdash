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

describe('ACP model discovery', () => {
  it('uses the live model list and only matching, newest effort observations', () => {
    const live = [model(sol), level('reasoning_effort')];
    const cached = [
      [model(neon), level('thought_level')],
      [model('default'), select('thought_level', 'level', 'auto', ['auto'])],
    ];
    const hints = { old: { name: 'Legacy' } };
    expect(modelCatalog(live, cached, hints)).toEqual({
      modelSource: 'live',
      modelIds: ['default', sol],
      models: [
        { id: 'default', name: 'default', efforts: ['auto'] },
        { id: sol, name: sol, efforts: ['low', 'high'] },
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

function harness(target: string, effortId: string, ignoreEffort = false) {
  let options = [{ ...model(target), currentValue: 'default' } as ProviderConfigOption];
  const setOption = vi.fn(async ({ configId, value }: { configId: string; value: string }) => {
    if (configId === 'model') options = [model(value), level(effortId)];
    else if (!ignoreEffort)
      options = [model(target), select('thought_level', effortId, value, ['low', 'high'])];
    return { success: true, data: { reapplyFailures: [] } };
  });
  const patchConfig = vi.fn(async () => ({ success: true, data: { skippedKeys: [] } }));
  const acp = {
    session: { state: () => ({ snapshot: async () => ({ data: { options } }) }) },
    setOption,
  };
  const sessions = acpSessions(
    {
      client: async () => ({ success: true, data: { acp, conversations: { patchConfig } } }),
    } as never,
    { create: vi.fn(), start: vi.fn(), send: vi.fn() },
    () => ({ type: 'remote', id: 'machine' })
  );
  return { sessions, setOption, patchConfig };
}

describe('ACP launch configuration', () => {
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
