import { acpModeKey, type ProviderConfigOption } from '@emdash/core/runtimes/acp/api/client';
import { describe, expect, it } from 'vitest';
import { listPlugins } from '@core/features/agents/api/node/plugin-registry';
import {
  checkMode,
  creationOptions,
  inheritedEdits,
  hasFullAccess,
  orchestrationSupport,
  resolveMode,
  targetAllowed,
} from './permissions';
import { requestSchema } from './policy';

const all = listPlugins()
  .filter((p) => p.capabilities.acp.kind === 'supported')
  .map((p) => p.metadata.id);
const codex = { provider: 'codex', mode: 'read-only' };
const claude = { provider: 'claude', mode: 'default' };
const inherit = { mode: 'inherit', interactionMode: 'inherit' } as const;

describe('ACP permission inheritance', () => {
  it('covers the entire registry as callers and targets, independent of terminal flags', () => {
    expect(all.length).toBeGreaterThanOrEqual(24);
    for (const provider of all) {
      const mode = resolveMode({ provider, ...inherit }, codex);
      const parent = { provider, mode };
      for (const target of all) {
        const selection = {
          provider: target,
          mode: resolveMode({ provider: target, ...inherit }, parent),
        };
        const confirm = checkMode(selection, parent);
        if (
          orchestrationSupport(target).promptConfirmation ||
          orchestrationSupport(provider).promptConfirmation
        )
          expect(confirm).toBe(true);
        expect(orchestrationSupport(target).runtimeModes).toContain('approval-required');
      }
    }
    for (const p of listPlugins().filter((p) => p.capabilities.acp.kind !== 'supported')) {
      expect(() => resolveMode({ provider: p.metadata.id, ...inherit }, codex)).toThrow(
        'ACP provider required'
      );
    }
    expect(() => resolveMode({ provider: 'invalid', ...inherit }, codex)).toThrow();
  });

  it.each([
    ['approval-required', 'read-only', 'default'],
    ['auto-accept-edits', 'workspace-write', 'acceptEdits'],
    ['auto', 'agent', 'auto'],
    ['full-access', 'agent-full-access', 'bypassPermissions'],
  ] as const)('maps %s through provider settings', (mode, codexMode, claudeMode) => {
    for (const [provider, value] of [
      ['codex', codexMode],
      ['claude', claudeMode],
    ]) {
      const parent = { provider, mode: value };
      expect(resolveMode({ provider, ...inherit }, parent)).toBe(value);
      expect(resolveMode({ provider, ...inherit, mode }, parent)).toBe(value);
      expect(creationOptions(parent)).toEqual({ mode: value });
      expect(checkMode(parent, parent)).toBe(false);
    }
  });

  it.each([
    ['codex', 'agent-full-access', 'auto'],
    ['claude', 'bypassPermissions', 'auto'],
    ['codex', 'workspace-write', 'accept-edits'],
    ['codex', 'agent', 'accept-edits'],
    ['codex', 'read-only', 'default'],
    ['antigravity', 'auto', 'auto'],
    ['antigravity', 'plan', 'plan'],
  ])('inherits %s %s into Antigravity as %s', (provider, mode, expected) => {
    const target = { provider: 'antigravity', ...inherit };
    const parent = { provider, mode };
    const selection = { provider: target.provider, mode: resolveMode(target, parent) };
    expect(creationOptions(selection)).toEqual({ mode: expected });
    expect(checkMode(selection, parent)).toBe(false);
    expect(() => resolveMode({ ...target, mode: 'full-access' }, parent)).toThrow();
  });

  it('narrows inherited rights, refuses explicit elevation and checks both live and root limits', () => {
    const write = { provider: 'codex', mode: 'workspace-write' };
    const unrestricted = { provider: 'claude', mode: 'bypassPermissions' };
    expect(resolveMode({ provider: 'claude', ...inherit }, write)).toBe('default');
    expect(resolveMode({ provider: 'codex', ...inherit }, unrestricted, write)).toBe(
      'workspace-write'
    );
    expect(() =>
      resolveMode({ provider: 'claude', ...inherit, mode: 'auto-accept-edits' }, write)
    ).toThrow();
    expect(() =>
      resolveMode({ provider: 'claude', ...inherit, mode: 'auto' }, unrestricted, codex)
    ).toThrow();
    expect(() => checkMode({ provider: 'codex', mode: 'unknown' }, write)).toThrow();
    expect(checkMode(codex, claude)).toBe(true);
    expect(targetAllowed(codex, write, true)).toBe(true);
    expect(targetAllowed(codex, write, false)).toBe(false);
    expect(targetAllowed(write, codex, true)).toBe(false);
  });

  it('prevents native mode injection and never infers permissions from a provider label', () => {
    const provider = 'opencode';
    const full = { provider: 'codex', mode: 'agent-full-access' };
    const requested = { provider, ...inherit };
    expect(resolveMode(requested, full)).toBe('');
    expect(creationOptions({ provider, mode: '' })).toEqual({});
    expect(checkMode({ provider, mode: 'build' }, full)).toBe(true);
    expect(() => resolveMode({ ...requested, mode: 'full-access' }, full)).toThrow();
    for (const overrides of [
      { mode: 'bypassPermissions' },
      { options: { mode: 'agent-full-access' } },
      { autoApprove: true },
    ]) {
      expect(
        requestSchema.safeParse({ provider, clientRequestId: 'key', text: 'review', ...overrides })
          .success
      ).toBe(false);
    }
  });

  it('limits edit-only inheritance to unrestricted callers and never grants authority in reverse', () => {
    const full = { provider: 'codex', mode: 'agent-full-access' };
    const plan = { ...full, mode: 'plan:agent-full-access' };
    const policy = inheritedEdits('hermes', full, full);
    expect(policy).toEqual({ edit_approval_policy: 'session' });
    for (const limit of [codex, plan, { provider: 'opencode', mode: 'build' }]) {
      expect(inheritedEdits('hermes', full, limit)).toBeUndefined();
      expect(inheritedEdits('hermes', limit, full)).toBeUndefined();
    }
    expect(inheritedEdits('opencode', full, full)).toBeUndefined();
    const hermes = {
      provider: 'hermes',
      mode: acpModeKey([{ id: 'edit_approval_policy', category: 'mode', currentValue: 'session' }]),
    };
    expect(hasFullAccess(hermes)).toBe(false);
    expect(resolveMode({ provider: 'codex', ...inherit }, hermes)).toBe('read-only');
    expect(() =>
      resolveMode({ provider: 'hermes', ...inherit, mode: 'full-access' }, full)
    ).toThrow();
  });

  it('binds role selectors without interpreting them as native permission grants', () => {
    const choice = (id: string, currentValue: string): ProviderConfigOption => ({
      type: 'select',
      id,
      currentValue,
      name: id,
      category: 'mode',
      options: [],
    });
    const role = acpModeKey([choice('persona', 'default')]);
    expect(role).not.toBe('default');
    expect(role).not.toBe(acpModeKey([choice('persona', 'build')]));
    expect(checkMode({ provider: 'opencode', mode: role }, codex)).toBe(true);
    expect(() => checkMode({ provider: 'claude', mode: role }, codex)).toThrow('Unrecognized');
    const combined = acpModeKey([choice('mode', 'read-only'), choice('persona', 'default')]);
    expect(() => checkMode({ provider: 'codex', mode: combined }, codex)).toThrow('Unrecognized');
    expect(acpModeKey([choice('mode', 'read-only'), choice('collaboration_mode', 'plan')])).toBe(
      'plan:read-only'
    );
    expect(acpModeKey([choice('mode', 'plan:read-only')])).not.toBe('plan:read-only');
  });

  it('keeps plan restrictions separate from runtime mode', () => {
    const plan = { provider: 'claude', mode: 'plan' };
    const mode = resolveMode({ provider: 'codex', ...inherit }, plan);
    expect(creationOptions({ provider: 'codex', mode })).toEqual({
      mode: 'read-only',
      collaboration_mode: 'plan',
    });
    expect(resolveMode({ provider: 'claude', ...inherit }, { provider: 'codex', mode })).toBe(
      'plan'
    );
    expect(() =>
      resolveMode({ provider: 'codex', ...inherit, interactionMode: 'default' }, plan)
    ).toThrow();
    expect(() => resolveMode({ provider: 'opencode', ...inherit }, plan)).toThrow();
    expect(() => checkMode(codex, plan)).toThrow();
  });
});
