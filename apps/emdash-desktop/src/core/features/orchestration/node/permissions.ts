import { acpModeKey } from '@emdash/core/runtimes/acp/api/client';
import { z } from 'zod';
import { getPlugin } from '@core/features/agents/api/node/plugin-registry';

const orderedModes = ['approval-required', 'auto-accept-edits', 'auto', 'full-access'] as const;
type RuntimeMode = (typeof orderedModes)[number];
export const runtimeModeSchema = z.enum(['inherit', ...orderedModes]);
export const interactionModeSchema = z.enum(['inherit', 'default', 'plan']);
type Selection = { provider: string; mode: string };

function acp(id: string) {
  const plugin = getPlugin(id);
  if (plugin.capabilities.acp.kind !== 'supported' || !plugin.behavior.acp)
    throw new Error('ACP provider required');
  return plugin.behavior.acp;
}

export function orchestrationSupport(id: string) {
  const { orchestration: native, inheritedEditPolicy } = acp(id);
  return {
    runtimeModes: orderedModes.filter((mode) =>
      native ? !!native.modes[mode] : mode === 'approval-required'
    ),
    plan: !!native?.plan,
    confirmEachPrompt: !native,
    ...(inheritedEditPolicy
      ? {
          inheritedFullAccess: {
            edits: 'session',
            commands: 'provider',
            confirmEachPrompt: false,
            requiresVerifiedEditPolicy: true,
          },
        }
      : {}),
  };
}

function effective({ provider, mode }: Selection) {
  const native = acp(provider).orchestration;
  const plan = mode === 'plan' || mode.startsWith('plan:');
  if (!native) return { runtime: 'approval-required' as const, plan, rights: undefined };
  const permission = mode.startsWith('plan:') ? mode.slice(5) : mode;
  const runtime =
    mode === 'plan' && native.plan?.id === 'mode'
      ? 'approval-required'
      : orderedModes.find((key) => native.modes[key]?.value === permission);
  if (!runtime || (mode.startsWith('plan:') && native.plan?.id !== 'collaboration_mode'))
    throw new Error('Unrecognized provider permission mode');
  return { runtime, plan, rights: native.modes[runtime] };
}

function hasFullAccess(selection: Selection) {
  const { runtime, plan } = effective(selection);
  return !plan && runtime === 'full-access';
}

// Edit-only selectors never grant caller authority. Match the entire mode key
// so a missing or additional selector keeps the prompt confirmation.
export function inheritedEdits(provider: string, root: Selection, caller: Selection) {
  const policy = acp(provider).inheritedEditPolicy;
  if (!policy || !hasFullAccess(root) || !hasFullAccess(caller)) return;
  return {
    options: { [policy.id]: policy.value },
    mode: acpModeKey([{ id: policy.id, category: 'mode', currentValue: policy.value }]),
  };
}

// Provisioning can execute project scripts on the host before a child even exists.
export function needsTaskGrant(selection: Selection, action: 'worktree' | 'rename') {
  const { runtime, rights } = effective(selection);
  return !rights || (action === 'worktree' && runtime !== 'full-access');
}

const rank = (mode: RuntimeMode) => orderedModes.indexOf(mode);
const files = { ask: 0, workspace: 1, any: 2 };
const commands = { ask: 0, sandbox: 1, any: 2 };
const reviewer = { human: 0, agent: 1, none: 2 };

// An approval boundary is required when the provider has no verified mode,
// or its least permissive mode can do more than the caller without asking.
export function checkMode(request: Selection, ...ceilings: Selection[]) {
  const target = effective(request);
  let confirm = !target.rights;
  for (const ceiling of ceilings) {
    const limit = effective(ceiling);
    if (rank(target.runtime) > rank(limit.runtime) || (limit.plan && !target.plan))
      throw new Error('Orchestration permission denied');
    const t = target.rights;
    const c = limit.rights;
    if (
      !t ||
      !c ||
      files[t.files] > files[c.files] ||
      commands[t.commands] > commands[c.commands] ||
      (t.network && !c.network) ||
      reviewer[t.reviewer] > reviewer[c.reviewer]
    ) {
      if (target.runtime !== 'approval-required')
        throw new Error('Incompatible provider permissions');
      confirm = true;
    }
  }
  return confirm;
}

type Requested = {
  provider: string;
  mode: z.infer<typeof runtimeModeSchema>;
  interactionMode: z.infer<typeof interactionModeSchema>;
};

// Persist the exact provider selection. An inherited request may narrow, while
// an explicit choice must be respected or rejected before provisioning.
export function resolveMode(req: Requested, ...ceilings: Selection[]) {
  const native = acp(req.provider).orchestration;
  const limits = ceilings.map(effective);
  const plan =
    req.interactionMode === 'plan' ||
    (req.interactionMode === 'inherit' && limits.some((c) => c.plan));
  if (plan && !native?.plan) throw new Error('Provider cannot enforce plan mode');
  if (!plan && limits.some((c) => c.plan)) throw new Error('Cannot leave plan mode');
  const max = Math.min(...limits.map((c) => rank(c.runtime)));
  const candidates = orchestrationSupport(req.provider).runtimeModes;
  for (const runtime of candidates.reverse()) {
    if (rank(runtime) > max || (req.mode !== 'inherit' && req.mode !== runtime)) continue;
    if (plan && native?.plan?.id === 'mode' && runtime !== 'approval-required') continue;
    const value = native?.modes[runtime]?.value ?? '';
    const mode = plan ? (native?.plan?.id === 'mode' ? 'plan' : 'plan:' + value) : value;
    try {
      checkMode({ provider: req.provider, mode }, ...ceilings);
      return mode;
    } catch (error) {
      if (req.mode !== 'inherit') throw error;
    }
  }
  throw new Error('Unsupported or broader orchestration permission mode');
}

export function creationOptions(selection: Selection): Record<string, string> {
  if (!acp(selection.provider).orchestration) return {};
  return selection.mode.startsWith('plan:')
    ? { mode: selection.mode.slice(5), collaboration_mode: 'plan' }
    : { mode: selection.mode };
}

export function targetAllowed(target: Selection, requested: Selection, inherit: boolean) {
  if (!acp(target.provider).orchestration) return true; // Host confirmation, no native override.
  if (target.mode === requested.mode) return true;
  if (!inherit) return false;
  const live = effective(target);
  const expected = effective(requested);
  return live.plan === expected.plan && rank(live.runtime) < rank(expected.runtime);
}
