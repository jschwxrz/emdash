import { z } from 'zod';

/** Provider-owned configuration; ids are opaque and never inferred from labels. */
export const providerOptionValueSchema = z.union([z.string(), z.boolean()]);
export const providerOptionValuesSchema = z.record(z.string(), providerOptionValueSchema);
export type ProviderOptionValues = z.infer<typeof providerOptionValuesSchema>;
const providerChoiceSchema = z.object({
  value: z.string(),
  name: z.string(),
  description: z.string().nullish(),
});
const providerGroupSchema = z.object({
  group: z.string(),
  name: z.string(),
  options: z.array(providerChoiceSchema),
});
const providerOptionBase = z.object({
  id: z.string(),
  name: z.string(),
  description: z.string().nullish(),
  category: z.string().nullish(),
});
const selectOption = providerOptionBase.extend({
  type: z.literal('select'),
  currentValue: z.string(),
  options: z.array(z.union([providerChoiceSchema, providerGroupSchema])),
});
const booleanOption = providerOptionBase.extend({
  type: z.literal('boolean'),
  currentValue: z.boolean(),
});
export const agentConfigOptionSchema = z.discriminatedUnion('type', [selectOption, booleanOption]);
export const providerConfigOptionSchema = z.discriminatedUnion('type', [
  // Host-owned presentation, never taken from a provider's extension fields.
  selectOption.extend({
    options: z.array(
      z.union([
        providerChoiceSchema,
        providerGroupSchema.extend({ ungrouped: z.literal(true).optional() }),
      ])
    ),
  }),
  booleanOption,
]);
export type ProviderConfigOption = z.infer<typeof providerConfigOptionSchema>;
export function providerChoiceItems(option: Extract<ProviderConfigOption, { type: 'select' }>) {
  return option.options.flatMap<(typeof option.options)[number]>((item) =>
    'group' in item && item.ungrouped ? item.options : [item]
  );
}
export function providerChoices(option: ProviderConfigOption) {
  return option.type === 'select'
    ? option.options.flatMap((item) => ('group' in item ? item.options : [item]))
    : [];
}
export function acceptsProviderValue(
  option: ProviderConfigOption,
  value: string | boolean
): boolean {
  return option.type === 'boolean'
    ? typeof value === 'boolean'
    : typeof value === 'string' && providerChoices(option).some((choice) => choice.value === value);
}

type LaunchCategory = 'model' | 'thought_level' | 'speed';

/** Resolve only unambiguous provider selectors. A launch choice cannot change permissions. */
export function acpLaunchOption(
  options: ProviderConfigOption[] | undefined,
  category: 'model' | 'thought_level'
): Extract<ProviderConfigOption, { type: 'select' }> | undefined;
export function acpLaunchOption(
  options: ProviderConfigOption[] | undefined,
  category: LaunchCategory
): ProviderConfigOption | undefined;
export function acpLaunchOption(
  options: ProviderConfigOption[] | undefined,
  category: LaunchCategory
) {
  const matches = options?.filter((option) => option.category === category);
  const option = matches?.[0];
  if (
    !option ||
    matches?.length !== 1 ||
    (category === 'speed' ? option.type !== 'boolean' : option.type !== 'select') ||
    !option.id ||
    ['mode', 'collaboration_mode', '__proto__', 'constructor', 'prototype'].includes(option.id) ||
    options?.some((other) => other !== option && other.id === option.id)
  )
    return;
  return option;
}

export class AcpSelectionError extends Error {}

// Changing models can replace the effort and speed controls. Resolve each
// option against the current catalog and verify the full selection at the end.
export async function applyAcpLaunchSelection(
  selection: { model?: string; effort?: string; fastMode?: boolean },
  options: () => ProviderConfigOption[] | undefined | Promise<ProviderConfigOption[] | undefined>,
  apply: (id: string, value: string | boolean) => Promise<boolean>
): Promise<ProviderOptionValues> {
  const entries: ProviderOptionValues = {};
  for (const [category, value, field] of [
    ['model', selection.model, 'model'],
    ['thought_level', selection.effort, 'effort'],
    ['speed', selection.fastMode, 'Fast mode'],
  ] as const) {
    if (value === undefined) continue;
    const option = acpLaunchOption(await options(), category);
    if (!option || !acceptsProviderValue(option, value) || Object.hasOwn(entries, option.id))
      throw new AcpSelectionError(
        'The provider does not offer the requested ' +
          field +
          '. No prompt was sent. Check emdash_capabilities.'
      );
    if (option.currentValue !== value && !(await apply(option.id, value)))
      throw new AcpSelectionError(
        'Could not apply the requested ' + field + '. No prompt was sent.'
      );
    entries[option.id] = value;
  }
  if (!matchesAcpSelection(await options(), selection))
    throw new AcpSelectionError(
      'The provider changed the requested selection. No prompt was sent.'
    );
  return entries;
}

export function matchesAcpSelection(
  options: ProviderConfigOption[] | undefined,
  expected: { model?: string; effort?: string; fastMode?: boolean }
) {
  function matches(category: LaunchCategory, value?: string | boolean) {
    if (value === undefined) return true;
    const option = acpLaunchOption(options, category);
    return option?.currentValue === value && acceptsProviderValue(option, value);
  }
  return (
    matches('model', expected.model) &&
    matches('thought_level', expected.effort) &&
    matches('speed', expected.fastMode)
  );
}

export const sessionCommandSchema = z.object({
  name: z.string(),
  description: z.string(),
  /** Distinguishes provider-advertised ACP commands from Emdash-owned skills. */
  source: z.literal('provider-command'),
  /** Optional provider hint for slash-command arguments, shown near the composer. */
  inputHint: z.string().optional(),
});
export type SessionCommand = z.infer<typeof sessionCommandSchema>;

export const sessionMcpServerSchema = z.object({
  name: z.string(),
  transport: z.enum(['stdio', 'http', 'sse']).optional(),
  startupError: z.string().optional(),
});
export type SessionMcpServer = z.infer<typeof sessionMcpServerSchema>;

export const sessionConfigStateSchema = z.object({
  options: z.array(providerConfigOptionSchema).optional(),
  configuredOptions: providerOptionValuesSchema.optional(),
  discoveryContext: z.string().optional(),
  clearedOptions: providerOptionValuesSchema.optional(),
  /** Slash commands currently advertised by the active ACP session. */
  availableCommands: z.array(sessionCommandSchema),
});
export type SessionConfigState = z.infer<typeof sessionConfigStateSchema>;

export const initialSessionConfigState: SessionConfigState = {
  availableCommands: [],
};

export const sessionUsageSchema = z.object({
  /** Total context window capacity reported by the provider. */
  contextSize: z.number().int(),
  /** Tokens currently consumed in the active session context. */
  contextUsed: z.number().int(),
  /** Cumulative provider-reported cost, or null when the provider omits cost. */
  cost: z.object({ amount: z.number(), currency: z.string() }).nullable(),
});
export type SessionUsage = z.infer<typeof sessionUsageSchema>;

// Compare the same live selection in desktop main and at the worker boundary.
// An empty key means the adapter has no mode selector. It grants no rights.
// Keep a separate planning selection bound to its underlying permission value.
export function acpModeKey(
  options: readonly Pick<ProviderConfigOption, 'id' | 'category' | 'currentValue'>[] | undefined
): string {
  const selectors =
    options?.filter(
      (o) =>
        o.id === 'mode' ||
        o.category === 'mode' ||
        o.id === 'collaboration_mode' ||
        o.category === 'collaboration_mode'
    ) ?? [];
  const modes = selectors.filter((o) => o.id === 'mode');
  const collaborationModes = selectors.filter((o) => o.id === 'collaboration_mode');
  const collaboration = collaborationModes[0]?.currentValue;
  const value = modes[0]?.currentValue;
  if (
    selectors.length !== modes.length + collaborationModes.length ||
    modes.length > 1 ||
    collaborationModes.length > 1 ||
    (value !== undefined && (typeof value !== 'string' || value.includes(':'))) ||
    (collaboration !== undefined && collaboration !== 'default' && collaboration !== 'plan')
  ) {
    // A selector with category "mode" may choose a persona or workflow. Bind
    // its value for change detection without treating it as a permission grant.
    const planning = selectors.some((o) => o.currentValue === 'plan');
    return (
      (planning ? 'plan:' : '') +
      'opaque:' +
      JSON.stringify(selectors.map((o) => [o.id, o.currentValue]))
    );
  }
  return collaboration === 'plan' ? 'plan:' + (value ?? '') : (value ?? '');
}
