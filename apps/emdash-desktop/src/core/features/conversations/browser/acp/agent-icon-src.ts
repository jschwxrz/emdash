import { useCallback } from 'react';
import { useAgentMetadata } from '@core/features/agents/api/browser/use-agent-metadata';
import { pickIconVariant } from '@core/primitives/agents/browser/agent-icon-variant';
import { useTheme } from '@core/primitives/theme/browser';

/** The agent's icon as an image source, for surfaces that render plain `<img>`s. */
export function useAgentIconSrc(providerId: string | undefined, size = 32): string | undefined {
  const lookup = useAgentIconLookup();
  return lookup(providerId, size);
}

export function useAgentIconLookup() {
  const { data: agents } = useAgentMetadata();
  const { effectiveTheme } = useTheme();
  return useCallback(
    (providerId: string | undefined, size = 32) => {
      const icon = agents?.find((agent) => agent.id === providerId)?.icon;
      if (!providerId || !icon) return undefined;
      const variant = pickIconVariant(icon.variants, size);
      if (!variant) return undefined;
      const content = effectiveTheme === 'emdark' && variant.dark ? variant.dark : variant.light;
      return icon.kind === 'image'
        ? content
        : `data:image/svg+xml;charset=utf-8,${encodeURIComponent(content)}`;
    },
    [agents, effectiveTheme]
  );
}
