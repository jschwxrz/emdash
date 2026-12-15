import { parseHostRef, formatHostRef, type HostRef } from '@emdash/core/primitives/host/api';
import {
  acpLaunchOption,
  providerChoices,
  type ProviderConfigOption,
} from '@emdash/core/runtimes/acp/api/client';
import type { HostDependencySnapshot } from '@emdash/core/services/host-dependencies/node';
import type { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';
import { and, eq, isNull } from 'drizzle-orm';
import { z } from 'zod';
import { listPlugins } from '@core/features/agents/api/node/plugin-registry';
import { workspaceRegistryTable } from '@core/features/workspaces/api/node/registry';
import type { AppDb } from '@core/services/app-db/node/db';
import { projects, tasks } from '@core/services/app-db/node/schema';
import type { HostAvailabilityState } from '@core/services/hosts/api/availability';
import type { McpSessionScope } from '../../../api/node/mcp-server';
import { orchestrationSupport } from '../../permissions';
import { defaultLimits } from '../../policy';
import { destinations, type DestinationCheck } from '../../task-scope';
import { launchCatalogs } from '../backend';

export type CapabilitiesToolDeps = Readonly<{
  db: AppDb;
  canTarget?: DestinationCheck;

  getHostAvailability?: (host: HostRef) => HostAvailabilityState;
  getDependencySnapshot?: (host: HostRef) => Promise<HostDependencySnapshot | undefined>;
}>;

const capabilitiesInputSchema = {
  projectId: z
    .string()
    .max(256)
    .optional()
    .describe('Inspect provider choices on a destination from list_projects.'),
  includeUnavailableProviders: z
    .boolean()
    .optional()
    .describe(
      'When true, include providers that are not currently installed on the selected host.'
    ),
};

export function registerCapabilitiesTool(
  server: McpServer,
  caller: McpSessionScope,
  deps: CapabilitiesToolDeps & { check: () => void }
): void {
  server.registerTool(
    'emdash_capabilities',
    {
      title: 'Emdash Capabilities',
      description:
        'Return the current caller context and available providers on this host or the selected destination project’s host. Models include observed effort IDs and fastMode support. Missing choices are unknown. Bundled lists are hints only.',
      inputSchema: capabilitiesInputSchema,
      annotations: {
        readOnlyHint: true,
        idempotentHint: true,
        openWorldHint: false,
      },
    },
    async ({ includeUnavailableProviders, projectId }) => {
      deps.check();
      const payload = await buildCapabilitiesPayload(caller, deps, {
        projectId,
        includeUnavailableProviders: includeUnavailableProviders ?? false,
      });
      deps.check();
      return {
        content: [
          {
            type: 'text',
            text: JSON.stringify(payload),
          },
        ],
      };
    }
  );
}

export async function buildCapabilitiesPayload(
  caller: McpSessionScope,
  deps: CapabilitiesToolDeps,
  options: { includeUnavailableProviders?: boolean; projectId?: string } = {}
) {
  const targets = destinations(deps.db, caller.hostRef, deps.canTarget);
  const target = targets.find((p) => p.projectId === options.projectId);
  if (options.projectId && options.projectId !== caller.projectId && !target)
    throw new Error('Project unavailable');
  const providerHost = target ? parseHostRef(target.hostRef) : caller.hostRef;
  const [callerDetails, catalogs, dependencySnapshot] = await Promise.all([
    loadCallerDetails(deps.db, caller),
    launchCatalogs(deps.db, caller, providerHost),
    deps.getDependencySnapshot?.(providerHost).catch(() => undefined),
  ]);

  const hosts = [
    {
      hostRef: formatHostRef(caller.hostRef),
      type: caller.hostRef.type,
      availability: deps.getHostAvailability?.(caller.hostRef)?.kind ?? 'ready',
    },
  ];

  const includeUnavailable = options.includeUnavailableProviders ?? false;
  const providers = listPlugins()
    .map((plugin) => {
      const depView = dependencySnapshot?.dependencies[plugin.metadata.id];
      const status = depView?.status ?? 'unknown';
      const id = plugin.metadata.id;
      const fallback = plugin.capabilities.models;
      const catalog = modelCatalog(
        id === caller.providerId ? catalogs.live : undefined,
        catalogs.observed?.get(id) ?? [],
        fallback.kind === 'selectable' ? (fallback.modelOptions ?? {}) : {}
      );
      return {
        id,
        name: plugin.metadata.name,
        ...catalog,
        acpSupported: plugin.capabilities.acp.kind === 'supported',
        ...(plugin.capabilities.acp.kind === 'supported'
          ? { acpPermissions: orchestrationSupport(plugin.metadata.id) }
          : {}),
        tuiSupported: plugin.capabilities.prompt.kind !== 'none',
        tuiMcp: !!plugin.behavior.prompt?.activationMcp,
        status,
        installed: status === 'unknown' ? null : status === 'available',
        capabilities: {
          models: catalog.modelIds.length > 0,
          effort: catalog.models.some((model) => model.efforts?.length)
            ? true
            : catalog.models.length && catalog.models.every((model) => model.efforts !== undefined)
              ? false
              : null,
          fastMode: catalog.models.some((model) => model.fastMode)
            ? true
            : catalog.models.length && catalog.models.every((model) => model.fastMode !== undefined)
              ? false
              : null,
          autoApprove: plugin.capabilities.autoApprove.kind === 'supported',
          mcp: plugin.capabilities.mcp.kind === 'supported',
        },
      };
    })
    .filter((provider) => {
      if (!provider.acpSupported && !provider.tuiSupported) return false;
      if (includeUnavailable || provider.status === 'unknown') return true;
      return provider.installed;
    });

  return {
    caller: {
      projectId: caller.projectId,
      projectName: callerDetails.projectName,
      taskId: caller.taskId,
      taskName: callerDetails.taskName,
      conversationId: caller.conversationId,
      providerId: caller.providerId,
      runtime: caller.runtime,
      hostRef: formatHostRef(caller.hostRef),
      hostType: caller.hostRef.type,
      workspaceId: callerDetails.workspaceId,
      workspacePath: callerDetails.workspacePath,
      branch: callerDetails.branch,
    },
    orchestration: {
      ...defaultLimits,
      actions: caller.runtime === 'acp',
      requiresConfirmation: !!target,
      confirmationPolicy: target ? 'cross-machine' : 'unverified-origin-or-permissions',
      worktreeConfirmation: target ? 'always' : 'unless-full-access',
      scope: targets.length
        ? 'connected-projects'
        : caller.hostRef.type === 'local'
          ? 'local-project'
          : 'remote-project',
      crossMachineConfirmation: 'always',
      delivery: 'async',
    },
    hosts: [
      ...hosts,
      ...[...new Set(targets.map((p) => p.hostRef))].map((hostRef) => ({
        hostRef,
        type: parseHostRef(hostRef).type,
        availability: 'ready',
      })),
    ],
    providerHost: formatHostRef(providerHost),
    providers,
  };
}

async function loadCallerDetails(db: AppDb, caller: McpSessionScope) {
  const [row] = await db
    .select({
      projectName: projects.name,
      taskName: tasks.name,
      taskBranch: tasks.taskBranch,
      workspaceId: tasks.workspaceId,
      workspacePath: workspaceRegistryTable.path,
      observedGit: workspaceRegistryTable.observedGit,
      workspaceConfig: workspaceRegistryTable.config,
    })
    .from(tasks)
    .innerJoin(projects, and(eq(projects.id, tasks.projectId), isNull(projects.deletedAt)))
    .leftJoin(workspaceRegistryTable, eq(workspaceRegistryTable.id, tasks.workspaceId))
    .where(and(eq(tasks.id, caller.taskId), eq(tasks.projectId, caller.projectId)))
    .limit(1);

  const observedBranch =
    row?.observedGit && typeof row.observedGit === 'object' && 'branch' in row.observedGit
      ? (row.observedGit.branch ?? null)
      : null;
  const configuredBranch =
    row?.workspaceConfig?.git && 'branchName' in row.workspaceConfig.git
      ? (row.workspaceConfig.git.branchName ?? null)
      : null;

  return {
    projectName: row?.projectName ?? null,
    taskName: row?.taskName ?? null,
    workspaceId: row?.workspaceId ?? caller.workspaceId ?? null,
    workspacePath: row?.workspacePath ?? caller.workspacePath ?? null,
    branch: observedBranch ?? configuredBranch ?? row?.taskBranch ?? null,
  };
}

// A provider may expose different effort and speed choices after a model switch. Match
// each observation to its selected model, keeping the newest observation.
export function modelCatalog(
  live: ProviderConfigOption[] | undefined,
  observed: ProviderConfigOption[][],
  bundled: Record<string, { name: string }>
) {
  const variants = live ? [live, ...observed] : observed;
  const selector = acpLaunchOption(variants[0], 'model');
  type Controls = { efforts: string[]; fastMode: boolean };
  const controls = new Map<string, Controls>();
  for (const variant of variants) {
    const model = acpLaunchOption(variant, 'model');
    if (!model || controls.has(model.currentValue)) continue;
    const effort = acpLaunchOption(variant, 'thought_level');
    controls.set(model.currentValue, {
      efforts: effort ? providerChoices(effort).map((item) => item.value) : [],
      fastMode: !!acpLaunchOption(variant, 'speed'),
    });
  }
  const models: ({ id: string; name: string } & Partial<Controls>)[] = selector
    ? providerChoices(selector).map(({ value: id, name }) => ({
        id,
        name,
        ...controls.get(id),
      }))
    : variants.length
      ? []
      : Object.entries(bundled).map(([id, model]) => ({ id, name: model.name }));
  return {
    modelSource: selector ? (live ? 'live' : 'observed') : models.length ? 'bundled' : 'unknown',
    modelIds: models.map(({ id }) => id),
    models,
  };
}
