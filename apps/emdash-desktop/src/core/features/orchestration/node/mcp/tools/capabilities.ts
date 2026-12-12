import { formatHostRef, type HostRef } from '@emdash/core/primitives/host/api';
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

export type CapabilitiesToolDeps = Readonly<{
  db: AppDb;

  getHostAvailability?: (host: HostRef) => HostAvailabilityState;
  getDependencySnapshot?: (host: HostRef) => Promise<HostDependencySnapshot | undefined>;
}>;

const capabilitiesInputSchema = {
  includeUnavailableProviders: z
    .boolean()
    .optional()
    .describe('When true, include providers that are not currently installed on the caller host.'),
};

export function registerCapabilitiesTool(
  server: McpServer,
  caller: McpSessionScope,
  deps: CapabilitiesToolDeps
): void {
  server.registerTool(
    'emdash_capabilities',
    {
      title: 'Emdash Capabilities',
      description:
        'Return the current caller context (project, task, conversation, host, branch, worktree), caller host, and available Chat and Terminal agent providers.',
      inputSchema: capabilitiesInputSchema,
      annotations: {
        readOnlyHint: true,
        idempotentHint: true,
        openWorldHint: false,
      },
    },
    async ({ includeUnavailableProviders }) => {
      const payload = await buildCapabilitiesPayload(caller, deps, {
        includeUnavailableProviders: includeUnavailableProviders ?? false,
      });
      return {
        content: [
          {
            type: 'text',
            text: JSON.stringify(payload, null, 2),
          },
        ],
      };
    }
  );
}

export async function buildCapabilitiesPayload(
  caller: McpSessionScope,
  deps: CapabilitiesToolDeps,
  options: { includeUnavailableProviders?: boolean } = {}
) {
  const [callerDetails, dependencySnapshot] = await Promise.all([
    loadCallerDetails(deps.db, caller),
    deps.getDependencySnapshot?.(caller.hostRef).catch(() => undefined),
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
      return {
        id: plugin.metadata.id,
        name: plugin.metadata.name,
        modelIds:
          plugin.capabilities.models.kind === 'selectable'
            ? Object.keys(plugin.capabilities.models.modelOptions ?? {})
            : [],
        acpSupported: plugin.capabilities.acp.kind === 'supported',
        ...(plugin.capabilities.acp.kind === 'supported'
          ? { acpPermissions: orchestrationSupport(plugin.metadata.id) }
          : {}),
        tuiSupported: plugin.capabilities.prompt.kind !== 'none',
        tuiMcp: !!plugin.behavior.prompt?.activationMcp,
        status,
        installed: status === 'unknown' ? null : status === 'available',
        capabilities: {
          models: plugin.capabilities.models.kind === 'selectable',
          effort: plugin.capabilities.effort.kind === 'selectable',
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
      requiresConfirmation: true,
      scope: 'local-project',
      delivery: 'async',
    },
    hosts,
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
