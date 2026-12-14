import { formatHostRef, hostRefEquals, type HostRef } from '@emdash/core/primitives/host/api';
import type { TranscriptTurn } from '@emdash/core/runtimes/acp/api/client';
import type { Scope } from '@emdash/shared/concurrency';
import type {
  ProviderSettingsKey,
  ProviderSettingsSnapshot,
} from '@core/features/conversations/api/provider-settings';
import type { ConversationsRuntimeBroker } from '@core/features/conversations/api/runtime-adapter';
import type { TaskService } from '@core/features/tasks/api/node/task-service';
import type { AppDb } from '@core/services/app-db/node/db';
import type { McpSessionScope } from '../../api/node/mcp-server';
import type { OrchestrationCoordinator } from '../coordinator';

export type ToolBackend = {
  coordinator: OrchestrationCoordinator;
  attachedHost: (projectId: string) => HostRef | undefined;
  runtimes: ConversationsRuntimeBroker;
  tasks: Pick<TaskService, 'createTask' | 'renameTask' | 'provisionWorkspace'>;
  catalogs: (
    host: ProviderSettingsKey['host']
  ) => Promise<Map<string, ProviderSettingsSnapshot['catalogs']>>;
  cached: (
    id: string,
    sessionId: string | null
  ) => { turns: TranscriptTurn[]; updatedAt: number; nextCursor: number | null } | null;
};
// The private worker endpoint boots before desktop controllers. Publish the
// fully assembled backend only for the lifetime of the owning desktop scope.
const backends = new WeakMap<AppDb, ToolBackend>();
export function bindToolBackend(scope: Scope, db: AppDb, backend: ToolBackend) {
  backends.set(db, backend);
  scope.add(() => {
    if (backends.get(db) === backend) backends.delete(db);
  });
}
export function isAttachedDestination(db: AppDb, host: HostRef, projectId: string) {
  const attached = backends.get(db)?.attachedHost(projectId);
  return !!attached && hostRefEquals(attached, host);
}

export function toolBackend(db: AppDb) {
  const backend = backends.get(db);
  if (!backend) throw new Error('Desktop coordinator unavailable');
  return backend;
}

// Read only the caller's existing session. Discovery must not start a provider.
export async function launchCatalogs(db: AppDb, caller: McpSessionScope, host = caller.hostRef) {
  const backend = backends.get(db);
  if (!backend) return {};
  const [observed, live] = await Promise.all([
    backend.catalogs(formatHostRef(host)).catch(() => undefined),
    hostRefEquals(host, caller.hostRef) && caller.runtime === 'acp'
      ? backend.runtimes
          .client(caller.hostRef)
          .then(async (runtime) => {
            if (!runtime.success) return;
            const config = await runtime.data.acp.session
              .state({ conversationId: caller.conversationId }, 'config')
              .snapshot();
            return config.data.options;
          })
          .catch(() => undefined)
      : undefined,
  ]);
  return { observed, live };
}
