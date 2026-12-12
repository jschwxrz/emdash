import type { TranscriptTurn } from '@emdash/core/runtimes/acp/api/client';
import type { Scope } from '@emdash/shared/concurrency';
import type { ConversationsRuntimeBroker } from '@core/features/conversations/api/runtime-adapter';
import type { TaskService } from '@core/features/tasks/api/node/task-service';
import type { AppDb } from '@core/services/app-db/node/db';
import type { OrchestrationCoordinator } from '../coordinator';

export type ToolBackend = {
  coordinator: OrchestrationCoordinator;
  runtimes: ConversationsRuntimeBroker;
  tasks: Pick<TaskService, 'createTask' | 'renameTask' | 'provisionWorkspace'>;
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
export function toolBackend(db: AppDb) {
  const backend = backends.get(db);
  if (!backend) throw new Error('Desktop coordinator unavailable');
  return backend;
}
