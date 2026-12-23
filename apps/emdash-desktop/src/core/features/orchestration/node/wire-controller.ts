import type { Scope } from '@emdash/shared/concurrency';
import { createController } from '@emdash/wire/rpc';
import { expose, family, query } from '@emdash/wire/state';
import type { AppDb } from '@core/services/app-db/node/db';
import { appDbPokes, type TaskPoke } from '@core/services/app-db/node/pokes';
import { orchestrationContract } from '../api/contract';
import { activityChanges, conversationActivity, resolveConversation } from './activity';
import { toolBackend } from './mcp/backend';

export function createOrchestrationController(db: AppDb, scope: Scope) {
  const values = family(
    (conversationId: string, lifetime) => {
      const taskIds = new Set<string>();
      const projectIds = new Set<string>();
      const affected = ({ taskId, projectId }: TaskPoke) =>
        taskId ? taskIds.has(taskId) : projectId ? projectIds.has(projectId) : taskIds.size > 0;
      return query({
        scope: lifetime,
        fetch: async () => {
          const activity = conversationActivity(db, conversationId);
          taskIds.clear();
          projectIds.clear();
          for (const { task } of activity.rows) {
            if (!task) continue;
            taskIds.add(task.id);
            projectIds.add(task.projectId);
          }
          return activity;
        },
        pokes: [
          activityChanges(db).subscription((id) => id === conversationId),
          appDbPokes.tasks.subscription(affected),
          appDbPokes.workspaces.subscription(affected),
          appDbPokes.conversations.subscription(affected),
        ],
      });
    },
    { scope, name: 'conversation-activity', key: (id) => id }
  );
  const activity = expose(orchestrationContract.activity, {
    value: ({ conversationId }, lifetime) => {
      lifetime.add(values.retain(conversationId));
      return values(conversationId);
    },
  });
  scope.add(() => activity.dispose());
  return createController(orchestrationContract, {
    activity,
    resolve: ({ conversationId, targetId }) => resolveConversation(db, conversationId, targetId),
    stop: ({ conversationId, operationId }) =>
      toolBackend(db).coordinator.stopFromChat(conversationId, operationId),
  });
}
