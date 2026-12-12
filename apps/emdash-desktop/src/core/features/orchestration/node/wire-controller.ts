import type { Scope } from '@emdash/shared/concurrency';
import { createController } from '@emdash/wire/rpc';
import { expose, family, query } from '@emdash/wire/state';
import type { AppDb } from '@core/services/app-db/node/db';
import { orchestrationContract } from '../api/contract';
import { activityChanges, conversationActivity, resolveConversation } from './activity';
import { toolBackend } from './mcp/backend';

export function createOrchestrationController(db: AppDb, scope: Scope) {
  const values = family(
    (conversationId: string, lifetime) =>
      query({
        scope: lifetime,
        fetch: async () => conversationActivity(db, conversationId),
        pokes: [activityChanges(db).subscription((id) => id === conversationId)],
      }),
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
