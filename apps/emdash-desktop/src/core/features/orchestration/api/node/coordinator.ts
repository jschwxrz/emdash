import type { Scope } from '@emdash/shared/concurrency';
import type { Logger } from '@emdash/shared/logger';
import type { ConversationsRuntimeBroker } from '@core/features/conversations/api/runtime-adapter';
import type { AppDb } from '@core/services/app-db/node/db';
import { acpSessions } from '../../node/acp-sessions';
import { conversationScope } from '../../node/conversation-scope';
import { OrchestrationCoordinator } from '../../node/coordinator';
import type { CoordinatorSessions } from '../../node/policy';

export function startCoordinator(
  context: { db: AppDb; runtimes: ConversationsRuntimeBroker; logger: Logger },
  scope: Scope,
  commands: Pick<CoordinatorSessions, 'create' | 'start' | 'send'>
) {
  const report = () => context.logger.warn('Failed to reconcile a conversation operation');
  const coordinator = new OrchestrationCoordinator(
    context.db,
    acpSessions(context.runtimes, commands, (id) => {
      const scope = conversationScope(context.db, id, 'acp');
      if (!scope) throw new Error('Conversation scope unavailable');
      return scope.hostRef;
    }),
    report
  );
  scope.add(() => coordinator.dispose());
  void coordinator.reconcile().catch(report);
  return coordinator;
}
