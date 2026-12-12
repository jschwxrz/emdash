import type { Scope } from '@emdash/shared/concurrency';
import type { Logger } from '@emdash/shared/logger';
import type { ConversationsRuntimeBroker } from '@core/features/conversations/api/runtime-adapter';
import type { AppDb } from '@core/services/app-db/node/db';
import { localAcpSessions } from '../../node/acp-sessions';
import { OrchestrationCoordinator } from '../../node/coordinator';
import type { LocalSessions } from '../../node/policy';

export function startCoordinator(
  context: { db: AppDb; runtimes: ConversationsRuntimeBroker; logger: Logger },
  scope: Scope,
  commands: Pick<LocalSessions, 'create' | 'start' | 'send'>
) {
  const report = () => context.logger.warn('Failed to reconcile a local conversation operation');
  const coordinator = new OrchestrationCoordinator(
    context.db,
    localAcpSessions(context.runtimes, commands),
    report
  );
  scope.add(() => coordinator.dispose());
  void coordinator.reconcile().catch(report);
  return coordinator;
}
