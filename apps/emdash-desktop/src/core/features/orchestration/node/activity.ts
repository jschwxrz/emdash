import { pokeChannel } from '@emdash/wire/state';
import { and, eq, isNull, asc, sql } from 'drizzle-orm';
import { listPlugins } from '@core/features/agents/api/node/plugin-registry';
import { conversationRegistryTable as conversations } from '@core/features/conversations/api/node/registry';
import type { AppDb } from '@core/services/app-db/node/db';
import {
  orchestrationWatches as watches,
  orchestrationRoots as roots,
} from '@core/services/app-db/node/schema';
import type { ConversationRow } from '../api/contract';
import { localScope } from './local-scope';

const channels = new WeakMap<AppDb, ReturnType<typeof pokeChannel<string>>>();
export function activityChanges(db: AppDb) {
  let channel = channels.get(db);
  if (!channel) {
    channel = pokeChannel<string>('conversation-activity');
    channels.set(db, channel);
  }
  return channel;
}

export function resolveConversation(db: AppDb, conversationId: string, targetId: string) {
  const caller = localScope(db, conversationId, 'acp');
  const target = localScope(db, targetId, 'acp');
  if (!caller || !target || caller.projectId !== target.projectId) return null;
  return { projectId: target.projectId, taskId: target.taskId, conversationId: targetId };
}

export function conversationActivity(db: AppDb, conversationId: string) {
  const caller = localScope(db, conversationId, 'acp');
  if (!caller) return { rows: [], deliveryIds: [] };
  const records = db
    .select({
      operationId: watches.id,
      conversationId: watches.targetId,
      callerPromptId: watches.callerPromptId,
      clientRequestId: watches.clientRequestId,
      provider: watches.provider,
      title: conversations.title,
      target: conversations.id,
      status: watches.status,
      createdAt: watches.createdAt,
      finishedAt: watches.finishedAt,
      deliveryId: watches.deliveryId,
    })
    .from(watches)
    .innerJoin(roots, and(eq(roots.id, watches.rootId), eq(roots.projectId, caller.projectId)))
    .leftJoin(
      conversations,
      and(
        eq(conversations.id, watches.targetId),
        eq(conversations.projectId, caller.projectId),
        eq(conversations.taskId, watches.targetTaskId),
        eq(conversations.type, 'acp'),
        isNull(conversations.deletionTombstone),
        isNull(conversations.untrackedAt)
      )
    )
    .where(eq(watches.callerId, conversationId))
    // A queued follow-up can have the same timestamp as its predecessor.
    .orderBy(asc(watches.createdAt), sql`${watches}.rowid`)
    .all();
  if (!records.length) return { rows: [], deliveryIds: [] };
  const providers = new Map(listPlugins().map((p) => [p.metadata.id, p.metadata.name]));
  const rows = new Map<string, ConversationRow>();
  const deliveryIds = new Set<string>();
  for (const { deliveryId, target, title, ...record } of records) {
    if (deliveryId) deliveryIds.add(deliveryId);
    const first = rows.get(record.conversationId);
    // Keep the original position, but let Stop address the current turn, not a queued follow-up.
    if (
      first &&
      first.finishedAt === null &&
      (record.status === 'waiting' || record.finishedAt !== null)
    )
      continue;
    rows.set(record.conversationId, {
      ...record,
      callerPromptId: first?.callerPromptId ?? record.callerPromptId,
      clientRequestId: first?.clientRequestId ?? record.clientRequestId,
      provider: providers.get(record.provider) ?? record.provider,
      title: title?.trim() || 'Conversation',
      available: target !== null,
    });
  }
  return { rows: [...rows.values()], deliveryIds: [...deliveryIds] };
}
