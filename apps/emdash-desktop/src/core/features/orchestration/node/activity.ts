import { formatHostRef } from '@emdash/core/primitives/host/api';
import { pokeChannel } from '@emdash/wire/state';
import { and, eq, isNull, asc, sql, or } from 'drizzle-orm';
import { z } from 'zod';
import { listPlugins } from '@core/features/agents/api/node/plugin-registry';
import { conversationRegistryTable as conversations } from '@core/features/conversations/api/node/registry';
import type { AppDb } from '@core/services/app-db/node/db';
import {
  orchestrationWatches as watches,
  orchestrationDeliveries as deliveries,
  orchestrationRoots as roots,
} from '@core/services/app-db/node/schema';
import type { AgentMessage, ConversationRow } from '../api/contract';
import { conversationScope } from './conversation-scope';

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
  const caller = conversationScope(db, conversationId, 'acp');
  const target = conversationScope(db, targetId, 'acp');
  if (!caller || !target) return null;
  if (caller.projectId !== target.projectId) {
    const linked = (from: typeof caller, to: typeof target) =>
      and(
        eq(watches.callerId, from.conversationId),
        eq(roots.projectId, from.projectId),
        eq(roots.hostRef, formatHostRef(from.hostRef)),
        eq(roots.workspaceId, from.workspaceId),
        eq(roots.taskId, from.taskId),
        eq(watches.targetId, to.conversationId),
        eq(watches.targetProjectId, to.projectId),
        eq(watches.targetTaskId, to.taskId),
        eq(watches.targetWorkspaceId, to.workspaceId),
        eq(watches.targetHostRef, formatHostRef(to.hostRef))
      );
    if (
      !db
        .select({ id: watches.id })
        .from(watches)
        .innerJoin(roots, eq(roots.id, watches.rootId))
        .where(or(linked(caller, target), linked(target, caller)))
        .get()
    )
      return null;
  }
  return { projectId: target.projectId, taskId: target.taskId, conversationId: targetId };
}

const batch = z.object({
  kind: z.literal('untrusted_conversation_results'),
  results: z.array(z.object({ promptId: z.string(), text: z.string(), truncated: z.boolean() })),
});

function deliveredResults(body: string) {
  try {
    return batch.parse(JSON.parse(body)).results;
  } catch {
    return [];
  }
}

export function conversationActivity(db: AppDb, conversationId: string) {
  const caller = conversationScope(db, conversationId, 'acp');
  if (!caller) return { rows: [], messages: [] };
  // The receiving chat gets the sender identity only. Its transcript already
  // has the prompt, so the activity model never needs to copy the assignment.
  const messages: AgentMessage[] = db
    .select({
      promptId: watches.promptId,
      conversationId: watches.callerId,
      providerId: watches.callerProvider,
      title: conversations.title,
      source: conversations.id,
    })
    .from(watches)
    .innerJoin(
      roots,
      and(
        eq(roots.id, watches.rootId),
        sql`coalesce(${watches.targetProjectId},${roots.projectId}) = ${caller.projectId}`,
        eq(watches.targetHostRef, formatHostRef(caller.hostRef)),
        eq(watches.targetWorkspaceId, caller.workspaceId)
      )
    )
    .leftJoin(
      conversations,
      and(
        eq(conversations.id, watches.callerId),
        eq(conversations.projectId, roots.projectId),
        eq(conversations.type, 'acp'),
        isNull(conversations.deletionTombstone),
        isNull(conversations.untrackedAt)
      )
    )
    .where(eq(watches.targetId, conversationId))
    .all()
    .map(({ title, source, ...entry }) => ({
      ...entry,
      title: title?.trim() || 'Conversation',
      available: source !== null,
    }));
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
      sourcePromptId: watches.promptId,
    })
    .from(watches)
    .innerJoin(
      roots,
      and(
        eq(roots.id, watches.rootId),
        eq(roots.projectId, caller.projectId),
        eq(roots.hostRef, formatHostRef(caller.hostRef))
      )
    )
    .leftJoin(
      conversations,
      and(
        eq(conversations.id, watches.targetId),
        sql`${conversations.projectId} = coalesce(${watches.targetProjectId},${roots.projectId})`,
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
  if (!records.length) return { rows: [], messages };
  const providers = new Map(listPlugins().map((p) => [p.metadata.id, p.metadata.name]));
  const rows = new Map<string, ConversationRow>();
  const sources = new Map(records.map((record) => [record.sourcePromptId, record]));
  // Use the exact bounded text the parent received. Never infer identity
  // from chat text or fetch another conversation's transcript.
  for (const delivery of db
    .select({ id: deliveries.id, body: deliveries.body })
    .from(deliveries)
    .where(and(eq(deliveries.conversationId, conversationId), eq(deliveries.status, 'accepted')))
    .all()) {
    for (const result of deliveredResults(delivery.body)) {
      const source = sources.get(result.promptId);
      if (!source || source.deliveryId !== delivery.id) continue;
      messages.push({
        promptId: delivery.id,
        conversationId: source.conversationId,
        providerId: source.provider,
        title: source.title?.trim() || 'Conversation',
        available: source.target !== null,
        report: {
          sourcePromptId: result.promptId,
          text: result.text,
          truncated: result.truncated,
          status: source.status,
        },
      });
    }
  }
  for (const source of records) {
    const { target, title, ...record } = source;
    const first = rows.get(record.conversationId);
    // Keep the original position, but let Stop address the current turn, not a queued follow-up.
    if (
      first &&
      first.finishedAt === null &&
      (record.status === 'waiting' || record.finishedAt !== null)
    )
      continue;
    rows.set(record.conversationId, {
      operationId: record.operationId,
      conversationId: record.conversationId,
      createdAt: record.createdAt,
      finishedAt: record.finishedAt,
      status: record.status,
      providerId: record.provider,
      callerPromptId: first?.callerPromptId ?? record.callerPromptId,
      clientRequestId: first?.clientRequestId ?? record.clientRequestId,
      provider: providers.get(record.provider) ?? record.provider,
      title: title?.trim() || 'Conversation',
      available: target !== null,
    });
  }
  return { rows: [...rows.values()], messages };
}
