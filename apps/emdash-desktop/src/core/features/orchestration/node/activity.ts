import { formatHostRef } from '@emdash/core/primitives/host/api';
import { pokeChannel } from '@emdash/wire/state';
import { and, eq, isNull, asc, sql, or, isNotNull } from 'drizzle-orm';
import { z } from 'zod';
import { listPlugins } from '@core/features/agents/api/node/plugin-registry';
import { conversationRegistryTable as conversations } from '@core/features/conversations/api/node/registry';
import {
  workspaceRegistryTable as spaces,
  liveWorkspaces,
} from '@core/features/workspaces/api/node/registry';
import type { AppDb } from '@core/services/app-db/node/db';
import {
  orchestrationWatches as watches,
  orchestrationDeliveries as deliveries,
  orchestrationRoots as roots,
  orchestrationInbox as inbox,
  tasks,
} from '@core/services/app-db/node/schema';
import type { AgentMessage, ConversationRow } from '../api/contract';
import { conversationScope } from './conversation-scope';

const channels = new WeakMap<AppDb, ReturnType<typeof pokeChannel<string>>>();

// Only the coordinator observing the exact active turn can supply an approval.
// Never persist provider request text or use these display hints for authorization.
type Attention =
  | { approval: string; interrupted?: never }
  | { interrupted: true; approval?: never };
const attention = new WeakMap<AppDb, Map<string, Attention>>();

export function updateAttention(
  db: AppDb,
  watch: { id: string; callerId: string },
  next?: Attention
) {
  let entries = attention.get(db);
  const previous = entries?.get(watch.id);
  if (previous?.approval === next?.approval && previous?.interrupted === next?.interrupted) return;
  if (!entries) {
    entries = new Map();
    attention.set(db, entries);
  }
  if (next) entries.set(watch.id, next);
  else entries.delete(watch.id);
  activityChanges(db).poke(watch.callerId);
}

export function clearAttention(db: AppDb) {
  attention.delete(db);
}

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
  // Until the worker accepts the assignment, render the desktop's durable
  // launch. Once accepted the transcript owns the text under the same ID.
  const messages: AgentMessage[] = db
    .select({
      promptId: watches.promptId,
      conversationId: watches.callerId,
      providerId: watches.callerProvider,
      title: conversations.title,
      source: conversations.id,
      pending: watches.pendingLaunch,
      operationId: watches.id,
      status: watches.status,
      result: watches.result,
    })
    .from(watches)
    .innerJoin(
      roots,
      and(
        eq(roots.id, watches.rootId),
        sql`coalesce(${watches.targetProjectId},${roots.projectId}) = ${caller.projectId}`,
        eq(watches.targetHostRef, formatHostRef(caller.hostRef)),
        eq(watches.targetTaskId, caller.taskId),
        or(
          eq(watches.targetWorkspaceId, caller.workspaceId),
          and(isNull(watches.targetWorkspaceId), isNotNull(watches.pendingLaunch))
        )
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
    .map(({ title, source, pending, operationId, status, result, ...entry }) => ({
      ...entry,
      ...(['cancelled', 'superseded', 'unknown'].includes(status) && { withdrawn: true }),
      ...(pending && {
        launch: {
          operationId,
          text: pending.text,
          model: pending.model,
          effort: pending.effort,
          fastMode: pending.fastMode,
          ...(status === 'failed' && {
            error: result || 'Launch failed before the prompt was sent.',
          }),
        },
      }),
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
      launchTitle: sql<
        string | null
      >`case when json_valid(${watches.pendingLaunch}) then json_extract(${watches.pendingLaunch}, '$.title') end`,
      workspacePending: sql<number>`${watches.targetWorkspaceId} is null`,
      target: conversations.id,
      status: watches.status,
      createdAt: watches.createdAt,
      finishedAt: watches.finishedAt,
      deliveryId: watches.deliveryId,
      deliveryStatus: deliveries.status,
      taskId: tasks.id,
      taskName: tasks.name,
      projectId: tasks.projectId,
      pinned: tasks.isPinned,
      branch: tasks.taskBranch,
      workspaceId: spaces.id,
      workspaceKind: spaces.kind,
      git: spaces.observedGit,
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
        sql`${conversations.taskId} = coalesce(${watches.targetTaskId},${roots.taskId})`,
        eq(conversations.type, 'acp'),
        isNull(conversations.deletionTombstone),
        isNull(conversations.untrackedAt)
      )
    )
    .leftJoin(
      tasks,
      and(
        eq(tasks.id, conversations.taskId),
        eq(tasks.projectId, conversations.projectId),
        sql`${tasks.workspaceId} = coalesce(${watches.targetWorkspaceId},${roots.workspaceId})`,
        isNull(tasks.archivedAt),
        isNull(tasks.deletedAt)
      )
    )
    .leftJoin(
      spaces,
      and(
        eq(spaces.id, tasks.workspaceId),
        eq(spaces.location, conversations.location),
        sql`${spaces.sshConnectionId} IS ${conversations.sshConnectionId}`,
        isNull(spaces.deletionTombstone),
        liveWorkspaces()
      )
    )
    .leftJoin(deliveries, eq(deliveries.id, watches.deliveryId))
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
    // Taking over revokes a wake's authority. Preserve the report for a wake
    // that was already received, even when the parent starts a later turn.
    .leftJoin(
      inbox,
      and(
        eq(inbox.promptId, deliveries.id),
        eq(inbox.conversationId, conversationId),
        eq(inbox.generation, deliveries.generation)
      )
    )
    .where(
      and(
        eq(deliveries.conversationId, conversationId),
        or(
          eq(deliveries.status, 'accepted'),
          and(eq(deliveries.status, 'suppressed'), isNotNull(inbox.acceptedAt))
        )
      )
    )
    .all()) {
    for (const result of deliveredResults(delivery.body)) {
      const source = sources.get(result.promptId);
      if (!source || source.deliveryId !== delivery.id) continue;
      messages.push({
        promptId: delivery.id,
        conversationId: source.conversationId,
        providerId: source.provider,
        title: source.title?.trim() || 'Conversation',
        available: source.workspaceId !== null,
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
      title: title?.trim() || source.launchTitle || 'Conversation',
      ...(source.workspacePending === 1 && record.status === 'provisioning' && { preparing: true }),
      available: target !== null && source.workspaceId !== null,
      ...(source.workspaceId && source.taskId && source.projectId && source.taskName
        ? {
            task: {
              id: source.taskId,
              name: source.taskName,
              projectId: source.projectId,
              worktree:
                source.workspaceKind === 'worktree' && source.workspaceId !== caller.workspaceId,
              pinned: source.pinned === 1,
              branch: source.git?.branch ?? source.branch,
            },
          }
        : {}),
      ...(record.finishedAt === null ? attention.get(db)?.get(record.operationId) : {}),
      ...(source.deliveryStatus === 'unknown' ? { deliveryUnknown: true } : {}),
    });
  }
  return { rows: [...rows.values()], messages };
}
