import { LOCAL_HOST_REF } from '@emdash/core/primitives/host/api';
import { and, eq, isNull } from 'drizzle-orm';
import { conversationRegistryTable } from '@core/features/conversations/api/node/registry';
import {
  liveWorkspaces,
  workspaceRegistryTable,
} from '@core/features/workspaces/api/node/registry';
import type { AppDb } from '@core/services/app-db/node/db';
import { projects, tasks } from '@core/services/app-db/node/schema';
import type { McpSessionScope } from '../api/node/mcp-server';
export function localScope(db: AppDb, conversationId: string, runtime: McpSessionScope['runtime']) {
  const row = db
    .select({
      conversationId: conversationRegistryTable.id,
      projectId: tasks.projectId,
      taskId: tasks.id,
      providerId: conversationRegistryTable.provider,
      workspaceId: workspaceRegistryTable.id,
      workspacePath: workspaceRegistryTable.path,
    })
    .from(conversationRegistryTable)
    .innerJoin(
      tasks,
      and(
        eq(tasks.id, conversationRegistryTable.taskId),
        eq(tasks.projectId, conversationRegistryTable.projectId),
        isNull(tasks.deletedAt),
        isNull(tasks.archivedAt)
      )
    )
    .innerJoin(
      workspaceRegistryTable,
      and(
        eq(workspaceRegistryTable.id, tasks.workspaceId),
        eq(workspaceRegistryTable.location, 'local'),
        isNull(workspaceRegistryTable.deletionTombstone),
        liveWorkspaces()
      )
    )
    .innerJoin(projects, and(eq(projects.id, tasks.projectId), isNull(projects.deletedAt)))
    .where(
      and(
        eq(conversationRegistryTable.id, conversationId),
        eq(conversationRegistryTable.type, runtime),
        eq(conversationRegistryTable.location, 'local'),
        isNull(conversationRegistryTable.deletionTombstone),
        isNull(conversationRegistryTable.untrackedAt)
      )
    )
    .get();

  if (!row?.providerId || !row.workspacePath) return null;
  return {
    ...row,
    runtime,
    hostRef: LOCAL_HOST_REF,
    providerId: row.providerId,
    workspacePath: row.workspacePath,
  };
}
