import { hostRefFromParts } from '@emdash/core/primitives/host/api';
import { and, eq, isNull, sql } from 'drizzle-orm';
import { conversationRegistryTable } from '@core/features/conversations/api/node/registry';
import {
  liveWorkspaces,
  workspaceRegistryTable,
} from '@core/features/workspaces/api/node/registry';
import type { AppDb } from '@core/services/app-db/node/db';
import { projects, tasks } from '@core/services/app-db/node/schema';
import type { McpSessionScope } from '../api/node/mcp-server';
import { repository, validTaskHost } from './task-scope';
export function conversationScope(
  db: AppDb,
  conversationId: string,
  runtime: McpSessionScope['runtime']
) {
  const row = db
    .select({
      location: workspaceRegistryTable.location,
      ssh: workspaceRegistryTable.sshConnectionId,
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
        eq(workspaceRegistryTable.location, conversationRegistryTable.location),
        sql`${workspaceRegistryTable.sshConnectionId} IS ${conversationRegistryTable.sshConnectionId}`,
        isNull(workspaceRegistryTable.deletionTombstone),
        liveWorkspaces()
      )
    )
    .innerJoin(projects, and(eq(projects.id, tasks.projectId), isNull(projects.deletedAt)))
    .leftJoin(repository, eq(projects.repositoryWorkspaceId, repository.id))
    .where(
      and(
        eq(conversationRegistryTable.id, conversationId),
        eq(conversationRegistryTable.type, runtime),
        validTaskHost,
        isNull(conversationRegistryTable.deletionTombstone),
        isNull(conversationRegistryTable.untrackedAt)
      )
    )
    .get();

  if (!row?.providerId || !row.workspacePath) return null;
  const { location, ssh, ...scope } = row;
  return {
    ...scope,
    runtime,
    hostRef: hostRefFromParts(location, ssh),
    providerId: row.providerId,
    workspacePath: row.workspacePath,
  };
}
