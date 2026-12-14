import {
  formatHostRef,
  hostRefEquals,
  hostRefFromParts,
  type HostRef,
} from '@emdash/core/primitives/host/api';
import { and, desc, eq, isNull, isNotNull, or, sql } from 'drizzle-orm';
import { alias } from 'drizzle-orm/sqlite-core';
import {
  liveWorkspaces,
  workspaceRegistryTable as spaces,
} from '@core/features/workspaces/api/node/registry';
import type { AppDb } from '@core/services/app-db/node/db';
import { projects, tasks, sshConnections } from '@core/services/app-db/node/schema';

// Existing local projects may predate the repository workspace pointer.
// Never infer a remote identity from an incomplete or detached record.
export const repository = alias(spaces, 'orchestration_repository');
export const validTaskHost = and(
  or(
    and(eq(spaces.location, 'local'), isNull(spaces.sshConnectionId)),
    and(eq(spaces.location, 'remote'), isNotNull(spaces.sshConnectionId))
  ),
  or(
    and(isNull(projects.repositoryWorkspaceId), eq(spaces.location, 'local')),
    and(
      eq(repository.location, spaces.location),
      sql`${repository.sshConnectionId} IS ${spaces.sshConnectionId}`,
      isNull(repository.deletionTombstone)
    )
  )
);

export type DestinationCheck = (host: HostRef, projectId: string) => boolean;

export function destinations(db: AppDb, caller: HostRef, canTarget?: DestinationCheck) {
  if (!canTarget) return [];
  return db
    .select({
      projectId: projects.id,
      name: projects.name,
      machine: sshConnections.name,
      baseRef: projects.baseRef,
      location: spaces.location,
      ssh: spaces.sshConnectionId,
      workspaceId: spaces.id,
      workspacePath: spaces.path,
      observed: spaces.observedGit,
    })
    .from(projects)
    .innerJoin(spaces, eq(projects.repositoryWorkspaceId, spaces.id))
    .leftJoin(sshConnections, eq(sshConnections.id, spaces.sshConnectionId))
    .where(
      and(
        isNull(projects.deletedAt),
        isNull(spaces.deletionTombstone),
        liveWorkspaces(),
        isNotNull(spaces.path)
      )
    )
    .all()
    .flatMap(({ location, ssh, workspacePath, observed, ...project }) => {
      if (!workspacePath || !location || (location === 'remote' ? !ssh : !!ssh)) return [];
      const host = hostRefFromParts(location, ssh);
      if (hostRefEquals(caller, host) || !canTarget(host, project.projectId)) return [];
      return [
        {
          ...project,
          machine: project.machine ?? 'This computer',
          workspacePath,
          branch: observed?.branch ?? project.baseRef,
          hostRef: formatHostRef(host),
        },
      ];
    });
}

export function scopedTasks(
  db: AppDb,
  projectId: string,
  filter: { taskId?: string; status?: string; includeChildren?: boolean; limit: number }
) {
  return db
    .select({
      taskId: tasks.id,
      location: spaces.location,
      ssh: spaces.sshConnectionId,
      name: tasks.name,
      parentTaskId: tasks.parentTaskId,
      status: tasks.status,
      workspaceId: spaces.id,
      workspacePath: spaces.path,
      branch: tasks.taskBranch,
      observed: spaces.observedGit,
      config: spaces.config,
    })
    .from(tasks)
    .innerJoin(
      spaces,
      and(eq(tasks.workspaceId, spaces.id), isNull(spaces.deletionTombstone), liveWorkspaces())
    )
    .innerJoin(projects, and(eq(tasks.projectId, projects.id), isNull(projects.deletedAt)))
    .leftJoin(repository, eq(projects.repositoryWorkspaceId, repository.id))
    .where(
      and(
        validTaskHost,
        eq(tasks.projectId, projectId),
        eq(tasks.type, 'task'),
        isNull(tasks.deletedAt),
        isNull(tasks.archivedAt),
        filter.taskId ? eq(tasks.id, filter.taskId) : undefined,
        filter.status ? eq(tasks.status, filter.status) : undefined,
        filter.includeChildren === false ? isNull(tasks.parentTaskId) : undefined
      )
    )
    .orderBy(desc(tasks.updatedAt), tasks.id)
    .limit(filter.limit)
    .all()
    .map(({ config, observed, location, ssh, ...task }) => ({
      hostRef: formatHostRef(hostRefFromParts(location, ssh)),
      ...task,
      baseRef:
        config?.git?.kind === 'create-branch'
          ? config.git.fromBranch.type === 'local'
            ? config.git.fromBranch.branch
            : config.git.fromBranch.remote.name + '/' + config.git.fromBranch.branch
          : 'HEAD',
      branch:
        observed?.branch ??
        (config?.git && 'branchName' in config.git ? config.git.branchName : null) ??
        task.branch,
    }));
}

export function scopedTask(db: AppDb, projectId: string, taskId: string) {
  const task = scopedTasks(db, projectId, { taskId, limit: 1 })[0];
  if (!task?.workspacePath) throw new Error('Task unavailable');
  return { ...task, workspacePath: task.workspacePath };
}
