import { and, desc, eq, isNull } from 'drizzle-orm';
import {
  liveWorkspaces,
  workspaceRegistryTable as spaces,
} from '@core/features/workspaces/api/node/registry';
import type { AppDb } from '@core/services/app-db/node/db';
import { projects, tasks } from '@core/services/app-db/node/schema';

export function localTasks(
  db: AppDb,
  projectId: string,
  filter: { taskId?: string; status?: string; includeChildren?: boolean; limit: number }
) {
  return db
    .select({
      taskId: tasks.id,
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
      and(
        eq(tasks.workspaceId, spaces.id),
        eq(spaces.location, 'local'),
        isNull(spaces.deletionTombstone),
        liveWorkspaces()
      )
    )
    .innerJoin(projects, and(eq(tasks.projectId, projects.id), isNull(projects.deletedAt)))
    .where(
      and(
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
    .map(({ config, observed, ...task }) => ({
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

export function localTask(db: AppDb, projectId: string, taskId: string) {
  const task = localTasks(db, projectId, { taskId, limit: 1 })[0];
  if (!task?.workspacePath) throw new Error('Local task unavailable');
  return { ...task, workspacePath: task.workspacePath };
}
