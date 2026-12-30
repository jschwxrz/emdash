import { createHash, randomUUID } from 'node:crypto';
import {
  formatHostRef,
  parseHostRef,
  sshConnectionIdOf,
  type HostRef,
} from '@emdash/core/primitives/host/api';
import { and, eq, isNotNull, isNull } from 'drizzle-orm';
import { z } from 'zod';
import type { AppDb } from '@core/services/app-db/node/db';
import {
  orchestrationActions as actions,
  orchestrationWatches as watches,
} from '@core/services/app-db/node/schema';
import { conversationLink } from '../../../api/conversation-link';
import type { McpSessionScope } from '../../../api/node/mcp-server';
import { conversationScope } from '../../conversation-scope';
import { interactionModeSchema, runtimeModeSchema, orchestrationSupport } from '../../permissions';
import { requestSchema, type CoordinatorSessions } from '../../policy';
import { scopedTask, destinations, type DestinationCheck } from '../../task-scope';
import { toolBackend } from '../backend';

export const id = z.string().trim().min(1).max(256);
const title = z
  .string()
  .trim()
  .min(1)
  .max(160)
  .regex(/^[^\p{Cc}\p{Cf}]+$/u);
const ref = z
  .string()
  .regex(/^[A-Za-z0-9][A-Za-z0-9._/-]{0,180}$/)
  .refine(
    (v) => !v.includes('..') && !v.includes('//') && !v.endsWith('/') && !v.endsWith('.lock')
  );
const common = { clientRequestId: requestSchema.shape.clientRequestId };
const branch = { baseRef: ref.optional(), branch: ref.optional() };
const launch = {
  provider: id.optional(),
  model: requestSchema.shape.model.describe('Exact ACP model ID from emdash_capabilities.'),
  effort: requestSchema.shape.effort.describe(
    'Exact thought level ID for this model, such as low or high.'
  ),
  fastMode: requestSchema.shape.fastMode.describe(
    'Set Fast mode on or off. May increase usage. Omit to keep the provider setting. Unsupported requests fail before the prompt is sent.'
  ),
  runtimeMode: runtimeModeSchema.default('inherit'),
  interactionMode: interactionModeSchema.default('inherit'),
};
const notify = { notifyOnComplete: z.boolean().default(true) };
export const mutations = {
  start_conversation: z.strictObject({
    ...common,
    ...launch,
    ...notify,
    ...branch,
    title: title.optional(),
    prompt: requestSchema.shape.text,
    workspace: z.enum(['current', 'new_worktree']).optional(),
    projectId: id.optional(),
    taskId: id.optional(),
  }),
  send_message: z.strictObject({
    ...common,
    ...notify,
    conversationId: id,
    message: requestSchema.shape.text,
    placement: z.enum(['auto', 'queue']).default('auto'),
  }),
  cancel_conversation: z.strictObject({
    ...common,
    conversationId: id,
    operationId: id,
    reason: z.string().max(512).optional(),
  }),
  create_task: z.strictObject({
    ...common,
    ...launch,
    ...branch,
    title,
    projectId: id.optional(),
    prompt: requestSchema.shape.text.optional(),
  }),
  rename_task: z.strictObject({ ...common, taskId: id.optional(), title }),
};
type Action = {
  [K in keyof typeof mutations]: { name: K; args: z.output<(typeof mutations)[K]> };
}[keyof typeof mutations];
export type ActionContext = {
  db: AppDb;
  canTarget?: DestinationCheck;
  supportsRestrictedWorktree?: (connectionId: string) => boolean;
  caller: McpSessionScope;
  check: () => void;
  signal: AbortSignal;
};
type Receipt = typeof actions.$inferSelect;
export class ActionError extends Error {}

function receipt(db: AppDb, projectId: string, callerId: string, action: Action, row: Receipt) {
  const coordinator = toolBackend(db).coordinator;
  const watch = db
    .select()
    .from(watches)
    .where(and(eq(watches.callerId, callerId), eq(watches.clientRequestId, row.clientRequestId)))
    .get();
  if (watch && !watch.targetWorkspaceId) {
    return { taskId: row.taskId, ...coordinator.status(callerId, watch.id) };
  }
  if (watch) {
    const task = scopedTask(db, watch.targetProjectId ?? projectId, row.taskId);
    if (
      task.hostRef !== watch.targetHostRef ||
      task.workspaceId !== watch.targetWorkspaceId ||
      task.workspacePath !== watch.targetWorkspacePath
    )
      throw new ActionError('Destination changed.');
    return {
      hostRef: task.hostRef,
      projectId: watch.targetProjectId ?? projectId,
      branch: task.branch,
      workspacePath: task.workspacePath,
      taskId: row.taskId,
      ...coordinator.status(callerId, watch.id),
      link: conversationLink(
        watch.targetId,
        'title' in action.args ? action.args.title : undefined
      ),
      next: watch.notify
        ? 'Completion is delivered automatically. Do not poll.'
        : 'Use read_conversation with the promptId for the result.',
    };
  }
  if (row.state !== 'completed')
    return {
      taskId: row.taskId,
      status: row.state === 'reserved' ? 'pending_or_unknown' : 'failed',
      next: 'Inspect the task before retrying. No action will be replayed.',
    };
  if (action.name === 'cancel_conversation')
    return { operationId: row.operationId, cancelled: row.cancelled };
  return {
    taskId: row.taskId,
    status: 'completed',
    title: 'title' in action.args ? action.args.title : undefined,
  };
}

export async function executeAction(context: ActionContext, action: Action) {
  const { caller, db, check, signal } = context;
  check();
  if (caller.runtime !== 'acp') throw new ActionError('A foreground ACP turn is required.');
  const { coordinator, tasks } = toolBackend(db);
  const callerId = caller.conversationId;
  let projectId = ('projectId' in action.args && action.args.projectId) || caller.projectId;
  const { clientRequestId } = action.args;
  const digest = createHash('sha256').update(JSON.stringify(action)).digest('hex');
  const key = and(eq(actions.callerId, callerId), eq(actions.clientRequestId, clientRequestId));
  function existing() {
    const row = db.select().from(actions).where(key).get();
    if (!row) return;
    if (row.digest !== digest)
      throw new ActionError(
        'Conflicting request key. Use a new clientRequestId for a different action.'
      );
    return receipt(db, projectId, callerId, action, row);
  }
  const old = existing();
  if (old) return old;

  const isolated =
    action.name === 'create_task' ||
    (action.name === 'start_conversation' && action.args.workspace === 'new_worktree');
  if (
    action.name === 'start_conversation' &&
    ((action.args.workspace && action.args.taskId) ||
      (!isolated && (action.args.branch || action.args.baseRef)))
  )
    throw new ActionError('Choose exactly one task target. Branch options require new_worktree.');
  let taskId = 'taskId' in action.args && action.args.taskId ? action.args.taskId : caller.taskId;
  let provider =
    'provider' in action.args && action.args.provider ? action.args.provider : caller.providerId;
  // While checkout is pending there is no conversation or target workspace
  // to look up. Only the owner can stop this exact, still unbound launch.
  const unboundLaunch =
    action.name === 'cancel_conversation' &&
    db
      .select({ id: watches.id })
      .from(watches)
      .where(
        and(
          eq(watches.id, action.args.operationId),
          eq(watches.callerId, callerId),
          eq(watches.targetId, action.args.conversationId),
          eq(watches.status, 'provisioning'),
          isNull(watches.targetWorkspaceId),
          isNotNull(watches.pendingLaunch)
        )
      )
      .get();
  if ('conversationId' in action.args && !unboundLaunch) {
    const target = conversationScope(db, action.args.conversationId, 'acp');
    if (!target || target.conversationId === callerId)
      throw new ActionError('Choose another available ACP conversation.');
    if (target.projectId !== caller.projectId) {
      const owned = db
        .select({ id: watches.id })
        .from(watches)
        .where(
          and(
            eq(watches.callerId, callerId),
            eq(watches.targetId, target.conversationId),
            eq(watches.targetProjectId, target.projectId),
            eq(watches.targetTaskId, target.taskId),
            eq(watches.targetWorkspaceId, target.workspaceId),
            eq(watches.targetHostRef, formatHostRef(target.hostRef))
          )
        )
        .get();
      if (!owned) throw new ActionError('Conversation unavailable.');
      projectId = target.projectId;
    }
    taskId = target.taskId;
    provider = target.providerId;
    if (
      action.name === 'cancel_conversation' &&
      coordinator.status(callerId, action.args.operationId).conversationId !== target.conversationId
    )
      throw new ActionError('Operation and conversation do not match.');
  }
  if (action.name === 'start_conversation' || (action.name === 'create_task' && action.args.prompt))
    orchestrationSupport(provider);
  const crossing = projectId !== caller.projectId;
  const destination = () =>
    destinations(db, caller.hostRef, context.canTarget).find((p) => p.projectId === projectId);
  const remoteProject = crossing ? destination() : undefined;
  if (crossing && !remoteProject)
    throw new ActionError('Destination is unavailable. Check list_projects.');
  if (crossing && !isolated && action.name === 'start_conversation' && !action.args.taskId)
    throw new ActionError('Choose a destination taskId or workspace new_worktree.');
  const task =
    remoteProject && isolated
      ? { ...remoteProject, taskId: undefined }
      : scopedTask(db, projectId, taskId);
  if (task.hostRef !== (remoteProject?.hostRef ?? formatHostRef(caller.hostRef)))
    throw new ActionError('Unexpected workspace host.');
  if (isolated) taskId = randomUUID();
  const baseRef =
    'baseRef' in action.args && action.args.baseRef ? action.args.baseRef : task.branch;
  const newBranch =
    'branch' in action.args && action.args.branch ? action.args.branch : 'task/' + taskId;
  if (isolated && !ref.safeParse(baseRef).success)
    throw new ActionError('Specify a valid baseRef for the new worktree.');
  const turn = await coordinator.actionTurn(
    callerId,
    remoteProject && { projectId, hostRef: task.hostRef }
  );
  const checkWorkspace = () => {
    check();
    const project = crossing ? destination() : undefined;
    if (
      crossing &&
      (!project ||
        project.hostRef !== task.hostRef ||
        project.workspaceId !== remoteProject?.workspaceId)
    )
      throw new ActionError('Destination changed during the action.');
    const live = task.taskId ? scopedTask(db, projectId, task.taskId) : project;
    if (
      !live ||
      live.hostRef !== task.hostRef ||
      live.workspaceId !== task.workspaceId ||
      live.workspacePath !== task.workspacePath
    )
      throw new ActionError('Workspace changed during the action.');
  };
  const taskAccess =
    isolated || action.name === 'rename_task'
      ? await coordinator.verifyTaskAction(turn)
      : undefined;
  const runScripts =
    isolated &&
    taskAccess?.fullAccess &&
    'runtimeMode' in action.args &&
    (action.args.runtimeMode === 'inherit' || action.args.runtimeMode === 'full-access') &&
    action.args.interactionMode !== 'plan';
  const host = parseHostRef(task.hostRef);
  if (
    isolated &&
    !runScripts &&
    host.type === 'remote' &&
    !context.supportsRestrictedWorktree?.(host.id)
  )
    throw new ActionError(
      'This workspace server cannot skip checkout hooks. Use an existing task or update the workspace server.'
    );
  checkWorkspace();
  const duplicate = existing();
  if (duplicate) return duplicate;
  db.insert(actions)
    .values({ callerId, clientRequestId, digest, taskId, state: 'reserved', createdAt: Date.now() })
    .run();
  let release: (() => void) | undefined;
  try {
    let operationId: string | undefined;
    let cancelled: boolean | undefined;
    const taskTitle = ('title' in action.args && action.args.title) || 'Conversation';
    const prepare = async (
      initial?: Parameters<CoordinatorSessions['create']>[0],
      stop?: AbortSignal
    ) => {
      if (!baseRef) throw new ActionError('Missing base branch.');
      const setupSignal = stop ? AbortSignal.any([signal, stop]) : signal;
      const guard = async (liveHost?: HostRef) => {
        setupSignal.throwIfAborted();
        if (liveHost && formatHostRef(liveHost) !== task.hostRef)
          throw new ActionError('Destination changed.');
        const live = await coordinator.verifyTaskAction(turn);
        if (runScripts && !live.fullAccess) throw new ActionError('Caller permissions changed.');
        setupSignal.throwIfAborted();
        checkWorkspace();
      };
      setupSignal.throwIfAborted();
      check();
      const created = await tasks.createTask(
        {
          id: taskId,
          projectId,
          taskConfig: {
            version: '1',
            name: taskTitle,
            ...(initial && {
              initialConversation: {
                id: initial.id,
                provider: initial.provider,
                type: 'acp' as const,
                title: initial.title ?? taskTitle,
                options: initial.options,
              },
            }),
          },
          workspaceConfig: {
            version: '2',
            workspace: { kind: 'new-worktree' },
            git: {
              kind: 'create-branch',
              branchName: newBranch,
              fromBranch: { type: 'local', branch: baseRef },
              pushBranch: false,
              ...(!runScripts && { untrusted: true as const }),
            },
          },
        },
        {
          guard,
          parentTaskId: action.name === 'create_task' || crossing ? undefined : caller.taskId,
        }
      );
      if (!created.success)
        throw new ActionError('Task creation failed. Check project and branch availability.');
      await guard();
      const ready = await tasks.provisionWorkspace(taskId, setupSignal);
      if (!ready.success || (ready.data.sshConnectionId ?? undefined) !== sshConnectionIdOf(host))
        throw new ActionError(
          'Task created but workspace setup failed. Inspect the task in Emdash.'
        );
      await guard();
    };
    if (action.name === 'create_task' && !action.args.prompt) {
      release = await coordinator.reserveTask(turn, taskId);
      await prepare();
    }
    switch (action.name) {
      case 'rename_task': {
        const result = await tasks.renameTask(projectId, taskId, action.args.title);
        if (!result.success) throw new ActionError('Task no longer available.');
        break;
      }
      case 'cancel_conversation':
        operationId = action.args.operationId;
        cancelled = await coordinator.cancel(turn, operationId, check);
        break;
      case 'send_message':
        operationId = (
          await coordinator.request(
            turn,
            {
              taskId,
              clientRequestId,
              provider,
              targetId: action.args.conversationId,
              placement: action.args.placement,
              text: action.args.message,
              notify: action.args.notifyOnComplete,
            },
            checkWorkspace
          )
        ).operationId;
        break;
      case 'create_task':
      case 'start_conversation': {
        const { prompt, title, model, effort, fastMode, runtimeMode, interactionMode } =
          action.args;
        if (prompt)
          operationId = (
            await coordinator.request(
              turn,
              {
                taskId,
                clientRequestId,
                provider,
                title,
                model,
                effort,
                fastMode,
                mode: runtimeMode,
                interactionMode,
                text: prompt,
                notify: action.name === 'start_conversation' && action.args.notifyOnComplete,
              },
              checkWorkspace,
              isolated ? prepare : undefined
            )
          ).operationId;
        break;
      }
    }
    const row = db
      .update(actions)
      .set({ state: 'completed', operationId, cancelled })
      .where(key)
      .returning()
      .get();
    return receipt(db, projectId, callerId, action, row);
  } catch (error) {
    db.update(actions).set({ state: 'failed' }).where(key).run();
    throw error;
  } finally {
    release?.();
  }
}
