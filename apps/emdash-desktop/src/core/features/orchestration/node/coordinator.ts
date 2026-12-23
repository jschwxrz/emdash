import { randomUUID } from 'node:crypto';
import { formatHostRef, hostRefEquals, type HostRef } from '@emdash/core/primitives/host/api';
import type { AcpStartInputWire, ExpectedIdle } from '@emdash/core/runtimes/acp/api/client';
import { and, eq, isNotNull, isNull, or } from 'drizzle-orm';
import type { AppDb } from '@core/services/app-db/node/db';
import {
  orchestrationRoots as roots,
  orchestrationWatches as watches,
  orchestrationDeliveries as deliveries,
  orchestrationInbox as inbox,
} from '@core/services/app-db/node/schema';
import { activityChanges, resolveConversation } from './activity';
import { conversationScope } from './conversation-scope';
import { completionBatch } from './delivery';
import {
  checkMode,
  inheritedEdits,
  resolveMode,
  creationOptions,
  targetAllowed,
  needsTaskGrant,
} from './permissions';
import {
  defaultLimits,
  requestDigest,
  requestSchema,
  SelectionError,
  type LaunchSelection,
  type CoordinatorSessions,
  type Turn,
  type OperationRequest,
  type Snapshot,
} from './policy';
import { scopedTask } from './task-scope';

type Watch = typeof watches.$inferSelect;
type Root = typeof roots.$inferSelect;
type Delivery = typeof deliveries.$inferSelect;
type Outcome = Exclude<
  Watch['status'],
  'waiting' | 'provisioning' | 'dispatching' | 'queued' | 'running'
>;
const pending = and(eq(watches.notify, true), isNull(watches.deliveryId));

function sameTurn(state: Snapshot | null, turn: Turn) {
  return (
    state?.generation === turn.generation &&
    state.active?.promptId === turn.promptId &&
    state.active.turnId === turn.turnId
  );
}

// This is an in-process service. The renderer and MCP clients cannot assert
// turn identities, supply a root, choose a budget, or submit permission replies.
export class OrchestrationCoordinator {
  // Initial prompts share the desktop's queue until a direct submission supersedes it.
  private readonly humans = new Map<string, string | readonly string[]>();
  // One follow-up may wait behind the caller's own operation. Persist its
  // identity but never blindly replay a prompt after a desktop restart.
  private readonly waiting = new Map<
    string,
    { after: string; text: string; turn: Turn; check?: () => void }
  >();
  private readonly provisioning = new Map<
    string,
    { callerId: string; rootId: string; clientRequestId: string }
  >();
  private readonly launching = new Set<string>();
  private timer?: ReturnType<typeof setTimeout>;
  private disposed = false;
  private reconciling?: Promise<void>;

  constructor(
    private readonly db: AppDb,
    private readonly sessions: CoordinatorSessions,
    private readonly report: (error: unknown) => void,
    private readonly limits = defaultLimits,
    private readonly now = Date.now
  ) {}

  dispose() {
    this.disposed = true;
    clearTimeout(this.timer);
    this.humans.clear();
    this.waiting.clear();
    this.provisioning.clear();
  }

  assertHost(id: string, host: HostRef) {
    if (!hostRefEquals(this.scope(id).hostRef, host)) throw new Error('Conversation host changed');
  }

  private scope(id: string, root?: Root, provider?: string) {
    const s = conversationScope(this.db, id, 'acp');
    if (
      !s ||
      (root &&
        (root.hostRef !== formatHostRef(s.hostRef) ||
          root.projectId !== s.projectId ||
          root.taskId !== s.taskId ||
          root.workspaceId !== s.workspaceId ||
          root.workspacePath !== s.workspacePath)) ||
      (provider && provider !== s.providerId)
    )
      throw new Error('Conversation scope changed');
    return s;
  }

  private target(w: Watch, root: Root) {
    this.scope(
      w.targetId,
      w.targetTaskId
        ? {
            ...root,
            projectId: w.targetProjectId ?? root.projectId,
            hostRef: w.targetHostRef,
            taskId: w.targetTaskId,
            workspaceId: w.targetWorkspaceId ?? '',
            workspacePath: w.targetWorkspacePath ?? '',
          }
        : root,
      w.provider
    );
  }

  // The worker can materialize from either attach or start. Give both the
  // same IDs, independent of the prompt text and any provider replay.
  bindInitialPrompts(input: AcpStartInputWire): AcpStartInputWire {
    const { conversationId, initialQueue } = input;
    if (!initialQueue?.length) return input;
    const known = this.humans.get(conversationId);
    if (typeof known === 'string') return input;
    const ids = initialQueue.map((_, index) => known?.[index] ?? randomUUID());
    this.humans.set(conversationId, ids);
    return {
      ...input,
      initialQueue: initialQueue.map((prompt, index) => ({ ...prompt, promptId: ids[index] })),
    };
  }

  async approve(
    conversationId: string,
    confirm: () => Promise<boolean>,
    taskAction?: 'worktree' | 'rename',
    destination?: { projectId: string; hostRef: string }
  ) {
    const state = await this.sessions.snapshot(conversationId);
    if (!state?.active || state.blocked || state.queued.length || this.disposed)
      throw new Error('No trusted foreground turn');
    const turn = {
      conversationId,
      destination,
      generation: state.generation,
      promptId: state.active.promptId,
      turnId: state.active.turnId,
    };
    const human = this.humans.get(conversationId);
    const unbound =
      !human &&
      !this.db
        .select({ id: watches.id })
        .from(watches)
        .where(eq(watches.promptId, turn.promptId))
        .get() &&
      !this.db
        .select({ id: deliveries.id })
        .from(deliveries)
        .where(eq(deliveries.id, turn.promptId))
        .get();
    const requiresTaskGrant =
      taskAction &&
      needsTaskGrant(
        { provider: this.scope(conversationId).providerId, mode: state.mode },
        taskAction
      );
    if ((destination || unbound || requiresTaskGrant) && !(await confirm()))
      throw new Error('Action declined');
    const live = await this.foreground(turn);
    if (this.disposed || live.mode !== state.mode || this.humans.get(conversationId) !== human)
      throw new Error('Action superseded');
    if (unbound) this.humans.set(conversationId, turn.promptId);
    this.authority(turn, live);
    return turn;
  }

  async verify(turn: Turn) {
    const state = await this.foreground(turn);
    const { root, mode, parentId } = this.authority(turn, state);
    if (
      parentId ||
      state.mode === 'plan' ||
      state.mode.startsWith('plan:') ||
      root.mode === 'plan' ||
      root.mode.startsWith('plan:')
    )
      throw new Error('Task changes require a non-plan root turn');
    checkMode(mode, root);
  }

  // Worktree preparation is itself a side effect. Consume the root's
  // launch budget before calling the task service. Its first prompt shares
  // that reservation instead of consuming a second slot.
  async reserveTask(
    turn: Turn,
    taskId: string,
    clientRequestId: string,
    selection?: Pick<OperationRequest, 'provider' | 'interactionMode' | 'mode'>
  ) {
    const state = await this.foreground(turn);
    const { root, mode, parentId } = this.authority(turn, state);
    if (parentId || this.limits.depth < 1 || root.launches >= this.limits.launches)
      throw new Error('Orchestration budget exhausted');
    if (selection)
      resolveMode(
        {
          provider: selection.provider,
          mode: selection.mode ?? 'inherit',
          interactionMode: selection.interactionMode ?? 'inherit',
        },
        root,
        mode
      );
    const callerId = turn.conversationId;
    const active = this.db
      .select({ id: watches.id })
      .from(watches)
      .where(and(eq(watches.callerId, callerId), isNull(watches.finishedAt)))
      .all();
    if (active.length + this.pendingTasks(callerId) >= this.limits.concurrent)
      throw new Error('Concurrent operation limit');
    this.db
      .update(roots)
      .set({ launches: root.launches + 1 })
      .where(eq(roots.id, root.id))
      .run();
    this.provisioning.set(taskId, { callerId, rootId: root.id, clientRequestId });
    return () => this.provisioning.delete(taskId);
  }
  private pendingTasks(callerId: string) {
    return [...this.provisioning.values()].filter((r) => r.callerId === callerId).length;
  }

  private watch(id: string) {
    const row = this.db.select().from(watches).where(eq(watches.id, id)).get();
    if (!row) throw new Error('Operation not found');
    return row;
  }

  private root(id: string) {
    const row = this.db.select().from(roots).where(eq(roots.id, id)).get();
    if (!row) throw new Error('Missing orchestration root');
    return row;
  }

  private checkRoot(root: Root) {
    if (this.disposed || root.closed || root.deadline <= this.now())
      throw new Error('Inactive orchestration root');
    this.scope(root.conversationId, root, root.provider);
  }

  // Called on the human submission path *before* asynchronous route resolution.
  // A queued human prompt blocks the old turn but cannot acquire authority until
  // it is the foreground prompt. Never infer human origin from transcript text.
  humanInput(conversationId: string, promptId: string) {
    this.humans.set(conversationId, promptId);
    // Ordinary desktop chat has no orchestration history. Avoid a write
    // transaction on its submission path.
    if (
      !this.db
        .select({ id: watches.id })
        .from(watches)
        .where(or(eq(watches.callerId, conversationId), eq(watches.targetId, conversationId)))
        .get()
    )
      return;
    const remove = this.db.transaction((tx) => {
      tx.update(roots)
        .set({ closed: true })
        .where(and(eq(roots.conversationId, conversationId), eq(roots.closed, false)))
        .run();
      const incoming = tx
        .update(watches)
        .set({ status: 'superseded', finishedAt: this.now(), notify: false })
        .where(and(eq(watches.targetId, conversationId), isNull(watches.finishedAt)))
        .returning({
          promptId: watches.promptId,
          generation: watches.targetGeneration,
          callerId: watches.callerId,
        })
        .all();
      tx.update(watches)
        .set({ notify: false })
        .where(and(eq(watches.callerId, conversationId), pending))
        .run();
      const stale = tx
        .update(deliveries)
        .set({ status: 'suppressed' })
        .where(
          and(
            eq(deliveries.conversationId, conversationId),
            or(eq(deliveries.status, 'pending'), eq(deliveries.status, 'accepted'))
          )
        )
        .returning({ promptId: deliveries.id, generation: deliveries.generation })
        .all();
      return [...incoming, ...stale];
    });
    for (const row of remove) if ('callerId' in row) activityChanges(this.db).poke(row.callerId);
    if (remove.length)
      void this.sessions
        .snapshot(conversationId)
        .then(async (state) => {
          if (!state || this.disposed) return;
          for (const row of remove) {
            if (row.generation === state.generation && state.queued.includes(row.promptId)) {
              await this.sessions.dequeue(conversationId, row.promptId);
            }
          }
        })
        .catch(this.report);
  }

  async inspect(id: string) {
    const state = await this.sessions.snapshot(id);
    return {
      workState: !state
        ? 'inactive'
        : state.blocked
          ? 'blocked'
          : state.active
            ? 'working'
            : 'idle',
      queued: state?.queued.length ?? 0,
      pendingApproval: state?.pendingApproval ?? false,
    };
  }

  private async foreground(turn: Turn) {
    const state = await this.sessions.snapshot(turn.conversationId);
    if (!state || state.blocked || state.queued.length || !sameTurn(state, turn))
      throw new Error('No trusted foreground turn');
    return state;
  }

  private authority(turn: Turn, state: Snapshot) {
    const { conversationId, promptId, generation, turnId } = turn;
    const s = this.scope(conversationId);
    const mode = { provider: s.providerId, mode: state.mode };
    const source = this.db.select().from(watches).where(eq(watches.promptId, promptId)).get();
    const wake = this.db.select().from(deliveries).where(eq(deliveries.id, promptId)).get();
    let parentId: string | null = null;
    let rootId: string;
    if (source) {
      if (
        source.targetId !== conversationId ||
        source.targetGeneration !== generation ||
        source.targetTurnId !== turnId ||
        source.status !== 'running' ||
        source.mode !== mode.mode ||
        source.provider !== mode.provider
      )
        throw new Error('Stale child turn');
      parentId = source.id;
      rootId = source.rootId;
    } else if (wake) {
      const member = this.db.select().from(watches).where(eq(watches.deliveryId, wake.id)).get();
      if (
        !member ||
        wake.status !== 'accepted' ||
        wake.conversationId !== conversationId ||
        wake.generation !== generation ||
        member.callerMode !== mode.mode ||
        member.callerProvider !== mode.provider
      )
        throw new Error('Stale wake');
      parentId = member.parentId;
      rootId = wake.rootId;
    } else {
      const human = this.humans.get(conversationId);
      if (!(typeof human === 'string' ? human === promptId : human?.includes(promptId)))
        throw new Error('Unverified prompt origin');
      rootId = promptId;
      this.db
        .insert(roots)
        .values({
          id: rootId,
          conversationId,
          generation,
          ...mode,
          hostRef: formatHostRef(s.hostRef),
          projectId: s.projectId,
          taskId: s.taskId,
          workspaceId: s.workspaceId,
          workspacePath: s.workspacePath,
          deadline: this.now() + this.limits.lifetimeMs,
        })
        .onConflictDoNothing()
        .run();
    }
    const root = this.root(rootId);
    this.checkRoot(root);
    if (parentId) this.target(this.watch(parentId), root);
    else this.scope(conversationId, root);
    if (!parentId && (root.conversationId !== conversationId || root.generation !== generation))
      throw new Error('Stale root generation');
    const ancestors = new Set([conversationId, root.conversationId]);
    for (let id = parentId; id;) {
      const parent = this.watch(id);
      if (parent.rootId !== root.id || parent.status !== 'running')
        throw new Error('Inactive parent');
      ancestors.add(parent.callerId);
      id = parent.parentId;
    }
    return { root, mode, parentId, ancestors };
  }

  async request(turn: Turn, input: OperationRequest, check?: () => void) {
    const req = requestSchema.parse(input);
    if (req.targetId && (req.model || req.effort || req.fastMode !== undefined))
      throw new SelectionError('Launch options require a new conversation.');
    const digest = requestDigest(req);
    const state = await this.foreground(turn);
    check?.();
    const callerId = turn.conversationId;
    const reserved = this.db.transaction(
      (tx) => {
        const { root, mode, parentId, ancestors } = this.authority(turn, state);
        const old = tx
          .select()
          .from(watches)
          .where(
            and(eq(watches.callerId, callerId), eq(watches.clientRequestId, req.clientRequestId))
          )
          .get();
        if (old) {
          if (old.digest !== digest) throw new Error('Conflicting request key');
          return { watch: old, existing: true };
        }
        const requestedMode = resolveMode(req, root, mode);
        const depth = parentId ? this.watch(parentId).depth + 1 : 1;
        const claim = req.taskId ? this.provisioning.get(req.taskId) : undefined;
        const prepaid =
          claim?.rootId === root.id &&
          claim.callerId === callerId &&
          claim.clientRequestId === req.clientRequestId;
        if (depth > this.limits.depth || (!prepaid && root.launches >= this.limits.launches))
          throw new Error('Orchestration budget exhausted');
        const projectId = turn.destination?.projectId ?? root.projectId;
        const task = req.taskId ? scopedTask(this.db, projectId, req.taskId) : root;
        if (
          task.hostRef !== (turn.destination?.hostRef ?? root.hostRef) ||
          (turn.destination && (parentId || !req.taskId))
        )
          throw new Error('Task host changed');
        if (req.targetId) {
          if (ancestors.has(req.targetId)) throw new Error('Conversation cycle');
          this.scope(
            req.targetId,
            {
              ...root,
              hostRef: task.hostRef,
              projectId,
              taskId: task.taskId,
              workspaceId: task.workspaceId,
              workspacePath: task.workspacePath,
            },
            req.provider
          );
        }
        const active = tx
          .select()
          .from(watches)
          .where(and(eq(watches.callerId, callerId), isNull(watches.finishedAt)))
          .all();
        if (
          active.length + this.pendingTasks(callerId) - (prepaid ? 1 : 0) >=
          this.limits.concurrent
        )
          throw new Error('Concurrent operation limit');
        if (!prepaid)
          tx.update(roots)
            .set({ launches: root.launches + 1 })
            .where(eq(roots.id, root.id))
            .run();
        const predecessor = req.targetId
          ? active.find((row) => row.targetId === req.targetId && row.status !== 'waiting')
          : undefined;
        if (
          predecessor &&
          (req.placement !== 'queue' ||
            predecessor.rootId !== root.id ||
            !predecessor.targetGeneration ||
            predecessor.status !== 'running' ||
            active.some((row) => row.targetId === req.targetId && row.status === 'waiting'))
        )
          throw new Error('Target is busy');
        const watch = tx
          .insert(watches)
          .values({
            id: randomUUID(),
            rootId: root.id,
            parentId,
            clientRequestId: req.clientRequestId,
            digest,
            callerId,
            callerGeneration: turn.generation,
            callerPromptId: turn.promptId,
            callerTurnId: turn.turnId,
            callerProvider: mode.provider,
            callerMode: mode.mode,
            depth,
            targetProjectId: projectId,
            targetHostRef: task.hostRef,
            targetTaskId: task.taskId,
            targetWorkspaceId: task.workspaceId,
            targetWorkspacePath: task.workspacePath,
            targetId: req.targetId ?? randomUUID(),
            promptId: randomUUID(),
            provider: req.provider,
            mode: requestedMode,
            notify: req.notify,
            targetGeneration: predecessor?.targetGeneration,
            status: predecessor ? 'waiting' : 'provisioning',
            createdAt: this.now(),
          })
          .returning()
          .get();
        return { watch, existing: false, predecessor };
      },
      { behavior: 'immediate' }
    );
    const { watch: w } = reserved;
    if (!reserved.existing) activityChanges(this.db).poke(w.callerId);
    if (reserved.predecessor) {
      this.waiting.set(w.id, { after: reserved.predecessor.id, text: req.text, turn, check });
      this.schedule();
    } else if (!reserved.existing) {
      this.launching.add(w.id);
      try {
        await this.launch(
          w,
          turn,
          req.text,
          !req.targetId,
          req.mode === 'inherit',
          req.title,
          { model: req.model, effort: req.effort, fastMode: req.fastMode },
          check
        );
      } catch (error) {
        // The worker may have accepted the prompt while the acknowledgement
        // was in flight. Preserve the claim until the observer can reconcile it.
        const current = this.watch(w.id);
        if (current.status === 'provisioning') {
          if (error instanceof SelectionError) this.finish(current, 'failed', error.message);
          else this.finish(current, 'unknown');
        }
        throw error;
      } finally {
        this.launching.delete(w.id);
        this.schedule();
      }
    }
    return this.status(callerId, w.id);
  }

  private async launch(
    w: Watch,
    turn: Turn,
    text: string,
    create: boolean,
    inherit: boolean,
    title?: string,
    requested?: LaunchSelection,
    check?: () => void
  ) {
    const authorize = async () => {
      const state = await this.sessions.snapshot(turn.conversationId);
      check?.();
      if (
        !state ||
        state.blocked ||
        state.queued.length ||
        state.generation !== turn.generation ||
        (!sameTurn(state, turn) && (w.status !== 'waiting' || state.active))
      )
        throw new Error('Caller changed during dispatch');
      const { root, mode } = this.authority(turn, state);
      if (
        root.id !== w.rootId ||
        mode.mode !== w.callerMode ||
        mode.provider !== w.callerProvider ||
        this.watch(w.id).finishedAt !== null
      )
        throw new Error('Launch superseded');
      checkMode(w, root, mode);
    };
    const root = this.root(w.rootId);
    await authorize();
    const caller = { provider: w.callerProvider, mode: w.callerMode };
    const edits = inherit ? inheritedEdits(w.provider, root, caller) : undefined;
    if (create) {
      await this.sessions.create({
        id: w.targetId,
        projectId: w.targetProjectId ?? root.projectId,
        taskId: w.targetTaskId ?? root.taskId,
        title,
        provider: w.provider,
        options: edits?.options ?? creationOptions(w),
      });
    }
    this.target(w, root);
    if (create) {
      activityChanges(this.db).poke(w.callerId);
      await this.sessions.start(w.targetId, async () => {
        await authorize();
        this.target(w, root);
      });
    }
    const target = await this.sessions.snapshot(w.targetId);
    // Follow-ups require an existing idle activation. Never start a dormant
    // session with a hidden initial queue or rewrite the user's mode.
    if (
      !target ||
      (w.targetGeneration && target.generation !== w.targetGeneration) ||
      target.blocked ||
      target.active ||
      target.queued.length ||
      !targetAllowed({ provider: w.provider, mode: target.mode }, w, inherit)
    ) {
      this.finish(w, 'failed');
      return;
    }
    const selection = { provider: w.provider, mode: target.mode };
    const confirm = checkMode(selection, root, caller) && selection.mode !== edits?.mode;
    const generation = target.generation;
    const guard = async () => {
      // A slow target lookup can outlast the caller's turn. Recheck the caller
      // last. The ACP worker independently guards target state on receipt.
      const live = await this.sessions.snapshot(w.targetId);
      await authorize();
      this.target(w, root);
      if (
        !live ||
        live.generation !== generation ||
        live.mode !== selection.mode ||
        live.blocked ||
        live.active ||
        live.queued.length ||
        this.watch(w.id).finishedAt !== null
      )
        throw new Error('Target changed before dispatch');
    };
    if (create && (requested?.model || requested?.effort || requested?.fastMode !== undefined))
      await this.sessions.configure(w.targetId, requested, guard);
    await guard();
    if (this.watch(w.id).finishedAt !== null) throw new Error('Dispatch superseded');
    this.db
      .update(watches)
      .set({ targetGeneration: generation, mode: selection.mode, status: 'dispatching' })
      .where(eq(watches.id, w.id))
      .run();
    activityChanges(this.db).poke(w.targetId);
    await this.submit(
      w.targetId,
      w.promptId,
      text,
      {
        generation,
        mode: selection.mode,
        ...requested,
        providerId: w.provider,
        ...(confirm ? { confirmUntil: root.deadline } : {}),
      },
      guard
    );
    this.db
      .update(watches)
      .set({ status: 'queued' })
      .where(and(eq(watches.id, w.id), isNull(watches.finishedAt)))
      .run();
    activityChanges(this.db).poke(w.callerId);
    await this.observe(this.watch(w.id));
  }

  // Claim on the receiving side before enqueue. A crash in the gap between
  // submission and receipt is reconciled from the exact ACP prompt, never retried.
  private async submit(
    conversationId: string,
    promptId: string,
    text: string,
    expectedIdle: ExpectedIdle,
    guard: () => Promise<void>,
    delivery = false
  ) {
    const claim = async () => {
      await guard();
      const claimed = this.db
        .insert(inbox)
        .values({
          conversationId,
          generation: expectedIdle.generation,
          promptId,
          claimedAt: this.now(),
        })
        .onConflictDoNothing()
        .run();
      if (!claimed.changes) throw new Error('Prompt already claimed');
    };
    // Route resolution can fail before the final guard while a host reconnects.
    // Only claim once the route exists, immediately before dispatch.
    await this.sessions.send(conversationId, promptId, text, expectedIdle, claim, delivery);
    this.accept(promptId);
  }
  private accept(id: string) {
    this.db
      .update(inbox)
      .set({ acceptedAt: this.now() })
      .where(and(eq(inbox.promptId, id), isNull(inbox.acceptedAt)))
      .run();
  }

  private finish(
    w: Watch,
    status: Outcome,
    result: string | null = null,
    transcriptTurnId = w.transcriptTurnId
  ) {
    // A terminal notifying watch without a delivery id is the durable outbox.
    this.db
      .update(watches)
      .set({ status, result, transcriptTurnId, finishedAt: this.now() })
      .where(and(eq(watches.id, w.id), isNull(watches.finishedAt)))
      .run();
    activityChanges(this.db).poke(w.callerId);
  }

  private async observe(w: Watch) {
    if (w.finishedAt !== null) return;
    const root = this.root(w.rootId);
    if (!w.targetGeneration || root.deadline <= this.now()) return this.finish(w, 'unknown');
    this.target(w, root);
    const state = await this.sessions.snapshot(w.targetId);
    if (!state || state.generation !== w.targetGeneration) return this.finish(w, 'unknown');
    if (state.active?.promptId === w.promptId) {
      if (
        (w.targetTurnId && state.active.turnId !== w.targetTurnId) ||
        (w.transcriptTurnId && state.active.transcriptTurnId !== w.transcriptTurnId)
      )
        return this.finish(w, 'unknown');
      if (w.status === 'running') return;
      this.accept(w.promptId);
      this.db
        .update(watches)
        .set({
          status: 'running',
          targetTurnId: state.active.turnId,
          transcriptTurnId: state.active.transcriptTurnId,
        })
        .where(and(eq(watches.id, w.id), isNull(watches.finishedAt)))
        .run();
      activityChanges(this.db).poke(w.callerId);
      return;
    }
    if (!w.targetTurnId && state.queued.includes(w.promptId)) {
      if (w.status === 'queued') return;
      this.accept(w.promptId);
      this.db
        .update(watches)
        .set({ status: 'queued' })
        .where(and(eq(watches.id, w.id), isNull(watches.finishedAt)))
        .run();
      activityChanges(this.db).poke(w.callerId);
      return;
    }
    const result = await this.sessions.completion(w.targetId, w.targetGeneration, w.promptId);
    if (!result || (w.transcriptTurnId && result.turnId !== w.transcriptTurnId))
      return this.finish(w, 'unknown');
    this.accept(w.promptId);
    this.finish(w, result.status, result.text, result.turnId);
  }

  status(callerId: string, id: string) {
    const w = this.watch(id);
    if (w.callerId !== callerId) throw new Error('Operation not found');
    this.scope(callerId, this.root(w.rootId), w.callerProvider);
    const receipt = this.db.select().from(inbox).where(eq(inbox.promptId, w.promptId)).get();
    const delivery = w.deliveryId
      ? this.db
          .select({ status: deliveries.status })
          .from(deliveries)
          .where(eq(deliveries.id, w.deliveryId))
          .get()
      : undefined;
    return {
      delivery: delivery?.status ?? (w.notify && w.finishedAt !== null ? 'pending' : null),
      operationId: w.id,
      conversationId: w.targetId,
      promptId: w.promptId,
      status: w.status,
      acceptedAt: receipt?.acceptedAt ?? null,
      finishedAt: w.finishedAt,
    };
  }

  read(callerId: string, promptId: string) {
    const w = this.db
      .select()
      .from(watches)
      .where(and(eq(watches.callerId, callerId), eq(watches.promptId, promptId)))
      .get();
    if (!w) throw new Error('Operation not found');
    const status = this.status(callerId, w.id);
    return {
      ...status,
      result: w.result,
      asOf: w.finishedAt,
      coverage: w.result === null ? 'unavailable' : 'complete',
      nextCursor: null,
    };
  }

  async cancel(turn: Turn, id: string, check?: () => void) {
    const w = this.watch(id);
    if (w.callerId !== turn.conversationId || w.finishedAt !== null || !w.targetGeneration)
      return false;
    const [state, target] = await Promise.all([
      this.foreground(turn),
      this.sessions.snapshot(w.targetId),
    ]);
    check?.();
    const { root } = this.authority(turn, state);
    if (
      root.id !== w.rootId ||
      this.watch(id).finishedAt !== null ||
      target?.generation !== w.targetGeneration
    )
      return false;
    return this.stopOperation(w, root, target);
  }

  // The parent may have finished talking while its child is still working.
  // The desktop can stop that operation without manufacturing a new caller turn.
  async stopFromChat(callerId: string, id: string) {
    const w = this.watch(id);
    if (this.disposed || w.callerId !== callerId || w.finishedAt !== null || !w.targetGeneration)
      return false;
    const target = await this.sessions.snapshot(w.targetId);
    if (
      this.disposed ||
      target?.generation !== w.targetGeneration ||
      !resolveConversation(this.db, callerId, w.targetId)
    )
      return false;
    return this.stopOperation(w, this.root(w.rootId), target);
  }

  private async stopOperation(w: Watch, root: Root, target: Snapshot) {
    const id = w.id;
    if (this.watch(id).finishedAt !== null || !w.targetGeneration) return false;
    this.target(w, root);
    if (w.status === 'waiting' && this.watch(id).status === 'waiting') {
      this.waiting.delete(w.id);
      this.finish(w, 'cancelled');
      return true;
    }
    if (target.queued.includes(w.promptId)) {
      await this.sessions.dequeue(w.targetId, w.promptId);
      this.finish(w, 'cancelled');
      return true;
    }
    if (
      !w.targetTurnId ||
      target.active?.promptId !== w.promptId ||
      target.active.turnId !== w.targetTurnId
    )
      return false;
    await this.sessions.cancel(w.targetId, w.targetTurnId, w.targetGeneration);
    return true;
  }

  private batch(first: Watch) {
    return this.db.transaction(
      (tx) => {
        const root = this.root(first.rootId);
        const group = and(
          pending,
          eq(watches.rootId, root.id),
          eq(watches.callerId, first.callerId),
          eq(watches.callerGeneration, first.callerGeneration),
          eq(watches.callerPromptId, first.callerPromptId),
          eq(watches.callerMode, first.callerMode),
          isNotNull(watches.finishedAt)
        );
        const members = tx
          .select()
          .from(watches)
          .where(group)
          .orderBy(watches.createdAt, watches.id)
          .all();
        if (!members.length) return;
        if (root.closed || root.deadline <= this.now() || root.wakes >= this.limits.wakes) {
          tx.update(watches).set({ notify: false }).where(group).run();
          return;
        }
        const delivery = tx
          .insert(deliveries)
          .values({
            id: randomUUID(),
            rootId: root.id,
            conversationId: first.callerId,
            generation: first.callerGeneration,
            callerPromptId: first.callerPromptId,
            status: 'pending',
            body: completionBatch(members),
            createdAt: this.now(),
          })
          .returning()
          .get();
        tx.update(roots)
          .set({ wakes: root.wakes + 1 })
          .where(eq(roots.id, root.id))
          .run();
        tx.update(watches).set({ deliveryId: delivery.id }).where(group).run();
      },
      { behavior: 'immediate' }
    );
  }

  private settleDelivery(d: Delivery, status: Delivery['status']) {
    this.db
      .update(deliveries)
      .set({ status })
      .where(and(eq(deliveries.id, d.id), eq(deliveries.status, 'pending')))
      .run();
    if (status === 'accepted') activityChanges(this.db).poke(d.conversationId);
  }

  private async deliver(d: Delivery) {
    const receipt = this.db.select().from(inbox).where(eq(inbox.promptId, d.id)).get();
    if (receipt) {
      if (receipt.acceptedAt === null) {
        const state = await this.sessions.snapshot(d.conversationId);
        if (
          state?.generation !== d.generation ||
          !(
            state.active?.promptId === d.id ||
            state.queued.includes(d.id) ||
            (await this.sessions.completion(d.conversationId, d.generation, d.id))
          )
        ) {
          return this.settleDelivery(d, 'unknown');
        }
        this.accept(d.id);
      }
      return this.settleDelivery(d, 'accepted');
    }
    const member = this.db.select().from(watches).where(eq(watches.deliveryId, d.id)).get();
    if (!member) return this.settleDelivery(d, 'unknown');
    const ready = async () => {
      const state = await this.sessions.snapshot(d.conversationId);
      const root = this.root(d.rootId);
      this.checkRoot(root);
      this.scope(d.conversationId, root, member.callerProvider);
      checkMode({ provider: member.callerProvider, mode: member.callerMode }, root);
      if (
        !state ||
        state.generation !== d.generation ||
        state.mode !== member.callerMode ||
        !this.db
          .select()
          .from(deliveries)
          .where(and(eq(deliveries.id, d.id), eq(deliveries.status, 'pending')))
          .get()
      ) {
        this.settleDelivery(d, 'unknown');
        throw new Error('Wake superseded');
      }
      return !state.active && !state.blocked && state.queued.length === 0;
    };
    if (!(await ready())) return;
    const root = this.root(d.rootId);
    const confirm = checkMode({ provider: member.callerProvider, mode: member.callerMode }, root);
    await this.submit(
      d.conversationId,
      d.id,
      d.body,
      {
        generation: d.generation,
        mode: member.callerMode,
        providerId: member.callerProvider,
        ...(confirm ? { confirmUntil: root.deadline } : {}),
      },
      async () => {
        if (!(await ready())) throw new Error('Caller no longer idle');
      },
      true
    );
    this.settleDelivery(d, 'accepted');
  }

  private outstanding() {
    return this.db
      .select()
      .from(watches)
      .where(or(isNull(watches.finishedAt), pending))
      .all();
  }
  private undelivered() {
    return this.db.select().from(deliveries).where(eq(deliveries.status, 'pending')).all();
  }

  private async dispatchWaiting(w: Watch) {
    const queued = this.waiting.get(w.id);
    if (w.finishedAt !== null || !queued || this.root(w.rootId).deadline <= this.now()) {
      this.waiting.delete(w.id);
      if (w.finishedAt === null) this.finish(w, 'unknown');
      return;
    }
    const previous = this.watch(queued.after);
    if (previous.finishedAt === null) return;
    this.waiting.delete(w.id);
    if (previous.status !== 'completed') return this.finish(w, 'superseded');
    try {
      await this.launch(
        w,
        queued.turn,
        queued.text,
        false,
        true,
        undefined,
        undefined,
        queued.check
      );
    } catch (error) {
      if (this.watch(w.id).status === 'waiting') this.finish(w, 'failed');
      throw error;
    }
  }

  private async sweep() {
    for (const id of this.waiting.keys()) {
      if (this.watch(id).finishedAt !== null) this.waiting.delete(id);
    }
    for (const w of this.outstanding()) {
      if (this.disposed) return;
      if (w.finishedAt !== null || this.launching.has(w.id)) continue;
      try {
        if (w.status === 'waiting') await this.dispatchWaiting(w);
        else await this.observe(w);
      } catch (error) {
        this.report(error);
        if (this.now() >= this.root(w.rootId).deadline) this.finish(w, 'unknown');
      }
    }
    for (const w of this.outstanding()) {
      if (this.disposed) return;
      if (w.finishedAt === null) continue;
      const root = this.root(w.rootId);
      if (!root.closed && root.deadline > this.now()) {
        try {
          this.scope(w.callerId, root, w.callerProvider);
          const caller = await this.sessions.snapshot(w.callerId);
          if (caller && (caller.active || caller.blocked || caller.queued.length)) continue;
          if (!caller || caller.generation !== w.callerGeneration || caller.mode !== w.callerMode) {
            this.db.update(watches).set({ notify: false }).where(eq(watches.id, w.id)).run();
            continue;
          }
        } catch (error) {
          this.report(error);
          continue;
        }
      }
      this.batch(w);
      activityChanges(this.db).poke(w.callerId);
    }
    for (const d of this.undelivered()) {
      if (this.disposed) return;
      try {
        await this.deliver(d);
      } catch (error) {
        this.report(error);
        // With an inbox claim, the next sweep must check for acceptance
        // before declaring the outcome unknown. It will never send again.
        const claimed = this.db.select().from(inbox).where(eq(inbox.promptId, d.id)).get();
        const root = this.root(d.rootId);
        if ((!claimed && root.hostRef === 'local:local') || root.deadline <= this.now())
          this.settleDelivery(d, 'unknown');
      }
    }
  }

  reconcile() {
    this.reconciling ??= this.sweep().finally(() => {
      this.reconciling = undefined;
      this.schedule();
    });
    return this.reconciling;
  }

  // No idle polling. Startup and the first accepted request start reconciliation.
  private schedule() {
    if (this.disposed || this.timer || (!this.outstanding().length && !this.undelivered().length))
      return;
    this.timer = setTimeout(() => {
      this.timer = undefined;
      void this.reconcile().catch(this.report);
    }, 1000);
    this.timer.unref();
  }
}
