import { randomUUID } from 'node:crypto';
import type { ExpectedIdle } from '@emdash/core/runtimes/acp/api/client';
import { and, eq, isNotNull, isNull, or } from 'drizzle-orm';
import type { AppDb } from '@core/services/app-db/node/db';
import {
  orchestrationRoots as roots,
  orchestrationWatches as watches,
  orchestrationDeliveries as deliveries,
  orchestrationInbox as inbox,
} from '@core/services/app-db/node/schema';
import { completionBatch } from './delivery';
import { localScope } from './local-scope';
import { checkMode, resolveMode, creationOptions, targetAllowed } from './permissions';
import {
  defaultLimits,
  requestDigest,
  requestSchema,
  type LocalSessions,
  type Turn,
  type OperationRequest,
  type Snapshot,
} from './policy';

type Watch = typeof watches.$inferSelect;
type Root = typeof roots.$inferSelect;
type Delivery = typeof deliveries.$inferSelect;
type Outcome = Exclude<Watch['status'], 'provisioning' | 'dispatching' | 'queued' | 'running'>;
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
  private readonly humans = new Map<string, string>();
  private readonly launching = new Set<string>();
  private timer?: ReturnType<typeof setTimeout>;
  private disposed = false;
  private reconciling?: Promise<void>;

  constructor(
    private readonly db: AppDb,
    private readonly sessions: LocalSessions,
    private readonly report: (error: unknown) => void,
    private readonly limits = defaultLimits,
    private readonly now = Date.now
  ) {}

  dispose() {
    this.disposed = true;
    clearTimeout(this.timer);
    this.humans.clear();
  }

  private scope(id: string, root?: Root, provider?: string) {
    const s = localScope(this.db, id, 'acp');
    if (
      !s ||
      (root &&
        (root.projectId !== s.projectId ||
          root.taskId !== s.taskId ||
          root.workspaceId !== s.workspaceId ||
          root.workspacePath !== s.workspacePath)) ||
      (provider && provider !== s.providerId)
    )
      throw new Error('Local conversation scope changed');
    return s;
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
        .returning({ promptId: watches.promptId, generation: watches.targetGeneration })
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
      if (this.humans.get(conversationId) !== promptId) throw new Error('Unverified prompt origin');
      rootId = promptId;
      this.db
        .insert(roots)
        .values({
          id: rootId,
          conversationId,
          generation,
          ...mode,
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
    this.scope(conversationId, root);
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

  async request(turn: Turn, input: OperationRequest) {
    const req = requestSchema.parse(input);
    const digest = requestDigest(req);
    const state = await this.foreground(turn);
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
        if (depth > this.limits.depth || root.launches >= this.limits.launches)
          throw new Error('Orchestration budget exhausted');
        if (req.targetId) {
          if (ancestors.has(req.targetId)) throw new Error('Conversation cycle');
          this.scope(req.targetId, root, req.provider);
        }
        const active = tx
          .select()
          .from(watches)
          .where(and(eq(watches.callerId, callerId), isNull(watches.finishedAt)))
          .all();
        if (active.length >= this.limits.concurrent) throw new Error('Concurrent operation limit');
        tx.update(roots)
          .set({ launches: root.launches + 1 })
          .where(eq(roots.id, root.id))
          .run();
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
            targetId: req.targetId ?? randomUUID(),
            promptId: randomUUID(),
            provider: req.provider,
            mode: requestedMode,
            notify: req.notify,
            status: 'provisioning',
            createdAt: this.now(),
          })
          .returning()
          .get();
        return { watch, existing: false };
      },
      { behavior: 'immediate' }
    );
    const { watch: w } = reserved;
    if (!reserved.existing) {
      this.launching.add(w.id);
      try {
        await this.launch(w, turn, req.text, !req.targetId, req.mode === 'inherit');
      } catch (error) {
        // The worker may have accepted the prompt while the acknowledgement
        // was in flight. Preserve the claim until the observer can reconcile it.
        const current = this.watch(w.id);
        if (current.status === 'provisioning') this.finish(current, 'unknown');
        throw error;
      } finally {
        this.launching.delete(w.id);
        this.schedule();
      }
    }
    return this.status(callerId, w.id);
  }

  private async launch(w: Watch, turn: Turn, text: string, create: boolean, inherit: boolean) {
    const authorize = async () => {
      const state = await this.foreground(turn);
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
    if (create) {
      await this.sessions.create({
        id: w.targetId,
        projectId: root.projectId,
        taskId: root.taskId,
        provider: w.provider,
        options: creationOptions(w),
      });
    }
    this.scope(w.targetId, root, w.provider);
    if (create) await this.sessions.start(w.targetId, authorize);
    const target = await this.sessions.snapshot(w.targetId);
    // Follow-ups require an existing idle activation. Never start a dormant
    // session with a hidden initial queue or rewrite the user's mode.
    if (
      !target ||
      target.blocked ||
      target.active ||
      target.queued.length ||
      !targetAllowed({ provider: w.provider, mode: target.mode }, w, inherit)
    ) {
      this.finish(w, 'failed');
      return;
    }
    const selection = { provider: w.provider, mode: target.mode };
    const confirm = checkMode(selection, root, { provider: w.callerProvider, mode: w.callerMode });
    const generation = target.generation;
    const guard = async () => {
      // A slow target lookup can outlast the caller's turn. Recheck the caller
      // last. The ACP worker independently guards target state on receipt.
      const live = await this.sessions.snapshot(w.targetId);
      await authorize();
      this.scope(w.targetId, root, w.provider);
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
    await guard();
    this.db
      .update(watches)
      .set({ targetGeneration: generation, mode: selection.mode, status: 'dispatching' })
      .where(eq(watches.id, w.id))
      .run();
    await this.submit(
      w.targetId,
      w.promptId,
      text,
      {
        generation,
        mode: selection.mode,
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
    await this.observe(this.watch(w.id));
  }

  // Claim on the receiving side before enqueue. A crash in the gap between
  // submission and receipt is reconciled from the exact ACP prompt, never retried.
  private async submit(
    conversationId: string,
    promptId: string,
    text: string,
    expectedIdle: ExpectedIdle,
    guard: () => Promise<void>
  ) {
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
    await this.sessions.send(conversationId, promptId, text, expectedIdle, guard);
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
  }

  private async observe(w: Watch) {
    if (w.finishedAt !== null) return;
    const root = this.root(w.rootId);
    if (!w.targetGeneration || root.deadline <= this.now()) return this.finish(w, 'unknown');
    this.scope(w.targetId, root, w.provider);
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

  async cancel(turn: Turn, id: string) {
    const w = this.watch(id);
    if (w.callerId !== turn.conversationId || w.finishedAt !== null || !w.targetGeneration)
      return false;
    const [state, target] = await Promise.all([
      this.foreground(turn),
      this.sessions.snapshot(w.targetId),
    ]);
    const { root } = this.authority(turn, state);
    if (
      root.id !== w.rootId ||
      this.watch(id).finishedAt !== null ||
      target?.generation !== w.targetGeneration
    )
      return false;
    this.scope(w.targetId, root, w.provider);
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
      }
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

  private async sweep() {
    for (const w of this.outstanding()) {
      if (this.disposed) return;
      if (w.finishedAt !== null || this.launching.has(w.id)) continue;
      try {
        await this.observe(w);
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
        if (!claimed || this.root(d.rootId).deadline <= this.now())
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
