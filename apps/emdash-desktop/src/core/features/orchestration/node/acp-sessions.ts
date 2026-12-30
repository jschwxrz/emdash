import type { HostRef } from '@emdash/core/primitives/host/api';
import {
  acpModeKey,
  AcpSelectionError,
  applyAcpLaunchSelection,
  sessionStateSchema,
  type SessionState,
} from '@emdash/core/runtimes/acp/api/client';
import { ReplicaState } from '@emdash/wire/live';
import type { ConversationsRuntimeBroker } from '@core/features/conversations/api/runtime-adapter';
import type { CoordinatorSessions } from './policy';

export function acpSessions(
  runtimes: ConversationsRuntimeBroker,
  commands: Pick<CoordinatorSessions, 'create' | 'start' | 'send'>,
  resolveHost: (conversationId: string) => HostRef
): CoordinatorSessions {
  async function client(id: string) {
    const runtime = await runtimes.client(resolveHost(id));
    // An unreachable runtime is not an absent session. Leave its watch pending.
    if (!runtime.success) throw new Error('Conversation host unavailable');
    return runtime.data;
  }
  return {
    ...commands,
    async subscribe(conversationId, changed, signal) {
      const { acp } = await client(conversationId);
      if (signal.aborted) return;
      let previous: string | undefined;
      const replica = new ReplicaState<SessionState | undefined>(
        acp.session.state({ conversationId }, 'state'),
        {
          schema: sessionStateSchema.optional(),
          onChange(value) {
            if (!value || signal.aborted) return;
            // Reconcile on the initial snapshot and lifecycle changes only.
            // Streaming deltas do not affect ownership or completion.
            const key = JSON.stringify([
              value.lifecycle,
              value.activeTurnId,
              value.transcript?.generation,
              value.transcript?.historyRevision,
              value.pendingPermissions[0]?.requestId,
              value.queuedPrompts.map((p) => p.id),
              value.isGenerating,
              value.canSubmit,
              value.suspended,
              value.agentTurnActive,
              value.backgroundAgentCount,
              value.returnedPrompts?.length,
            ]);
            if (key === previous) return;
            previous = key;
            changed();
          },
        }
      );
      signal.addEventListener('abort', () => void replica.dispose().catch(() => {}), {
        once: true,
      });
      await replica.ready;
    },
    async commitLaunch(conversationId, { promptId }, expectedIdle, claim) {
      const { acp } = await client(conversationId);
      await claim();
      const result = await acp.commitLaunch(
        { conversationId, promptId, expectedIdle },
        { timeoutMs: 0 }
      );
      if (!result.success) {
        if (result.error.type === 'invalid_state')
          throw new AcpSelectionError('The launch changed before dispatch. No prompt was sent.');
        throw new Error('Could not confirm initial prompt acceptance.');
      }
    },
    // Older workspace servers omit the prepared receipt. Keep their guarded
    // configuration path until they can negotiate the new startup behavior.
    async configure(conversationId, selection, guard, prepared) {
      const { acp, conversations } = await client(conversationId);
      const options = async () =>
        (await acp.session.state({ conversationId }, 'config').snapshot()).data.options;
      const entries =
        prepared?.entries ??
        (await applyAcpLaunchSelection(selection, options, async (configId, value) => {
          await guard();
          const result = await acp.setOption({ conversationId, configId, value });
          return result.success && result.data.reapplyFailures.length === 0;
        }));
      if (!Object.keys(entries).length) return;
      await guard();
      // Only the new conversation owns these choices. Do not write user defaults
      // or replace a selection made in the UI while the provider was starting.
      const saved = await conversations.patchConfig({
        conversationId,
        patch: {},
        mapPatch: {
          field: 'options',
          entries,
          expected: Object.fromEntries(Object.keys(entries).map((id) => [id, undefined])),
        },
      });
      if (!saved.success || saved.data.skippedKeys.length)
        throw new AcpSelectionError('Could not save the requested selection. No prompt was sent.');
    },
    async snapshot(conversationId) {
      const { acp } = await client(conversationId);
      const [{ data: state }, { data: config }] = await Promise.all([
        acp.session.state({ conversationId }, 'state').snapshot(),
        acp.session.state({ conversationId }, 'config').snapshot(),
      ]);
      if (!state.transcript) return null;
      const active = state.transcript.activeTurn;
      const message = active?.items.find((i) => i.kind === 'message' && i.role === 'user');

      const promptId = message?.kind === 'message' ? message.promptId : undefined;
      const bound =
        state.activeTurnId && promptId && active
          ? { turnId: state.activeTurnId, promptId, transcriptTurnId: active.id }
          : null;
      return {
        generation: state.transcript.generation,
        mode: acpModeKey(config.options),
        active: bound,
        queued: state.queuedPrompts.map((p) => p.id),
        pendingApproval: state.pendingPermissions.length > 0,
        approvalTitle: state.pendingPermissions[0]?.toolCall.title,
        blocked: !!(
          state.suspended ||
          state.agentTurnActive ||
          state.pendingPermissions.length ||
          state.backgroundAgentCount ||
          state.returnedPrompts?.length ||
          (bound
            ? state.lifecycle !== 'working'
            : state.lifecycle !== 'ready' ||
              state.isGenerating ||
              active ||
              state.activeTurnId ||
              !state.canSubmit)
        ),
      };
    },
    async completion(conversationId, generation, promptId) {
      const { acp } = await client(conversationId);
      let before: number | undefined;
      for (let page = 0; page < 4; page++) {
        const history = await acp.loadHistory({ conversationId, before, limit: 64 });
        if (!history.success) throw new Error('Conversation history temporarily unavailable');
        if (history.data.kind !== 'available' || history.data.position.generation !== generation)
          return null;
        const turn = history.data.turns.find((t) =>
          t.items.some((i) => i.kind === 'message' && i.role === 'user' && i.promptId === promptId)
        );
        if (turn) {
          const outcome = turn.outcome?.kind;
          return {
            turnId: turn.id,
            status:
              outcome === 'done'
                ? 'completed'
                : outcome === 'cancelled'
                  ? 'cancelled'
                  : outcome === 'error'
                    ? 'failed'
                    : 'unknown',
            text: turn.items
              .flatMap((i) => (i.kind === 'message' && i.role === 'assistant' ? [i.text] : []))
              .join('\n'),
          };
        }
        if (history.data.nextCursor == null) return null;
        before = history.data.nextCursor;
      }
      return null;
    },
    async dequeue(conversationId, id) {
      const result = await (
        await client(conversationId)
      ).acp.deleteQueuedPrompt({ conversationId, id });
      if (!result.success) throw new Error('Queued prompt no longer available');
    },
    async cancel(conversationId, expectedTurnId, expectedGeneration) {
      const result = await (
        await client(conversationId)
      ).acp.cancelTurn({ conversationId, expectedTurnId, expectedGeneration });
      if (!result.success) throw new Error('Turn no longer available');
    },
  };
}
