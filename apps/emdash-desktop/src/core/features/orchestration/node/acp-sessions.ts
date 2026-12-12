import { LOCAL_HOST_REF } from '@emdash/core/primitives/host/api';
import { acpModeKey } from '@emdash/core/runtimes/acp/api/client';
import type { ConversationsRuntimeBroker } from '@core/features/conversations/api/runtime-adapter';
import type { LocalSessions } from './policy';

export function localAcpSessions(
  runtimes: ConversationsRuntimeBroker,
  commands: Pick<LocalSessions, 'create' | 'start' | 'send'>
): LocalSessions {
  async function local() {
    const runtime = await runtimes.client(LOCAL_HOST_REF);
    if (!runtime.success) throw new Error('Local runtime unavailable');
    return runtime.data.acp;
  }
  return {
    ...commands,
    async snapshot(conversationId) {
      const acp = await local();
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
      const acp = await local();
      let before: number | undefined;
      for (let page = 0; page < 4; page++) {
        const history = await acp.loadHistory({ conversationId, before, limit: 64 });
        if (
          !history.success ||
          history.data.kind !== 'available' ||
          history.data.position.generation !== generation
        )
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
      const result = await (await local()).deleteQueuedPrompt({ conversationId, id });
      if (!result.success) throw new Error('Queued prompt no longer available');
    },
    async cancel(conversationId, expectedTurnId, expectedGeneration) {
      const result = await (
        await local()
      ).cancelTurn({ conversationId, expectedTurnId, expectedGeneration });
      if (!result.success) throw new Error('Turn no longer available');
    },
  };
}
