import type { HostRef } from '@emdash/core/primitives/host/api';
import {
  acpModeKey,
  acpLaunchOption,
  acceptsProviderValue,
  matchesAcpSelection,
} from '@emdash/core/runtimes/acp/api/client';
import type { ConversationsRuntimeBroker } from '@core/features/conversations/api/runtime-adapter';
import { SelectionError, type CoordinatorSessions } from './policy';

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
    async configure(conversationId, selection, guard) {
      const { acp, conversations } = await client(conversationId);
      const options = async () =>
        (await acp.session.state({ conversationId }, 'config').snapshot()).data.options;
      const entries: Record<string, string | boolean> = {};
      // A model switch can replace the provider's effort and speed controls.
      for (const [category, value, field] of [
        ['model', selection.model, 'model'],
        ['thought_level', selection.effort, 'effort'],
        ['speed', selection.fastMode, 'Fast mode'],
      ] as const) {
        if (value === undefined) continue;
        const option = acpLaunchOption(await options(), category);
        if (!option || !acceptsProviderValue(option, value) || Object.hasOwn(entries, option.id))
          throw new SelectionError(
            `The provider does not offer the requested ${field}. No prompt was sent. Check emdash_capabilities.`
          );
        if (option.currentValue !== value) {
          await guard();
          const result = await acp.setOption({ conversationId, configId: option.id, value });
          if (!result.success || result.data.reapplyFailures.length)
            throw new SelectionError(`Could not apply the requested ${field}. No prompt was sent.`);
        }
        entries[option.id] = value;
      }
      if (!matchesAcpSelection(await options(), selection))
        throw new SelectionError(
          'The provider changed the requested selection. No prompt was sent.'
        );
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
        throw new SelectionError('Could not save the requested selection. No prompt was sent.');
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
