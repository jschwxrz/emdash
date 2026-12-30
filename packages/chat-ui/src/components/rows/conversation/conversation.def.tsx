import { useCommands } from '@components/contexts/CommandsContext';
import { IconStop } from '@components/primitives/icons/IconStop';
import { SubagentRow } from '@components/rows/subagent-session/subagent-session.def';
import { defineUnit } from '@core/units';
import { Show, createMemo, createSignal } from 'solid-js';
import type { ChatConversation } from '@/model';
import * as css from './conversation.css';
import { SUBAGENT_SESSION_ROW_H } from '@components/rows/subagent-session/subagent-session.css';

const labels = {
  provisioning: 'Starting…',
  dispatching: 'Starting…',
  running: 'Running',
  queued: 'Queued',
  waiting: 'Queued',
  completed: 'Completed',
  cancelled: 'Stopped',
  failed: 'Failed',
  unknown: 'Status unknown',
  superseded: 'Taken over',
};

function ConversationRow(props: { data: ChatConversation }) {
  const commands = useCommands();
  const data = () => props.data;
  const presentation = createMemo(() => {
    const row = data();
    const stopped = (label: string) => ({ label, tone: 'stopped' as const });
    if (row.status === 'failed') return { label: labels.failed, tone: 'failed' as const };
    if (row.status === 'cancelled') return stopped(labels.cancelled);
    if (row.preparing) return { label: 'Preparing…', tone: 'running' as const };
    if (!row.available && row.status !== 'provisioning') return stopped('Unavailable');
    if (row.interrupted) return stopped('Connection interrupted');
    if (row.approval) return stopped('Needs approval');
    if (row.deliveryUnknown) return stopped('Delivery uncertain');
    if (row.finishedAt === null) return { label: labels[row.status], tone: 'running' as const };
    if (row.status === 'completed') return { label: labels.completed, tone: 'done' as const };
    return stopped(labels[row.status]);
  });
  const description = () => {
    const { task, approval, provider } = data();
    if (approval) return [provider, task?.name, task?.branch, approval].filter(Boolean).join(' · ');
    if (task?.worktree) return ['Worktree', task.name, task.branch].filter(Boolean).join(' · ');
    return undefined;
  };
  const [pinning, setPinning] = createSignal(false);
  const pin = async () => {
    const { task, conversationId } = data();
    if (!task?.worktree || pinning()) return;
    setPinning(true);
    try {
      await commands().onPinConversationTask?.(conversationId, task.id, !task.pinned);
    } finally {
      setPinning(false);
    }
  };
  const [stopping, setStopping] = createSignal<string>();
  const stoppable = () =>
    (data().available || data().status === 'provisioning') &&
    !data().interrupted &&
    ['provisioning', 'dispatching', 'running', 'queued', 'waiting'].includes(data().status) &&
    commands().onStopConversation &&
    data().operationId;
  const stop = async (operationId: string) => {
    if (operationId !== stoppable() || stopping() === operationId) return;
    setStopping(operationId);
    try {
      await commands().onStopConversation?.(operationId);
    } finally {
      if (stopping() === operationId) setStopping(undefined);
    }
  };
  return (
    <div class={css.row} data-conversation-row={data().conversationId}>
      <SubagentRow
        name={data().title}
        description={description()}
        label={presentation().label}
        provider={data().provider}
        icon={commands().subagentIcon?.(data().providerId)}
        working={presentation().tone === 'running'}
        tone={presentation().tone}
        startedAt={data().createdAt}
        endedAt={data().finishedAt}
        disabled={!data().available}
        onOpen={() => {
          void commands().onOpenConversation?.(data().conversationId);
        }}
      />
      <Show when={data().available && data().task?.worktree && commands().onPinConversationTask}>
        <button
          type="button"
          class={css.pin}
          aria-pressed={data().task?.pinned}
          aria-label={'Pin task ' + data().task?.name}
          title={data().task?.pinned ? 'Unpin task' : 'Pin task in sidebar'}
          disabled={pinning()}
          onClick={() => void pin()}
        >
          <svg
            width="15"
            height="15"
            viewBox="0 0 24 24"
            fill={data().task?.pinned ? 'currentColor' : 'none'}
            stroke="currentColor"
            stroke-width="1.7"
            stroke-linejoin="round"
            stroke-linecap="round"
            aria-hidden="true"
          >
            <path d="M8 3h8l-1 8 3 3v2H6v-2l3-3zM12 16v6" />
          </svg>
        </button>
      </Show>
      <Show keyed when={stoppable()}>
        {(operationId) => (
          <button
            type="button"
            class={css.stop}
            title="Stop"
            aria-label={'Stop ' + data().title}
            disabled={stopping() === operationId}
            onClick={() => void stop(operationId)}
          >
            <IconStop />
          </button>
        )}
      </Show>
    </div>
  );
}

export const conversationUnitDef = defineUnit<ChatConversation>({
  kind: 'conversation',
  margin: { top: 4, bottom: 4 },
  estimate: () => SUBAGENT_SESSION_ROW_H,
  measure: () => SUBAGENT_SESSION_ROW_H,
  Render: ConversationRow,
});
