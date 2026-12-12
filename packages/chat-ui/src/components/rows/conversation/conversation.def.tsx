import { useCommands } from '@components/contexts/CommandsContext';
import { defineUnit } from '@core/units';
import { formatElapsed } from '@emdash/core/runtimes/acp/api/client';
import { Show, createSignal } from 'solid-js';
import type { ChatConversation } from '@/model';
import * as css from './conversation.css';

const labels = {
  provisioning: 'Starting…',
  dispatching: 'Starting…',
  running: 'Running…',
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
  const label = () => labels[data().status];
  const [stopping, setStopping] = createSignal<string>();
  const stop = async () => {
    const operationId = data().operationId;
    setStopping(operationId);
    try {
      await commands().onStopConversation?.(operationId);
    } finally {
      if (stopping() === operationId) setStopping(undefined);
    }
  };
  return (
    <div class={css.row} data-conversation-row={data().conversationId}>
      <button
        class={css.open}
        type="button"
        disabled={!data().available}
        aria-label={`Open ${data().provider} conversation ${data().title}, ${label()}`}
        title={data().available ? data().title : 'Conversation unavailable'}
        onClick={() => commands().onOpenConversation?.(data().conversationId)}
      >
        <span aria-hidden="true" class={css.indicator} data-status={data().status}>
          {data().status === 'completed'
            ? '✓'
            : data().status === 'failed'
              ? '!'
              : data().finishedAt === null
                ? '●'
                : '–'}
        </span>
        <span>{data().provider}</span>
        <span aria-hidden="true">·</span>
        <span class={css.title}>{data().title}</span>
        <span aria-hidden="true">·</span>
        <span class={css.status}>
          {data().status === 'completed' && data().finishedAt !== null
            ? formatElapsed(Math.max(0, (data().finishedAt ?? 0) - data().createdAt))
            : label()}
        </span>
        <Show when={data().available}>
          <span aria-hidden="true">›</span>
        </Show>
      </button>
      <Show
        when={
          data().available &&
          ['running', 'queued', 'waiting'].includes(data().status) &&
          commands().onStopConversation
        }
      >
        <button
          type="button"
          class={css.stop}
          title="Stop"
          aria-label={'Stop ' + data().title}
          disabled={stopping() === data().operationId}
          onClick={() => void stop()}
        >
          <svg width="14" height="14" viewBox="0 0 14 14" aria-hidden="true">
            <rect x="2" y="2" width="10" height="10" rx="2" fill="currentColor" />
          </svg>
        </button>
      </Show>
    </div>
  );
}

export const conversationUnitDef = defineUnit<ChatConversation>({
  kind: 'conversation',
  margin: { top: 2, bottom: 2 },
  estimate: () => css.height,
  measure: () => css.height,
  Render: ConversationRow,
});
