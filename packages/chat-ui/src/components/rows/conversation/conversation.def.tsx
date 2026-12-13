import { useCommands } from '@components/contexts/CommandsContext';
import { IconStop } from '@components/primitives/icons/IconStop';
import { SubagentRow } from '@components/rows/subagent-session/subagent-session.def';
import { defineUnit } from '@core/units';
import { Show, createSignal } from 'solid-js';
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
      <SubagentRow
        name={data().title}
        label={label()}
        provider={data().provider}
        icon={commands().subagentIcon?.(data().providerId)}
        working={data().finishedAt === null}
        tone={
          data().finishedAt === null
            ? 'running'
            : data().status === 'completed'
              ? 'done'
              : data().status === 'failed'
                ? 'failed'
                : 'stopped'
        }
        startedAt={data().createdAt}
        endedAt={data().finishedAt}
        disabled={!data().available}
        onOpen={() => {
          void commands().onOpenConversation?.(data().conversationId);
        }}
      />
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
          <IconStop />
        </button>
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
