import { useCommands } from '@components/contexts/CommandsContext';
import { defineUnit } from '@core/units';
import {
  formatElapsed,
  subagentPresentation,
  type TranscriptSubagent,
} from '@emdash/core/runtimes/acp/api/client';
import { clsx } from 'clsx';
import { createEffect, createSignal, onCleanup, Show } from 'solid-js';
import {
  avatar,
  avatarFallback,
  avatarIcon,
  chevron,
  meta,
  row,
  statusDotDone,
  statusDotFailed,
  statusDotRunning,
  statusDotStopped,
  SUBAGENT_SESSION_ROW_H,
  subtitle,
  text,
  title,
} from './subagent-session.css';
import { textShimmer } from '@styles/effects.css';

const STATUS_DOT = {
  running: statusDotRunning,
  done: statusDotDone,
  failed: statusDotFailed,
  stopped: statusDotStopped,
} as const;

export function SubagentRow(props: {
  sessionId?: string;
  name: string;
  provider?: string;
  description?: string;
  label: string;
  icon?: string;
  tone: keyof typeof STATUS_DOT;
  working: boolean;
  startedAt: number;
  endedAt?: number | null;
  replayed?: boolean;
  disabled?: boolean;
  onOpen: () => void;
}) {
  const [now, setNow] = createSignal(Date.now());
  createEffect(() => {
    if (!props.working) return;
    const timer = window.setInterval(() => setNow(Date.now()), 1000);
    onCleanup(() => window.clearInterval(timer));
  });
  const elapsed = () =>
    formatElapsed(
      Math.max(0, (props.working ? now() : (props.endedAt ?? now())) - props.startedAt)
    );
  return (
    <button
      type="button"
      class={row}
      data-subagent-session={props.sessionId}
      aria-label={`Open ${props.provider ?? 'subagent'} ${props.name}, ${props.label}`}
      disabled={props.disabled}
      onClick={props.onOpen}
    >
      <span class={avatar} aria-hidden="true">
        <Show
          when={props.icon}
          fallback={<span class={avatarFallback}>{props.name.slice(0, 1).toUpperCase()}</span>}
        >
          {(src) => <img class={avatarIcon} src={src()} alt="" draggable={false} />}
        </Show>
        <span data-agent-status={props.tone} class={STATUS_DOT[props.tone]} />
      </span>
      <span class={text}>
        <span class={clsx(title, props.working && textShimmer)} title={props.name}>
          {props.name}
        </span>
        <Show when={props.description}>
          {(description) => (
            <span class={subtitle} title={description()}>
              {description()}
            </span>
          )}
        </Show>
      </span>
      <span class={meta}>
        <span>{props.label}</span>
        {/* A replayed row's times are when it was replayed, not how long it ran. */}
        <Show when={!props.replayed}>
          <span>{elapsed()}</span>
        </Show>
        <span class={chevron} aria-hidden="true">
          ›
        </span>
      </span>
    </button>
  );
}

function SubagentSessionRow(props: { data: TranscriptSubagent }) {
  const commands = useCommands();
  const presentation = () => subagentPresentation(props.data);
  return (
    <SubagentRow
      sessionId={props.data.sessionId}
      name={props.data.title ?? 'Subagent'}
      description={props.data.description}
      label={presentation().label}
      icon={commands().subagentIcon?.()}
      working={presentation().working}
      tone={presentation().tone}
      startedAt={props.data.startedAt}
      endedAt={props.data.endedAt}
      replayed={props.data.replayed}
      onOpen={() =>
        commands().onOpenSubagent?.({
          sessionId: props.data.sessionId,
          title: props.data.title,
          itemId: props.data.id,
        })
      }
    />
  );
}

export const subagentSessionUnitDef = defineUnit<TranscriptSubagent, Record<string, never>>({
  kind: 'subagent-session',
  margin: { top: 4, bottom: 4 },
  vars: {},
  estimate: () => SUBAGENT_SESSION_ROW_H,
  measure: () => SUBAGENT_SESSION_ROW_H,
  Render: (props) => <SubagentSessionRow data={props.data} />,
});
