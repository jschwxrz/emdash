import { ROW_H } from '@components/engine/row-metrics';
import { defineUnit } from '@core/units';
import { createEffect, createSignal, onCleanup } from 'solid-js';
import { formatTurnDuration } from '@/lib/format';
import type { WorkingItem } from '@/model';
import { vars } from '@styles/theme.css';

export const workingUnitDef = defineUnit<WorkingItem, { rowH: number }>({
  kind: 'working',
  margin: { top: 2, bottom: 2 },
  vars: { rowH: ROW_H },

  measure(_data, _ctx, vars_) {
    return vars_.rowH;
  },

  Render(props) {
    const [elapsedSeconds, setElapsedSeconds] = createSignal(0);
    createEffect(() => {
      const startedAt = props.data.startedAt;
      if (startedAt === undefined) return;
      const update = () =>
        setElapsedSeconds(Math.max(0, Math.floor((Date.now() - startedAt) / 1000)));
      update();
      const timer = setInterval(update, 1000);
      onCleanup(() => clearInterval(timer));
    });
    const label = () => {
      const seconds = elapsedSeconds();
      const duration = seconds < 60 ? `${seconds}s` : formatTurnDuration(seconds * 1000);
      if (props.data.retryReason) {
        const status =
          props.data.retryReason === 'overloaded' ? 'Server busy · Retrying' : 'Retrying';
        return props.data.startedAt === undefined ? status : `${status} · ${duration}`;
      }
      if (props.data.startedAt === undefined) return 'Working…';
      // Some providers retry silently. Elapsed time alone cannot identify the cause.
      if (props.data.awaitingResponse && seconds >= 30) return `Waiting for response · ${duration}`;
      return `Working for ${duration}`;
    };

    return (
      <div
        style={{
          height: `${props.vars.rowH}px`,
          display: 'flex',
          'align-items': 'center',
          color: vars.fgMuted,
          'font-size': '13px',
          'font-variant-numeric': 'tabular-nums',
        }}
      >
        <span style={{ overflow: 'hidden', 'white-space': 'nowrap', 'text-overflow': 'ellipsis' }}>
          {label()}
        </span>
      </div>
    );
  },
});
