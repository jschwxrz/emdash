import { useCommands } from '@components/contexts/CommandsContext';
import { BlockStackView } from '@components/primitives/BlockStackView';
import type { MeasureCtx } from '@core/define';
import { layoutBlockStack } from '@core/layout/block-stack';
import { withWidth } from '@core/layout/box';
import type { Block, InlineRun } from '@core/markdown/document';
import { defineUnit } from '@core/units';
import { Show, createMemo } from 'solid-js';
import type { ChatAgentMessage } from '@/model';
import * as css from './agent-message.css';
import { srOnly } from '@components/rows/message/message.css';

// Neither a returned result nor an assignment can provide executable links.
// The only navigation target is the sender resolved by the desktop.
function body(item: ChatAgentMessage, ctx: MeasureCtx) {
  const block: Block = {
    kind: 'prose',
    variant: 'body',
    id: item.id + '#body',
    runs: (item.text || 'No message returned')
      .split('\n')
      .flatMap((text, i): InlineRun[] => [
        ...(i ? [{ kind: 'break' as const }] : []),
        { kind: 'text', text },
      ]),
  };
  return layoutBlockStack(
    [block],
    withWidth(ctx, Math.max(1, Math.min(ctx.width, css.width) - 2 * css.pad - 12))
  );
}

export const agentMessageUnitDef = defineUnit<ChatAgentMessage>({
  kind: 'agent-message',
  margin: { top: 10, bottom: 10 },
  estimate: () => css.headerHeight,
  measure(item, ctx) {
    if (!ctx.expanded(item.id)) return css.headerHeight;
    return css.headerHeight + Math.min(css.maxHeight, body(item, ctx).height) + css.pad;
  },
  Render(props) {
    const commands = useCommands();
    const item = () => props.data;
    const expanded = () => props.ctx.viewState.isCollapsed(item().id);
    const icon = () => commands().subagentIcon?.(item().providerId);
    const stack = createMemo(() => {
      const ctx = props.ctx.measureCtx?.();
      return expanded() && ctx ? body(item(), ctx) : undefined;
    });
    const label = () => (item().outcome ? 'report' : 'message');
    return (
      <div class={css.bubble} data-agent-message={item().conversationId} data-open={expanded()}>
        <div class={css.header}>
          <button
            type="button"
            class={css.disclosure}
            data-collapse-id={item().id}
            aria-expanded={expanded()}
            aria-label={`${expanded() ? 'Collapse' : 'Expand'} ${label()} from ${item().title}`}
          >
            <Show when={icon()}>
              {(src) => <img src={src()} class={css.icon} alt="" draggable={false} />}
            </Show>
            <span class={css.label}>Agent</span>
            <span class={css.title}>{item().title}</span>
            <Show when={item().outcome && item().outcome !== 'completed'}>
              <span class={css.label}>{item().outcome}</span>
            </Show>
            <svg width="14" height="14" viewBox="0 0 16 16" aria-hidden="true" class={css.chevron}>
              <path
                d="m4 6 4 4 4-4"
                fill="none"
                stroke="currentColor"
                stroke-width="1.5"
                stroke-linecap="round"
                stroke-linejoin="round"
              />
            </svg>
          </button>
          <Show when={item().available}>
            <button
              type="button"
              class={css.open}
              title="Open conversation"
              aria-label={'Open ' + item().title}
              onClick={() => {
                void commands().onOpenConversation?.(item().conversationId);
              }}
            >
              <svg width="14" height="14" viewBox="0 0 16 16" aria-hidden="true">
                <path
                  d="M4 12 12 4M5 4h7v7"
                  fill="none"
                  stroke="currentColor"
                  stroke-width="1.5"
                  stroke-linecap="round"
                  stroke-linejoin="round"
                />
              </svg>
            </button>
          </Show>
        </div>
        <Show when={stack()}>
          {(node) => (
            <div class={css.body}>
              <span class={srOnly}>{item().text}</span>
              <div aria-hidden="true">
                <BlockStackView node={node()} />
              </div>
            </div>
          )}
        </Show>
      </div>
    );
  },
});
