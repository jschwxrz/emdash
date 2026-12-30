import { BLOCK_REGISTRY } from '@components/rows/markdown/block-registry';
import { Prose } from '@components/rows/markdown/prose/Prose';
import type { StackLayout } from '@core/compose';
import type { Measured } from '@core/define';
import type { BlockLeafLayout, ProseLeafLayout } from '@core/layout/layout-types';
import { For, createMemo, createSignal, type Accessor, type Setter } from 'solid-js';
import { Dynamic } from 'solid-js/web';

function BlockLeafRender(props: { node: Measured<BlockLeafLayout> }) {
  const kind = props.node.layout.kind;
  if (kind === 'prose') return null; // rendered through a ProseSlot below
  const def = BLOCK_REGISTRY[kind];
  if (!def) return null;
  // oxlint-disable-next-line typescript/no-explicit-any -- registry boundary
  return <Dynamic component={def.Render} node={props.node as any} />;
}

type ProseSlot = {
  readonly kind: 'prose-slot';
  readonly id: string;
  currentTop: number;
  top: Accessor<number>;
  setTop: Setter<number>;
  currentNode: Measured<ProseLeafLayout>;
  node: Accessor<Measured<ProseLeafLayout>>;
  setNode: Setter<Measured<ProseLeafLayout>>;
  animPass: Accessor<number>;
  setAnimPass: Setter<number>;
  dirtyAnim: boolean;
};

type StaticSlot = {
  readonly kind: 'static-slot';
  readonly id: string;
  readonly top: number;
  readonly child: Measured<BlockLeafLayout>;
};

type TableSlot = {
  readonly kind: 'table-slot';
  readonly item: Accessor<StackLayout['placed'][number]>;
  readonly setItem: Setter<StackLayout['placed'][number]>;
};

type StackSlot = ProseSlot | TableSlot | StaticSlot;

export type BlockStackViewProps = {
  node: Measured<StackLayout>;
};

export function BlockStackView(props: BlockStackViewProps) {
  // Tables read layout reactively. Keep the table mounted while rows stream in.
  // Code and mermaid snapshot their props, so a new measured child remounts them.
  //
  // Prose blocks use reactive ProseSlots so a single growing prose block
  // updates only its changed/new lines in place inside Prose.tsx instead of
  // tearing down and recreating every line DOM node on each streaming chunk.
  let prevTables = new Map<string, TableSlot>();
  let prevStaticByChild = new Map<Measured, StaticSlot>();
  let prevProseById = new Map<string, ProseSlot>();

  const slots = createMemo<StackSlot[]>(() => {
    const next = props.node.layout.placed;
    const nextTables = new Map<string, TableSlot>();
    const nextStaticByChild = new Map<Measured, StaticSlot>();
    const nextProseById = new Map<string, ProseSlot>();
    const reconciled = new Array<StackSlot>(next.length);

    for (let i = 0; i < next.length; i++) {
      const item = next[i];
      const child = item.child as Measured<BlockLeafLayout>;

      if (child.layout.kind === 'table') {
        let slot = nextTables.has(item.id) ? undefined : prevTables.get(item.id);
        if (slot) {
          slot.setItem(item);
        } else {
          const [current, setItem] = createSignal(item);
          slot = { kind: 'table-slot', item: current, setItem };
        }
        nextTables.set(item.id, slot);
        reconciled[i] = slot;
        continue;
      }

      if (child.layout.kind === 'prose') {
        const proseChild = child as Measured<ProseLeafLayout>;
        const prev = nextProseById.has(item.id) ? undefined : prevProseById.get(item.id);
        if (prev !== undefined) {
          if (prev.currentTop !== item.top) {
            prev.currentTop = item.top;
            prev.setTop(item.top);
          }
          if (prev.currentNode !== proseChild) {
            prev.currentNode = proseChild;
            prev.setNode(proseChild);
            prev.dirtyAnim = true;
          } else if (prev.dirtyAnim) {
            // One-shot settle pass on the frame after this block last changed
            // so finished streaming word spans drop to plain text once settled.
            prev.dirtyAnim = false;
            prev.setAnimPass((n) => n + 1);
          }
          reconciled[i] = prev;
          nextProseById.set(item.id, prev);
        } else {
          const [top, setTop] = createSignal(item.top);
          const [node, setNode] = createSignal<Measured<ProseLeafLayout>>(proseChild);
          const [animPass, setAnimPass] = createSignal(0);
          const slot: ProseSlot = {
            kind: 'prose-slot',
            id: item.id,
            currentTop: item.top,
            top,
            setTop,
            currentNode: proseChild,
            node,
            setNode,
            animPass,
            setAnimPass,
            dirtyAnim: true,
          };
          reconciled[i] = slot;
          nextProseById.set(item.id, slot);
        }
        continue;
      }

      const prev = prevStaticByChild.get(child);
      const entry: StaticSlot =
        prev !== undefined && prev.id === item.id && prev.top === item.top
          ? prev
          : { kind: 'static-slot', id: item.id, top: item.top, child };
      reconciled[i] = entry;
      nextStaticByChild.set(child, entry);
    }

    prevTables = nextTables;
    prevStaticByChild = nextStaticByChild;
    prevProseById = nextProseById;
    return reconciled;
  });

  return (
    <div style={{ position: 'relative', height: `${props.node.height}px`, width: '100%' }}>
      <For each={slots()}>
        {(slot) =>
          slot.kind === 'prose-slot' ? (
            <div
              style={{
                position: 'absolute',
                top: `${slot.top()}px`,
                left: 0,
                right: 0,
                height: `${slot.node().height}px`,
              }}
            >
              <Prose
                block={slot.node().layout}
                runs={slot.node().layout.raw.runs}
                variant={slot.node().layout.raw.variant}
                animPass={slot.animPass()}
              />
            </div>
          ) : slot.kind === 'table-slot' ? (
            <div
              style={{
                position: 'absolute',
                top: `${slot.item().top}px`,
                left: 0,
                right: 0,
                height: `${slot.item().child.height}px`,
              }}
            >
              <BlockLeafRender node={slot.item().child as Measured<BlockLeafLayout>} />
            </div>
          ) : (
            <div
              style={{
                position: 'absolute',
                top: `${slot.top}px`,
                left: 0,
                right: 0,
                height: `${slot.child.height}px`,
              }}
            >
              <BlockLeafRender node={slot.child} />
            </div>
          )
        }
      </For>
    </div>
  );
}
