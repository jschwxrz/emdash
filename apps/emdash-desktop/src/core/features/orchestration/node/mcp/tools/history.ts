import type { HostRef } from '@emdash/core/primitives/host/api';
import type { TranscriptTurn } from '@emdash/core/runtimes/acp/api/client';
import type { ToolBackend } from '../backend';

export function boundedPage(
  turns: TranscriptTurn[],
  limit: number,
  includeToolDetails: boolean,
  maxBytes = 96 * 1024
) {
  const page = [];
  let remaining = maxBytes;
  let clipped = false;
  for (const turn of turns.slice(-limit).reverse()) {
    const items: { role: string; text: string }[] = [];
    const row = { seq: turn.seq, outcome: turn.outcome?.kind, items };
    for (const item of turn.items) {
      if (item.kind === 'message') items.push({ role: item.role, text: item.text });
      else if (includeToolDetails && 'status' in item && item.kind.includes('tool'))
        items.push({ role: 'tool', text: item.kind + ' ' + String(item.status) });
    }
    const size = Buffer.byteLength(JSON.stringify(row)) + 1;
    if (size > remaining) {
      if (page.length) break;
      // Even a single oversized turn must advance the cursor. Return the
      // tail of the latest visible message and disclose partial coverage.
      const last = items.at(-1);
      items.length = 0;
      if (last)
        items.push({ role: last.role, text: last.text.slice(-Math.floor((remaining - 256) / 6)) });
      clipped = true;
      page.push(row);
      break;
    }
    remaining -= size;
    page.push(row);
  }
  return { turns: page.reverse(), clipped, more: page.length < turns.length };
}

export async function history(
  backend: ToolBackend,
  conversationId: string,
  sessionId: string | null,
  input: { cursor?: number; limit: number; includeToolDetails: boolean },
  host: HostRef
) {
  const { cursor, limit, includeToolDetails } = input;
  const live = await (async () => {
    const runtime = await backend.runtimes.client(host);
    if (!runtime.success) return null;
    const result = await runtime.data.acp.loadHistory({ conversationId, before: cursor, limit });
    return result.success && result.data.kind === 'available' ? result.data : null;
  })().catch(() => null);
  const cached = live ? null : backend.cached(conversationId, sessionId);
  const source = live ?? cached;
  if (!source) return { coverage: 'unavailable', nextCursor: null, turns: [], asOf: null };
  const selected = source.turns.filter((t) => cursor === undefined || t.seq < cursor);
  const page = boundedPage(selected, limit, includeToolDetails);
  const nextCursor = page.more ? page.turns[0]?.seq : !selected.length ? null : source.nextCursor;
  return {
    conversationId,
    source: live ? 'runtime' : 'cache',
    asOf: cached?.updatedAt ?? Date.now(),
    coverage:
      cached || page.clipped || nextCursor != null || cursor !== undefined ? 'partial' : 'complete',
    truncated: page.clipped,
    turns: page.turns,
    nextCursor,
  };
}
