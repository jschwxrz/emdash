import type { TranscriptTurn } from '@emdash/core/runtimes/acp/api/client';
import { expect, it } from 'vitest';
import { boundedPage, history } from './history';

function turn(seq: number, text: string): TranscriptTurn {
  return {
    seq,
    items: [
      { kind: 'message', role: 'assistant', text },
      { kind: 'thinking', text: 'private' },
    ],
  } as TranscriptTurn;
}
it('bounds all pages and omits hidden content and private reasoning', async () => {
  const turns = [turn(1, 'first'), turn(2, 'second'), turn(3, '😊'.repeat(50000))];
  const latest = boundedPage(turns, 3, true);
  expect(latest.clipped).toBe(true);
  expect(latest.turns[0].seq).toBe(3);
  expect(Buffer.byteLength(JSON.stringify(latest))).toBeLessThan(96 * 1024);
  const cached = () => ({ turns, nextCursor: null, updatedAt: 123 });
  const result = await history(
    {
      runtimes: {
        client: async () => {
          throw new Error('offline');
        },
      },
      cached,
    } as never,
    'id',
    null,
    { limit: 1, cursor: 3, includeToolDetails: true },
    { type: 'remote', id: 'offline' }
  );
  expect(result).toMatchObject({
    source: 'cache',
    coverage: 'partial',
    asOf: 123,
    nextCursor: 2,
    turns: [{ seq: 2 }],
  });
  expect(JSON.stringify(result)).not.toContain('private');
});
