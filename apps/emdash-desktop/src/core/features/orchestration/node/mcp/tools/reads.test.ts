import { execFileSync } from 'node:child_process';
import { mkdtempSync, writeFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { TranscriptTurn } from '@emdash/core/runtimes/acp/api/client';
import { expect, it } from 'vitest';
import { taskDiff } from './diff';
import { boundedPage, history } from './history';

it('reads literal Git paths, rejects traversal and bounds multibyte patches', async () => {
  const cwd = mkdtempSync(join(tmpdir(), 'emdash-tool-'));
  const signal = new AbortController().signal;
  const git = (...args: string[]) => execFileSync('git', args, { cwd });
  try {
    git('init', '-q');
    for (const name of ['a', 'b']) writeFileSync(join(cwd, name), 'before');
    git('add', 'a', 'b');
    git(
      '-c',
      'user.name=Test',
      '-c',
      'user.email=test@example.com',
      '-c',
      'commit.gpgsign=false',
      'commit',
      '-qm',
      'Initial'
    );
    writeFileSync(join(cwd, 'a'), '😊'.repeat(500));
    writeFileSync(join(cwd, 'b'), 'unrelated');
    const result = await taskDiff(cwd, ['a'], 'HEAD', 257, signal);
    expect(result.truncated).toBe(true);
    expect(Buffer.byteLength(result.diff)).toBeLessThanOrEqual(257);
    expect(result.diff).toContain('😊');
    expect(result.diff).not.toContain('�');
    expect((await taskDiff(cwd, ['a'], 'HEAD', 9000, signal)).diff).not.toContain('unrelated');
    await expect(taskDiff(cwd, ['../b'], 'HEAD', 100, signal)).rejects.toThrow();
    await expect(taskDiff(cwd, [], '--output=file', 100, signal)).rejects.toThrow();
  } finally {
    rmSync(cwd, { recursive: true, force: true });
  }
});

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
    { limit: 1, cursor: 3, includeToolDetails: true }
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
