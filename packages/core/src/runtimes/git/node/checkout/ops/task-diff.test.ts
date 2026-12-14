import { execFileSync } from 'node:child_process';
import { mkdtempSync, writeFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { taskDiff } from './task-diff';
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
