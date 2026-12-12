import { spawn } from 'node:child_process';
import { isAbsolute } from 'node:path';

// Local workspaces only. No shell, external diff driver, textconv or pathspec
// language. Stop reading as soon as the requested UTF-8 byte budget is reached.
export async function taskDiff(
  cwd: string,
  paths: string[],
  baseRef: string,
  maxBytes: number,
  signal: AbortSignal
) {
  if (
    !/^[a-zA-Z0-9][a-zA-Z0-9._/-]*$/.test(baseRef) ||
    baseRef.includes('..') ||
    !isAbsolute(cwd) ||
    paths.some((path) => /[\\\0]|(^|\/)\.\.(\/|$)|^\/|^[A-Za-z]:/.test(path))
  )
    throw new Error('Invalid workspace path');
  signal.throwIfAborted();
  const git = spawn(
    'git',
    [
      '--literal-pathspecs',
      '--no-pager',
      '-c',
      'core.fsmonitor=false',
      'diff',
      '--no-ext-diff',
      '--no-textconv',
      '--no-color',
      '--patch',
      baseRef,
      '--',
      ...paths,
    ],
    {
      cwd,
      signal,
      timeout: 15000,
      windowsHide: true,
      stdio: ['ignore', 'pipe', 'ignore'],
      env: {
        PATH: process.env.PATH,
        SystemRoot: process.env.SystemRoot,
        GIT_OPTIONAL_LOCKS: '0',
        GIT_TERMINAL_PROMPT: '0',
      },
    }
  );
  const chunks: Buffer[] = [];
  let bytes = 0;
  let truncated = false;
  return new Promise<{ diff: string; truncated: boolean }>((resolve, reject) => {
    git.stdout.on('data', (chunk: Buffer) => {
      if (truncated) return;
      chunks.push(chunk.subarray(0, maxBytes - bytes));
      bytes += chunk.length;
      if (bytes > maxBytes) {
        truncated = true;
        git.kill();
      }
    });
    git.on('error', reject);
    git.on('close', (code) => {
      if (signal.aborted || (code !== 0 && !truncated))
        return reject(new Error('Local Git diff unavailable'));
      const diff = new TextDecoder().decode(Buffer.concat(chunks), { stream: truncated });
      resolve({ diff, truncated });
    });
  });
}
