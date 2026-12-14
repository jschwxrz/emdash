import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { createServer } from 'node:http';
import { fileURLToPath } from 'node:url';
import { expect, it, onTestFinished } from 'vitest';

it('keeps the stdio bridge available after relay outages without replaying requests', async () => {
  const calls: number[] = [];
  const server = createServer(async (req, res) => {
    let body = '';
    for await (const chunk of req) body += chunk;
    const { id } = JSON.parse(body);
    calls.push(id);
    if (id === 1) res.writeHead(503).end();
    else if (id === 2) res.writeHead(429).end();
    else res.end(JSON.stringify({ jsonrpc: '2.0', id, result: 'ok' }));
  });
  server.listen(0, '127.0.0.1');
  onTestFinished(() => {
    server.close();
    server.closeAllConnections();
  });
  await once(server, 'listening');
  const addr = server.address();
  if (!addr || typeof addr === 'string') throw new Error('Missing relay address');
  const child = spawn(process.execPath, [fileURLToPath(new URL('./stdio.ts', import.meta.url))], {
    env: {
      EMDASH_MCP_AUTH: 'Bearer test-only',
      EMDASH_MCP_URL: 'http://127.0.0.1:' + addr.port + '/mcp',
    },
    timeout: 5000,
  });
  const closed = once(child, 'close');
  let output = '';
  child.stdout.on('data', (chunk) => {
    output += chunk;
  });
  child.stdin.end(
    [1, 2, 3]
      .map((id) => JSON.stringify({ jsonrpc: '2.0', id, method: 'tools/list' }) + '\n')
      .join('')
  );
  expect((await closed)[0]).toBe(0);
  expect(calls).toEqual([1, 2, 3]);
  expect(
    output
      .trim()
      .split('\n')
      .map((line) => JSON.parse(line))
  ).toMatchObject([
    { id: 1, error: { code: -32000 } },
    { id: 2, error: { code: -32000 } },
    { id: 3, result: 'ok' },
  ]);
});
