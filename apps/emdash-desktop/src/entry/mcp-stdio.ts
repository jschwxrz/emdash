// Spawned by a local ACP agent with Electron in Node mode. The agent speaks
// newline-delimited JSON-RPC. Main owns authentication, scope and tool execution.
import { once } from 'node:events';
import { request, type IncomingMessage } from 'node:http';

const endpoint = process.env.EMDASH_MCP_URL;
const authorization = process.env.EMDASH_MCP_AUTH;
delete process.env.EMDASH_MCP_URL;
delete process.env.EMDASH_MCP_AUTH;

const limit = 4 * 1024 * 1024;

async function post(url: string, auth: string, body: string): Promise<string> {
  const req = request(url, {
    method: 'POST',
    agent: false,
    signal: AbortSignal.timeout(30_000),
    headers: {
      Authorization: auth,
      'Content-Type': 'application/json',
      Accept: 'application/json, text/event-stream',
    },
  });
  const reply = once(req, 'response');
  req.end(body);
  const [response] = (await reply) as [IncomingMessage];
  if (!response.statusCode || response.statusCode < 200 || response.statusCode >= 300) {
    response.destroy();
    throw new Error('MCP request rejected');
  }
  let text = '';
  response.setEncoding('utf8');
  for await (const chunk of response) {
    text += chunk;
    if (text.length > limit) throw new Error('Response too large');
  }
  return text;
}

async function serve() {
  if (!endpoint || !/^http:\/\/127\.0\.0\.1:\d+\/mcp$/.test(endpoint) || !authorization) {
    throw new Error('Missing local registration');
  }
  let buffered = '';
  process.stdin.setEncoding('utf8');
  for await (const chunk of process.stdin) {
    buffered += chunk;
    let end: number;
    while ((end = buffered.indexOf('\n')) >= 0) {
      if (end > limit) throw new Error('Request too large');
      const line = buffered.slice(0, end).trim();
      buffered = buffered.slice(end + 1);
      if (!line) continue;
      const response = await post(endpoint, authorization, line);
      if (response && !process.stdout.write(JSON.stringify(JSON.parse(response)) + '\n')) {
        await once(process.stdout, 'drain');
      }
    }
    if (buffered.length > limit) throw new Error('Request too large');
  }
}

void serve().catch(() => {
  // Never send transport diagnostics, request contents or credentials to the agent.
  process.stdin.destroy();
  process.exitCode = 1;
});
