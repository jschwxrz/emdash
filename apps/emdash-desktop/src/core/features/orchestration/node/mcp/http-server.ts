import http from 'node:http';
import { hostRefEquals, LOCAL_HOST_REF, type HostRef } from '@emdash/core/primitives/host/api';
import { activationMcpContract } from '@emdash/core/primitives/mcp/api';
import type { HostDependencySnapshot } from '@emdash/core/services/host-dependencies/node';
import { mcpRelayContract } from '@emdash/core/workspace-server';
import type { Logger } from '@emdash/shared/logger';
import { abortableWait } from '@emdash/shared/scheduling';
import { createController } from '@emdash/wire/rpc';
import { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';
import { WebStandardStreamableHTTPServerTransport } from '@modelcontextprotocol/sdk/server/webStandardStreamableHttp.js';
import type { AppDb } from '@core/services/app-db/node/db';
import type { HostAvailabilityState } from '@core/services/hosts/api/availability';
import {
  EMDASH_MCP_HTTP_PATH,
  EMDASH_MCP_SERVER_NAME,
  type McpRequestContext,
  type McpSessionScope,
} from '../../api/node/mcp-server';
import type { EmdashMcpSettings } from '../../api/settings';
import { conversationScope } from '../conversation-scope';
import { isAttachedDestination } from './backend';
import { McpSessionRegistry, type McpCredentialEntry } from './session-registry';
import { registerCapabilitiesTool } from './tools/capabilities';
import { registerTools, instructions } from './tools/register';

const MAX_REQUEST_BODY_BYTES = 4 * 1024 * 1024;
const MAX_RESPONSE_BODY_BYTES = 1024 * 1024;
const ALLOWED_METHODS = new Set(['POST', 'DELETE']);

export type EmdashMcpServerDeps = Readonly<{
  db: AppDb;
  logger: Logger;
  appVersion: string;
  stdioBridge?: string;
  getSettings: () => Promise<EmdashMcpSettings>;
  getHostAvailability?: (host: HostRef) => HostAvailabilityState;
  getDependencySnapshot?: (host: HostRef) => Promise<HostDependencySnapshot | undefined>;
  registry?: McpSessionRegistry;
  confirm?: (detail: string, signal: AbortSignal) => Promise<boolean>;
}>;

/**
 * Built-in Emdash MCP server hosted in the Electron main process.
 *
 * Exposes a loopback-only Streamable HTTP endpoint (`http://127.0.0.1:<port>/mcp`) backed by an
 * HTTP-agnostic `handleMcpRequest()` entrypoint so remote workspace-server relays can route
 * requests through the exact same auth, host-pinning, and tool execution pipeline.
 */
export class EmdashMcpServer {
  private readonly registry: McpSessionRegistry;
  private server: http.Server | null = null;
  private port = 0;
  private starting: Promise<string> | null = null;
  private disposed = false;
  private readonly generations = { acp: 0, pty: 0 };
  private readonly sweep: ReturnType<typeof setInterval>;
  private inFlight = 0;

  readonly controller = this.workerController('acp');
  readonly tuiController = this.workerController('pty');

  private workerController(runtime: McpSessionScope['runtime']) {
    return createController(activationMcpContract, {
      acquire: (input) => this.acquire(input, runtime),
      accept: ({ credentialId }) => this.registry.accept(credentialId),
      touch: ({ credentialId }) => {
        this.registry.touch(credentialId);
      },
      release: ({ credentialId }) => {
        this.registry.revokeCredential(credentialId);
      },
    });
  }

  constructor(private readonly deps: EmdashMcpServerDeps) {
    this.registry = deps.registry ?? new McpSessionRegistry();
    this.sweep = setInterval(() => this.registry.pruneExpired(), 60_000);
    this.sweep.unref();
  }

  get url(): string | null {
    return this.server && this.port > 0
      ? `http://127.0.0.1:${this.port}${EMDASH_MCP_HTTP_PATH}`
      : null;
  }

  async ensureStarted(): Promise<string> {
    if (this.disposed) {
      throw new Error('EmdashMcpServer has been disposed');
    }
    const existing = this.url;
    if (existing) return existing;
    if (this.starting) return this.starting;

    const server = http.createServer((req, res) => {
      void this.handleNodeHttpRequest(req, res);
    });
    server.requestTimeout = 30_000;
    server.headersTimeout = 10_000;
    server.maxConnections = 64;
    this.server = server;

    this.starting = new Promise<string>((resolve, reject) => {
      server.listen(0, '127.0.0.1', () => {
        if (this.disposed || this.server !== server) {
          server.close();
          reject(new Error('Emdash MCP server stopped during startup'));
          return;
        }
        const addr = server.address();
        this.port = addr && typeof addr === 'object' ? addr.port : 0;
        const endpoint = `http://127.0.0.1:${this.port}${EMDASH_MCP_HTTP_PATH}`;
        this.deps.logger.info('EmdashMcpServer: listening', { port: this.port });
        resolve(endpoint);
      });
      server.on('error', (error) => {
        this.deps.logger.error('EmdashMcpServer: failed to listen', { error: String(error) });
        if (this.server === server) {
          this.server = null;
          this.port = 0;
        }
        reject(error);
      });
    }).finally(() => {
      this.starting = null;
    });

    return this.starting;
  }

  async acquire(
    input: { conversationId: string; providerId: string; cwd: string },
    runtime: McpSessionScope['runtime'] = 'acp'
  ) {
    const generation = this.generations[runtime];
    if (this.disposed || !(await this.deps.getSettings()).enabled) return null;
    const scope = conversationScope(this.deps.db, input.conversationId, runtime);
    if (
      !scope ||
      !hostRefEquals(scope.hostRef, LOCAL_HOST_REF) ||
      scope.providerId !== input.providerId ||
      scope.workspacePath !== input.cwd
    )
      return null;
    const url = await this.ensureStarted();
    if (this.disposed || generation !== this.generations[runtime]) return null;
    const { credentialId, token } = this.registry.issue(scope);
    return {
      credentialId,
      url,
      authorization: 'Bearer ' + token,
      stdioBridge: this.deps.stdioBridge,
    };
  }

  revokeHost(host: HostRef) {
    this.registry.revokeHost(host);
  }

  // This private controller is served only on a negotiated SSH channel. Never
  // accept a host, arbitrary URL or general HTTP headers from a remote worker.
  remoteController(host: HostRef) {
    if (host.type !== 'remote') throw new Error('Remote host required');
    return createController(mcpRelayContract, {
      acquire: async (input, meta) => {
        const generation = this.generations[input.runtime];
        const settings = await this.deps.getSettings();
        if (
          this.disposed ||
          meta.signal?.aborted ||
          !settings.enabled ||
          !settings.remote ||
          generation !== this.generations[input.runtime]
        )
          return null;
        const scope = conversationScope(this.deps.db, input.conversationId, input.runtime);
        if (
          !scope ||
          !hostRefEquals(scope.hostRef, host) ||
          scope.providerId !== input.providerId ||
          scope.workspacePath !== input.cwd
        )
          return null;
        const { credentialId, token } = this.registry.issue(scope);
        return { credentialId, authorization: 'Bearer ' + token };
      },
      lifecycle: ({ action, credentialId }) => {
        if (!this.registry.owns(credentialId, host)) return;
        if (action === 'release') this.registry.revokeCredential(credentialId);
        else if (action === 'accept') this.registry.accept(credentialId);
        else this.registry.touch(credentialId);
      },
      request: async ({ method, authorization, body, protocolVersion }, meta) => {
        if (this.inFlight >= 32) return { status: 429, body: '' };
        this.inFlight++;
        try {
          const response = await this.handleMcpRequest(
            new Request('http://127.0.0.1/mcp', {
              method,
              body: body || undefined,
              signal: meta.signal,
              headers: {
                authorization,
                'content-type': 'application/json',
                ...(protocolVersion ? { 'mcp-protocol-version': protocolVersion } : {}),
              },
            }),
            { sourceHostRef: host, signal: meta.signal }
          );
          return { status: response.status, body: await response.text() };
        } finally {
          this.inFlight--;
        }
      },
    });
  }

  revokeRuntime(runtime: McpSessionScope['runtime']): void {
    this.generations[runtime]++;
    this.registry.revokeRuntime(runtime);
  }

  revokeAll(): void {
    this.generations.acp++;
    this.generations.pty++;
    this.registry.revokeAll();
  }

  async handleMcpRequest(request: Request, context: McpRequestContext): Promise<Response> {
    const result = await this.authorize(request, context);
    if (result instanceof Response) return result;
    const signal = context.signal
      ? AbortSignal.any([request.signal, context.signal])
      : request.signal;
    return this.serve(new Request(request, { signal }), result);
  }

  private async authorize(request: Request, context: McpRequestContext) {
    const pathname = parsePathname(request.url);
    if (pathname !== EMDASH_MCP_HTTP_PATH) {
      return jsonErrorResponse(404, -32000, 'Not Found');
    }

    // Reject browser-originated requests before touching auth to mitigate DNS rebinding / CSRF.
    if (request.headers.has('origin')) {
      return jsonErrorResponse(403, -32000, 'Origin header is not allowed');
    }

    const method = request.method.toUpperCase();
    if (!ALLOWED_METHODS.has(method)) {
      return jsonErrorResponse(405, -32000, 'Method Not Allowed', {
        Allow: 'POST, DELETE',
      });
    }

    const settings = await this.deps.getSettings();
    if (this.disposed || !settings.enabled) {
      this.revokeAll();
      return jsonErrorResponse(503, -32000, 'Emdash MCP server is disabled');
    }

    if (context.sourceHostRef.type === 'remote' && !settings.remote) {
      this.registry.revokeHost(context.sourceHostRef);
      return unauthorizedResponse('Remote orchestration disabled');
    }
    const bearer = parseBearerToken(request.headers.get('authorization'));
    if (!bearer) {
      return unauthorizedResponse('Missing bearer token');
    }

    const resolved = this.registry.resolve(bearer, context.sourceHostRef);
    if (!resolved.ok) {
      return unauthorizedResponse(
        resolved.reason === 'expired'
          ? 'Session credential expired'
          : resolved.reason === 'host_mismatch'
            ? 'Session credential host mismatch'
            : 'Invalid session credential'
      );
    }

    return resolved.entry;
  }

  private async serve(request: Request, entry: McpCredentialEntry): Promise<Response> {
    request.signal.throwIfAborted();
    const { scope, credentialId } = entry;
    const live = conversationScope(this.deps.db, scope.conversationId, scope.runtime);
    if (
      !live ||
      !hostRefEquals(live.hostRef, scope.hostRef) ||
      live.taskId !== scope.taskId ||
      live.projectId !== scope.projectId ||
      live.workspaceId !== scope.workspaceId ||
      live.workspacePath !== scope.workspacePath ||
      live.providerId !== scope.providerId ||
      !this.registry.touch(credentialId)
    ) {
      this.registry.revokeCredential(credentialId);
      return unauthorizedResponse('Conversation is no longer active');
    }
    const normalizedRequest = normalizeAcceptHeader(request);
    const mcpServer = new McpServer(
      {
        name: EMDASH_MCP_SERVER_NAME,
        version: this.deps.appVersion,
      },
      {
        instructions,
        capabilities: {
          tools: {},
        },
      }
    );
    const settings = await this.deps.getSettings();
    const canTarget = (host: HostRef, projectId: string) =>
      !entry.pending &&
      !!settings.remote &&
      scope.runtime === 'acp' &&
      isAttachedDestination(this.deps.db, host, projectId) &&
      (host.type === 'local' || this.deps.getHostAvailability?.(host)?.kind === 'ready');
    registerCapabilitiesTool(mcpServer, entry.scope, {
      canTarget,
      db: this.deps.db,
      getHostAvailability: this.deps.getHostAvailability,
      getDependencySnapshot: this.deps.getDependencySnapshot,
    });

    registerTools(mcpServer, {
      canTarget,
      db: this.deps.db,
      caller: scope,
      signal: request.signal,
      confirm: (detail) => this.deps.confirm?.(detail, request.signal) ?? Promise.resolve(false),
      check: () => {
        request.signal.throwIfAborted();
        const current = conversationScope(this.deps.db, scope.conversationId, scope.runtime);
        if (
          entry.pending ||
          !this.registry.touch(credentialId) ||
          !current ||
          !hostRefEquals(current.hostRef, scope.hostRef) ||
          current.workspaceId !== scope.workspaceId ||
          current.workspacePath !== scope.workspacePath ||
          current.taskId !== scope.taskId ||
          current.projectId !== scope.projectId ||
          current.providerId !== scope.providerId
        )
          throw new Error('Inactive conversation');
      },
    });

    const transport = new WebStandardStreamableHTTPServerTransport({
      sessionIdGenerator: undefined,
      enableJsonResponse: true,
      maxRequestBodySize: MAX_REQUEST_BODY_BYTES,
    });

    await mcpServer.connect(transport);
    // The SDK's JSON transport waits for all handlers even if the caller disconnects.
    try {
      const response = await abortableWait<Response>(
        { signal: request.signal },
        ({ resolve, reject }) => {
          void transport.handleRequest(normalizedRequest).then(resolve, reject);
        }
      );
      if (!this.registry.touch(credentialId)) return unauthorizedResponse('Session ended');
      if (!response.body) return response;
      // JSON responses are complete at this point. Bound the payload before sending it
      // to either the loopback socket or an in-process caller.
      const body = await response.arrayBuffer();
      if (body.byteLength > MAX_RESPONSE_BODY_BYTES) {
        return jsonErrorResponse(500, -32603, 'Response exceeds maximum size');
      }
      return new Response(body, response);
    } finally {
      await Promise.allSettled([transport.close(), mcpServer.close()]);
    }
  }

  async dispose(): Promise<void> {
    this.disposed = true;
    clearInterval(this.sweep);
    this.revokeAll();
    const server = this.server;
    this.server = null;
    this.port = 0;
    if (!server) return;
    await new Promise<void>((resolve) => {
      server.close(() => resolve());
      server.closeAllConnections();
    });
  }

  private async handleNodeHttpRequest(
    req: http.IncomingMessage,
    res: http.ServerResponse
  ): Promise<void> {
    const abortController = new AbortController();
    const onAborted = () => abortController.abort();
    if (this.inFlight >= 32) {
      res.writeHead(503, { Connection: 'close' });
      res.end();
      return;
    }
    this.inFlight++;
    const deadline = setTimeout(() => res.destroy(), 120_000);
    deadline.unref();
    res.once('close', onAborted);

    try {
      const headers = new Headers();
      for (const [key, value] of Object.entries(req.headers)) {
        if (value === undefined) continue;
        if (Array.isArray(value)) {
          for (const item of value) headers.append(key, item);
        } else {
          headers.set(key, value);
        }
      }

      const method = (req.method ?? 'GET').toUpperCase();
      const requestUrl = `http://127.0.0.1:${this.port}${req.url ?? '/'}`;
      const head = new Request(requestUrl, { method, headers, signal: abortController.signal });
      const auth = await this.authorize(head, {
        sourceHostRef: LOCAL_HOST_REF,
        signal: abortController.signal,
      });
      let webResponse: Response;
      if (auth instanceof Response) {
        res.setHeader('Connection', 'close');
        webResponse = auth;
      } else {
        const bodyResult = await readRequestBody(req, MAX_REQUEST_BODY_BYTES);
        if (!bodyResult.ok) {
          // readRequestBody drains excess bytes without buffering them.
          sendNodeJsonResponse(res, 413, {
            jsonrpc: '2.0',
            error: { code: -32000, message: 'Request body exceeds maximum size' },
            id: null,
          });
          return;
        }

        const webRequest = new Request(head, {
          body: bodyResult.body.length ? new Uint8Array(bodyResult.body) : undefined,
        });
        webResponse = await this.serve(webRequest, auth);
      }
      const responseHeaders: Record<string, string> = {};
      webResponse.headers.forEach((value, key) => {
        responseHeaders[key] = value;
      });
      const responseBuffer = Buffer.from(await webResponse.arrayBuffer());
      if (!res.writableEnded && !res.destroyed) {
        res.writeHead(webResponse.status, responseHeaders);
        res.end(responseBuffer);
      }
    } catch (error) {
      if (abortController.signal.aborted) return;
      // Never log Authorization headers or request bodies.
      this.deps.logger.warn('EmdashMcpServer: unhandled HTTP request error', {
        method: req.method,
        error: error instanceof Error ? error.name : 'Unknown',
      });
      if (!res.writableEnded && !res.destroyed) {
        sendNodeJsonResponse(res, 500, {
          jsonrpc: '2.0',
          error: { code: -32603, message: 'Internal server error' },
          id: null,
        });
      }
    } finally {
      clearTimeout(deadline);
      this.inFlight--;
      res.off('close', onAborted);
    }
  }
}

function parsePathname(rawUrl: string): string {
  try {
    return new URL(rawUrl, 'http://127.0.0.1').pathname;
  } catch {
    return rawUrl;
  }
}

function parseBearerToken(header: string | null): string | null {
  if (!header) return null;
  const match = /^Bearer\s+(\S+)$/i.exec(header.trim());
  return match?.[1] ?? null;
}

function normalizeAcceptHeader(request: Request): Request {
  if (request.method.toUpperCase() !== 'POST') return request;
  const accept = request.headers.get('accept');
  if (accept?.includes('application/json') && accept.includes('text/event-stream')) {
    return request;
  }
  const headers = new Headers(request.headers);
  const nextAccept = accept
    ? accept.includes('application/json')
      ? `${accept}, text/event-stream`
      : accept.includes('*/*')
        ? 'application/json, text/event-stream'
        : accept
    : 'application/json, text/event-stream';
  headers.set('accept', nextAccept);
  return new Request(request, { headers });
}

function unauthorizedResponse(message: string): Response {
  return jsonErrorResponse(401, -32000, message, {
    'WWW-Authenticate': 'Bearer',
  });
}

function jsonErrorResponse(
  status: number,
  code: number,
  message: string,
  extraHeaders: Record<string, string> = {}
): Response {
  return new Response(
    JSON.stringify({
      jsonrpc: '2.0',
      error: { code, message },
      id: null,
    }),
    {
      status,
      headers: {
        'Content-Type': 'application/json',
        ...extraHeaders,
      },
    }
  );
}

function sendNodeJsonResponse(
  res: http.ServerResponse,
  status: number,
  payload: Record<string, unknown>
): void {
  res.writeHead(status, { 'Content-Type': 'application/json' });
  res.end(JSON.stringify(payload));
}

function readRequestBody(
  req: http.IncomingMessage,
  maxBytes: number
): Promise<{ ok: true; body: Buffer } | { ok: false }> {
  return new Promise((resolve, reject) => {
    const declaredLength = Number(req.headers['content-length']);
    if (Number.isFinite(declaredLength) && declaredLength > maxBytes) {
      req.resume();
      resolve({ ok: false });
      return;
    }

    const chunks: Buffer[] = [];
    let total = 0;
    let exceeded = false;

    req.on('data', (chunk: Buffer) => {
      if (exceeded) return;
      total += chunk.length;
      if (total > maxBytes) {
        exceeded = true;
        resolve({ ok: false });
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => {
      if (!exceeded) resolve({ ok: true, body: Buffer.concat(chunks) });
    });
    req.on('error', (error) => {
      if (!exceeded) reject(error);
    });
  });
}
