import { randomUUID } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { createConnection } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { activationMcpContract } from '@emdash/core/primitives/mcp/api';
import {
  mcpRelayContract,
  workspaceWireContract,
  PROTOCOL_VERSION,
} from '@emdash/core/workspace-server';
import { ok } from '@emdash/shared';
import { client, connect, createController, serve, streamTransport } from '@emdash/wire/rpc';
import { createTestWire } from '@emdash/wire/testing';
import { expect, it, onTestFinished, vi } from 'vitest';
import { createTestWorkspaceWireController, createTestRuntimeClients } from '../testing/controller';
import { serveSocket } from '../wire/serve-socket';
import { McpRelay } from './mcp-relay';

const activation = { conversationId: 'conv', providerId: 'codex', cwd: '/work' };
const start = { ...activation, mode: 'fresh' as const, sessionId: null };

async function harness(autoAccept = true) {
  const relay = new McpRelay();
  const worker = createTestWire(activationMcpContract, relay.worker('acp'));
  const directory = await mkdtemp(join(tmpdir(), 'relay-'));
  const acp = createTestRuntimeClients().acp;
  let registration: Awaited<ReturnType<typeof worker.client.acquire>> = null;
  acp.startSession = async () => {
    registration = await worker.client.acquire(activation);
    if (autoAccept && registration)
      await worker.client.accept({ credentialId: registration.credentialId });
    return ok({ sessionId: 'session' });
  };
  const server = await serveSocket(createTestWorkspaceWireController({ acp }, { relay }), {
    socketPath: join(directory, 's'),
  });
  const stops: Array<() => void> = [];
  onTestFinished(async () => {
    for (const stop of stops) stop();
    relay.dispose();
    await worker.dispose();
    await server.dispose();
    await rm(directory, { force: true, recursive: true });
  });
  async function desktop(key: string) {
    const socket = createConnection(server.socketPath);
    const transport = streamTransport(socket, socket);
    const connection = connect(transport);
    const workspace = client(workspaceWireContract, connection);
    const request = vi.fn(async (body: string, _signal?: AbortSignal) => ({
      status: 200,
      body: key + body,
    }));
    const lifecycle = vi.fn();
    const acquire = vi.fn(() => ({
      credentialId: randomUUID(),
      authorization: 'Bearer ' + randomUUID(),
    }));
    const stop = serve(
      transport,
      createController(mcpRelayContract, {
        acquire,
        lifecycle,
        request: ({ body }, meta) => request(body, meta.signal),
      })
    );
    const close = () => {
      stop();
      connection.dispose();
      socket.destroy();
    };
    stops.push(close);
    expect(await workspace.bindMcpRelay({ proof: key.repeat(64) })).toBe(false);
    const init = await workspace.initialize({
      protocolVersion: PROTOCOL_VERSION,
      client: { id: 'shared', appVersion: '1.0.0' },
    });
    expect(init.success).toBe(true);
    expect(await workspace.bindMcpRelay({ proof: key.repeat(64) })).toBe(true);
    return {
      request,
      acquire,
      lifecycle,
      close,
      async launch() {
        await workspace.acp.startSession(start);
        if (!registration) throw new Error('registration missing');
        return registration;
      },
    };
  }
  return { relay, worker, desktop };
}
function post(
  reg: { url: string; authorization: string },
  headers: Record<string, string> = {},
  signal?: AbortSignal
) {
  return fetch(reg.url, {
    method: 'POST',
    headers: { authorization: reg.authorization, 'content-type': 'application/json', ...headers },
    body: 'message',
    signal,
  });
}

it.skipIf(process.platform === 'win32')(
  'routes loopback MCP only to the activating Wire peer, including after rebind',
  async () => {
    const { desktop, worker, relay } = await harness();
    expect(await worker.client.acquire(activation)).toBeNull();
    const first = await desktop('a');
    const second = await desktop('b');
    const reg = await first.launch();
    expect(reg.stdioBridge).toMatch(/mcp-stdio\.mjs$/);
    expect(first.acquire).toHaveBeenCalledWith(
      expect.objectContaining({ ...activation, runtime: 'acp' }),
      expect.anything()
    );
    expect(first.lifecycle).toHaveBeenCalledWith(
      { credentialId: reg.credentialId, action: 'accept' },
      expect.anything()
    );
    expect((await post(reg, { origin: 'https://invalid.test' })).status).toBe(403);
    expect((await post(reg, { authorization: 'Bearer wrong' })).status).toBe(401);
    expect(await (await post(reg)).text()).toBe('amessage');
    first.close();
    const restored = await desktop('a');
    expect(await (await post(reg)).text()).toBe('amessage');
    expect(restored.request).toHaveBeenCalledTimes(1);
    expect(second.request).not.toHaveBeenCalled();
    expect(second.acquire).not.toHaveBeenCalled();
    await worker.client.release({ credentialId: reg.credentialId });
    expect((await post(reg)).status).toBe(401);
    const next = await second.launch();
    relay.revoke('acp');
    expect((await post(next)).status).toBe(401);
  }
);

it.skipIf(process.platform === 'win32')(
  'reconciles an unacknowledged activation on its next request after reconnecting',
  async () => {
    const { desktop, worker } = await harness(false);
    const owner = await desktop('a');
    const reg = await owner.launch();
    owner.lifecycle.mockRejectedValueOnce(new Error('interrupted'));
    await expect(worker.client.accept({ credentialId: reg.credentialId })).rejects.toThrow();
    owner.close();
    const restored = await desktop('a');
    expect((await post(reg)).status).toBe(200);
    expect((await post(reg)).status).toBe(200);
    expect(restored.lifecycle).toHaveBeenCalledExactlyOnceWith(
      { credentialId: reg.credentialId, action: 'accept' },
      expect.anything()
    );
    expect(restored.lifecycle.mock.invocationCallOrder[0]).toBeLessThan(
      restored.request.mock.invocationCallOrder[0]
    );
  }
);

it.skipIf(process.platform === 'win32')(
  'aborts in-flight calls, rejects late replies and never replays dispatched work',
  async () => {
    const { desktop } = await harness();
    const owner = await desktop('a');
    const reg = await owner.launch();
    owner.request.mockImplementation(
      async (_body, signal) =>
        new Promise((resolve) => {
          signal?.addEventListener('abort', () => resolve({ status: 200, body: 'late' }), {
            once: true,
          });
        })
    );
    const cancel = new AbortController();
    const aborted = post(reg, {}, cancel.signal).catch(() => null);
    await vi.waitFor(() => expect(owner.request).toHaveBeenCalledTimes(1));
    cancel.abort();
    await aborted;
    await vi.waitFor(() => expect(owner.request.mock.calls[0][1]?.aborted).toBe(true));
    const pending = post(reg);
    await vi.waitFor(() => expect(owner.request).toHaveBeenCalledTimes(2));
    owner.close();
    expect((await pending).status).toBe(503);
    const undispatched = post(reg);
    const restored = await desktop('a');
    expect(await (await undispatched).text()).toBe('amessage');
    expect(restored.request).toHaveBeenCalledTimes(1);
  }
);
