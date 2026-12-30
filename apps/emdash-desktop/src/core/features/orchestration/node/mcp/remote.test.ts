import { hostRef } from '@emdash/core/primitives/host/api';
import { mcpRelayContract } from '@emdash/core/workspace-server';
import { client, connect, createController, memoryTransportPair } from '@emdash/wire/rpc';
import { expect, it, onTestFinished, vi } from 'vitest';
import type { Hosts } from '@core/services/hosts/node/hosts';
import { bindRemoteMcp } from './remote';

it('only reuses a relay proof for the same desktop, machine and daemon', async () => {
  let ready!: Parameters<Hosts['onReady']>[0];
  let invalidate!: Parameters<Hosts['onInvalidate']>[0];
  const server = {
    revokeHost: vi.fn(),
    remoteController: vi.fn(() =>
      createController(mcpRelayContract, {
        acquire: () => null,
        lifecycle: () => {},
        request: ({ body }) => ({ status: 200, body }),
      })
    ),
  };
  const relay = bindRemoteMcp(
    {
      onReady(fn) {
        ready = fn;
        return () => {};
      },
      onInvalidate(fn) {
        invalidate = fn;
        return () => {};
      },
    },
    server
  );
  onTestFinished(relay.dispose);
  const bind = vi.fn(async (_input: { proof: string }) => true);
  function attach(id: string, daemonId: string, agreedMinor = 5, restrictedWorktrees = false) {
    const pair = memoryTransportPair();
    onTestFinished(pair.disconnect);
    ready(id, {
      currentHandshake: () => ({
        agreedMinor,
        server: { daemonId, capabilities: { restrictedWorktrees } },
      }),
      callbackTransport: () => pair.left,
      client: { bindMcpRelay: bind },
    } as unknown as Parameters<typeof ready>[1]);
    return pair;
  }
  attach('one', 'old', 4);
  expect(bind).not.toHaveBeenCalled();
  expect(relay.isBound('one')).toBe(false);

  const first = attach('one', 'daemon');
  expect(relay.isBound('one')).toBe(false);
  await vi.waitFor(() => expect(relay.isBound('one')).toBe(true));
  expect(relay.supportsRestrictedWorktree('one')).toBe(false);
  expect(server.remoteController).toHaveBeenCalledWith(hostRef('remote', 'one'));
  const rpc = connect(first.right);
  onTestFinished(() => rpc.dispose());
  expect(
    await client(mcpRelayContract, rpc).request({
      authorization: 'Bearer test',
      method: 'POST',
      body: 'request',
    })
  ).toEqual({ status: 200, body: 'request' });
  const proof = bind.mock.calls[0][0].proof;
  expect(proof).toMatch(/^[a-f0-9]{64}$/);
  server.revokeHost.mockClear();
  first.disconnect();
  invalidate({ connectionId: 'one', reason: 'connection-lost' });
  expect(relay.isBound('one')).toBe(false);
  attach('one', 'daemon');
  expect(bind.mock.calls[1][0].proof).toBe(proof);
  expect(server.revokeHost).not.toHaveBeenCalled();
  attach('two', 'daemon');
  expect(bind.mock.calls[2][0].proof).not.toBe(proof);

  attach('one', 'replacement');
  expect(server.revokeHost).toHaveBeenCalledWith(hostRef('remote', 'one'));
  const replacement = bind.mock.calls[3][0].proof;
  expect(replacement).not.toBe(proof);
  invalidate({ connectionId: 'one', reason: 'machine-mutation' });
  attach('one', 'replacement', 8);
  await vi.waitFor(() => expect(relay.isBound('one')).toBe(true));
  expect(relay.supportsRestrictedWorktree('one')).toBe(false);
  attach('one', 'replacement', 8, true);
  await vi.waitFor(() => expect(relay.supportsRestrictedWorktree('one')).toBe(true));
  expect(bind.mock.calls[4][0].proof).not.toBe(replacement);
  relay.dispose();
  await Promise.resolve();
  expect(relay.isBound('one')).toBe(false);
});
