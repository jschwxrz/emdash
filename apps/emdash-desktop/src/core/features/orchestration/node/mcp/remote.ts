import { randomBytes } from 'node:crypto';
import { hostRef } from '@emdash/core/primitives/host/api';
import { serve, type WireTransport } from '@emdash/wire/rpc';
import type { Hosts } from '@core/services/hosts/node/hosts';
import type { EmdashMcpServer } from './http-server';

type Binding = {
  active: boolean;
  restrictedWorktrees: boolean;
  daemonId: string;
  proof: string;
  peer: WireTransport;
  stop: () => void;
};

// A reconnect replaces the physical channel under the same logical client.
// Only the same desktop process, machine identity and daemon reuse a proof.
export function bindRemoteMcp(
  hosts: Pick<Hosts, 'onReady' | 'onInvalidate'>,
  server: Pick<EmdashMcpServer, 'remoteController' | 'revokeHost'>
) {
  const bindings = new Map<string, Binding>();
  function retire(id: string) {
    bindings.get(id)?.stop();
    bindings.delete(id);
    server.revokeHost(hostRef('remote', id));
  }
  const invalidate = hosts.onInvalidate(({ connectionId, reason }) => {
    if (reason === 'machine-mutation') retire(connectionId);
  });
  const ready = hosts.onReady((id, attachment) => {
    const handshake = attachment.currentHandshake();
    const peer = attachment.callbackTransport?.();
    if (!handshake || handshake.agreedMinor < 5 || !peer) return retire(id);
    const daemonId = handshake.server.daemonId;
    if (bindings.get(id)?.daemonId !== daemonId) retire(id);
    const old = bindings.get(id);
    if (old?.peer === peer) return;
    old?.stop();
    const proof = old?.proof ?? randomBytes(32).toString('hex');
    const stop = serve(
      {
        ...peer,
        onMessage: (fn) =>
          peer.onMessage((msg) => {
            if (msg.kind === 'call' || msg.kind === 'cancel') fn(msg);
          }),
      },
      server.remoteController(hostRef('remote', id))
    );
    let disconnected = false;
    const disconnect = peer.onDisconnect(() => {
      disconnected = true;
      binding.active = false;
    });
    const binding: Binding = {
      daemonId,
      proof,
      peer,
      active: false,
      restrictedWorktrees: handshake.server.capabilities?.restrictedWorktrees === true,
      stop: () => {
        disconnect();
        stop();
      },
    };
    bindings.set(id, binding);
    void attachment.client
      .bindMcpRelay({ proof }, { timeoutMs: 5000 })
      .catch(() => false)
      .then((ok) => {
        if (bindings.get(id) !== binding) return;
        // A dropped bind response must not discard the only proof the
        // still-running daemon will accept on the next channel.
        if (ok && !disconnected && attachment.callbackTransport?.() === peer) binding.active = true;
      });
  });
  return {
    isBound: (id: string) => bindings.get(id)?.active === true,
    supportsRestrictedWorktree: (id: string) => {
      const binding = bindings.get(id);
      return !!binding?.active && binding.restrictedWorktrees;
    },
    dispose: () => {
      ready();
      invalidate();
      for (const id of bindings.keys()) retire(id);
    },
  };
}
