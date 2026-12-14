import { createHash } from 'node:crypto';
import { once } from 'node:events';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { fileURLToPath } from 'node:url';
import { activationMcpContract } from '@emdash/core/primitives/mcp/api';
import { mcpRelayContract } from '@emdash/core/workspace-server';
import {
  client,
  connect,
  createController,
  type ContractClient,
  type WireTransport,
} from '@emdash/wire/rpc';

type Runtime = 'acp' | 'pty';
type Channel = {
  client: ContractClient<typeof mcpRelayContract>;
  close: () => void;
};
type Owner = {
  channel?: Channel;
  pending: number;
  connected: Set<() => void>;
};
type Registration = {
  owner: Owner;
  runtime: Runtime;
  hash: string;
  credentialId: string;
  expires: number;
  pendingAccept: boolean;
};

const digest = (value: string) => createHash('sha256').update(value).digest('hex');
const idleMs = 24 * 60 * 60_000;

// A desktop owns a route by proof of possession across SSH reconnects. A request
// already handed to a physical channel can never move to its replacement.
export class McpRelay {
  private readonly generations = { acp: 0, pty: 0 };
  private readonly owners = new Map<string, Owner>();
  private readonly peers = new Map<WireTransport, Owner>();
  private readonly launches = new Map<string, { owner?: Owner; count: number }>();
  private readonly registrations = new Map<string, Registration>();
  private readonly tokens = new Map<string, Registration>();
  private readonly server = createServer((req, res) => {
    void this.forward(req, res).catch(() => {
      if (!res.headersSent) res.writeHead(503, { 'Retry-After': '2', Connection: 'close' });
      res.end();
    });
  });
  private listening?: Promise<void>;
  private disposed = false;
  private pending = 0;
  private readonly sweep = setInterval(() => this.prune(), 60_000).unref();

  constructor() {
    this.server.maxConnections = 64;
    this.server.headersTimeout = 10_000;
    this.server.requestTimeout = 30_000;
  }

  bind(peer: WireTransport | undefined, proof: string) {
    if (!peer || this.disposed) return false;
    const key = digest(proof);
    const previous = this.owners.get(key);
    if (this.peers.has(peer)) return !!previous && this.peers.get(peer) === previous;
    if (!previous && this.owners.size >= 64) return false;
    const owner: Owner = previous ?? { pending: 0, connected: new Set() };
    // Only replies to reverse calls belong to this client. Normal desktop
    // calls and all subscriptions stay with the workspace controller.
    const connection = connect({
      post: (msg) => peer.post(msg),
      onDisconnect: (fn) => peer.onDisconnect(fn),
      onMessage: (fn) =>
        peer.onMessage((msg) => {
          if (msg.kind === 'result') fn(msg);
        }),
    });
    owner.channel?.close();
    const disconnect = peer.onDisconnect(() => channel.close());
    const channel: Channel = {
      client: client(mcpRelayContract, connection),
      close: () => {
        disconnect();
        this.peers.delete(peer);
        if (owner.channel === channel) owner.channel = undefined;
        connection.dispose();
      },
    };
    owner.channel = channel;
    this.owners.set(key, owner);
    this.peers.set(peer, owner);
    for (const resume of owner.connected) resume();
    return true;
  }

  async launch<T>(
    peer: WireTransport | undefined,
    runtime: Runtime,
    id: string,
    run: () => Promise<T>
  ) {
    const key = runtime + '/' + id;
    const owner = peer && this.peers.get(peer);
    const claim = this.launches.get(key) ?? { owner, count: 0 };
    // Concurrent activation attempts from different desktops cannot claim
    // each other's worker callback.
    if (claim.owner !== owner) claim.owner = undefined;
    this.launches.set(key, claim);
    claim.count++;
    try {
      return await run();
    } finally {
      if (--claim.count === 0) this.launches.delete(key);
    }
  }

  worker(runtime: Runtime) {
    const lifecycle = async (credentialId: string, action: 'release' | 'accept' | 'touch') => {
      const entry = this.registrations.get(credentialId);
      if (!entry || entry.runtime !== runtime) return;
      if (action === 'release' || entry.expires <= Date.now()) {
        this.remove(entry);
        action = 'release';
      } else {
        entry.expires = Date.now() + idleMs;
        if (action === 'accept') entry.pendingAccept = true;
      }
      const channel = entry.owner.channel;
      if (!channel) return;
      await channel.client.lifecycle({ action, credentialId }, { timeoutMs: 2500 });
      if (action === 'accept') entry.pendingAccept = false;
    };
    return createController(activationMcpContract, {
      acquire: async (input, meta) => {
        const generation = this.generations[runtime];
        const key = runtime + '/' + input.conversationId;
        const claim = this.launches.get(key);
        const owner = claim?.owner;
        const channel = owner?.channel;
        if (!owner || !channel || this.registrations.size >= 1024) return null;
        const registration = await channel.client.acquire(
          { ...input, runtime },
          { signal: meta.signal, timeoutMs: 2400 }
        );
        if (!registration || this.disposed || claim?.owner !== owner || channel !== owner.channel)
          return null;
        this.listening ??= this.listen();
        await this.listening;
        const addr = this.server.address();
        if (
          !addr ||
          typeof addr === 'string' ||
          this.disposed ||
          meta.signal?.aborted ||
          generation !== this.generations[runtime] ||
          this.registrations.size >= 1024 ||
          this.launches.get(key) !== claim ||
          claim?.owner !== owner ||
          owner.channel !== channel
        )
          return null;
        const { credentialId, authorization } = registration;
        const hash = digest(authorization);
        if (this.tokens.has(hash) || this.registrations.has(credentialId)) return null;
        const entry = {
          owner,
          runtime,
          credentialId,
          hash,
          pendingAccept: false,
          expires: Date.now() + 120_000,
        };
        this.tokens.set(hash, entry);
        this.registrations.set(credentialId, entry);
        return {
          ...registration,
          url: 'http://127.0.0.1:' + addr.port + '/mcp',
          stdioBridge: fileURLToPath(new URL('./mcp-stdio.mjs', import.meta.url)),
        };
      },
      accept: ({ credentialId }) => lifecycle(credentialId, 'accept'),
      touch: ({ credentialId }) => lifecycle(credentialId, 'touch'),
      release: ({ credentialId }) => lifecycle(credentialId, 'release'),
    });
  }

  private async listen() {
    try {
      this.server.listen(0, '127.0.0.1');
      await once(this.server, 'listening');
    } catch (error) {
      this.listening = undefined;
      throw error;
    }
  }

  private async forward(req: IncomingMessage, res: ServerResponse) {
    const { method, headers } = req;
    const reject = (status: number) => {
      res.writeHead(status, { Connection: 'close' });
      res.end();
    };
    if (req.url !== '/mcp') return reject(404);
    if (headers.origin !== undefined) return reject(403);
    if (method !== 'POST' && method !== 'DELETE') return reject(405);
    const authorization = headers.authorization;
    const entry = authorization && this.tokens.get(digest(authorization));
    if (!entry || !authorization || entry.expires <= Date.now()) return reject(401);
    const { owner } = entry;
    if (this.pending >= 32 || owner.pending >= 8) return reject(503);
    this.pending++;
    owner.pending++;
    const abort = new AbortController();
    res.once('close', () => abort.abort());
    const deadline = setTimeout(() => res.destroy(), 120_000).unref();
    try {
      const chunks: Buffer[] = [];
      let bytes = 0;
      for await (const chunk of req) {
        bytes += chunk.length;
        if (bytes > 1024 * 1024) return reject(413);
        chunks.push(chunk);
      }
      if (!owner.channel) {
        // Only undispatched requests may wait briefly for a proven rebind.
        await new Promise<void>((resolve) => {
          const resume = () => {
            owner.connected.delete(resume);
            abort.signal.removeEventListener('abort', resume);
            clearTimeout(timer);
            resolve();
          };
          const timer = setTimeout(resume, 2500);
          owner.connected.add(resume);
          abort.signal.addEventListener('abort', resume, { once: true });
        });
      }
      const channel = owner.channel;
      if (!channel || this.tokens.get(entry.hash) !== entry || abort.signal.aborted)
        return reject(503);
      // A worker can finish initialization while SSH is down. Acceptance is
      // idempotent and only valid for the original, unexpired credential.
      if (entry.pendingAccept) {
        await channel.client.lifecycle(
          { action: 'accept', credentialId: entry.credentialId },
          { timeoutMs: 2500, signal: abort.signal }
        );
        entry.pendingAccept = false;
        if (channel !== owner.channel || this.tokens.get(entry.hash) !== entry) return reject(503);
      }
      const version = headers['mcp-protocol-version'];
      const reply = await channel.client.request(
        {
          method,
          authorization,
          body: Buffer.concat(chunks).toString('utf8'),
          protocolVersion: typeof version === 'string' ? version : undefined,
        },
        { signal: abort.signal, timeoutMs: 115_000 }
      );
      if (
        channel !== owner.channel ||
        abort.signal.aborted ||
        this.tokens.get(entry.hash) !== entry
      )
        return reject(503);
      if (reply.status === 401 || reply.status === 503) this.remove(entry);
      else if (reply.status < 300) entry.expires = Date.now() + idleMs;
      res.writeHead(reply.status, { 'Content-Type': 'application/json' });
      res.end(reply.body);
    } finally {
      clearTimeout(deadline);
      owner.pending--;
      this.pending--;
    }
  }

  private remove(entry: Registration) {
    this.registrations.delete(entry.credentialId);
    this.tokens.delete(entry.hash);
  }

  revoke(runtime: Runtime) {
    this.generations[runtime]++;
    for (const entry of this.registrations.values())
      if (entry.runtime === runtime) this.remove(entry);
  }

  private prune() {
    for (const entry of this.registrations.values())
      if (entry.expires <= Date.now()) this.remove(entry);
    const active = new Set([...this.registrations.values()].map((entry) => entry.owner));
    for (const [key, owner] of this.owners) {
      if (!owner.channel && !owner.pending && !active.has(owner)) this.owners.delete(key);
    }
  }

  dispose() {
    this.disposed = true;
    clearInterval(this.sweep);
    for (const owner of this.owners.values()) {
      owner.channel?.close();
      for (const resume of owner.connected) resume();
    }
    this.owners.clear();
    this.registrations.clear();
    this.tokens.clear();
    this.server.close();
    this.server.closeAllConnections();
  }
}
