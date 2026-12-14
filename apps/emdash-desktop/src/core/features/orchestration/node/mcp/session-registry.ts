import crypto from 'node:crypto';
import { formatHostRef, hostRefEquals, type HostRef } from '@emdash/core/primitives/host/api';
import type { McpSessionScope } from '../../api/node/mcp-server';

export const DEFAULT_MCP_CREDENTIAL_IDLE_TTL_MS = 24 * 60 * 60 * 1000;

export type McpCredentialEntry = {
  readonly credentialId: string;
  readonly tokenHash: string;
  readonly scope: McpSessionScope;
  readonly createdAt: number;
  pending: boolean;
  lastUsedAt: number;
};

export type IssuedMcpCredential = Readonly<{
  credentialId: string;
  token: string;
  scope: McpSessionScope;
}>;

export type ResolveMcpCredentialResult =
  | { readonly ok: true; readonly entry: McpCredentialEntry }
  | { readonly ok: false; readonly reason: 'unknown' | 'expired' | 'host_mismatch' };

export type McpSessionRegistryOptions = Readonly<{
  idleTtlMs?: number;
  clock?: () => number;
}>;

/**
 * In-memory registry for per-ACP-session bearer credentials.
 *
 * Raw tokens are returned once at issue time and indexed solely by their SHA-256 hex digest.
 * Each credential is pinned to the host it was issued for so a token minted for one host
 * cannot be replayed over another host's transport.
 */
export class McpSessionRegistry {
  private readonly idleTtlMs: number;
  private readonly clock: () => number;
  private readonly byTokenHash = new Map<string, McpCredentialEntry>();
  private readonly byCredentialId = new Map<string, McpCredentialEntry>();
  private readonly byConversationId = new Map<string, Set<string>>();

  constructor(options: McpSessionRegistryOptions = {}) {
    this.idleTtlMs = options.idleTtlMs ?? DEFAULT_MCP_CREDENTIAL_IDLE_TTL_MS;
    this.clock = options.clock ?? (() => Date.now());
  }

  get size(): number {
    return this.byTokenHash.size;
  }

  issue(scope: McpSessionScope): IssuedMcpCredential {
    const credentialId = crypto.randomUUID();
    const token = 'emdash_mcp_' + crypto.randomBytes(32).toString('base64url');
    const tokenHash = hashBearerToken(token);
    const now = this.clock();

    const entry: McpCredentialEntry = {
      credentialId,
      tokenHash,
      scope,
      pending: true,
      createdAt: now,
      lastUsedAt: now,
    };

    // One candidate and one accepted activation at most. A failed replacement
    // must not disrupt an already running session.
    this.pruneExpired();
    for (const id of this.byConversationId.get(scope.conversationId) ?? []) {
      if (this.byCredentialId.get(id)?.pending) this.revokeCredential(id);
    }
    this.byTokenHash.set(tokenHash, entry);
    this.byCredentialId.set(credentialId, entry);

    let ids = this.byConversationId.get(scope.conversationId);
    if (!ids) {
      ids = new Set();
      this.byConversationId.set(scope.conversationId, ids);
    }
    ids.add(credentialId);

    return { credentialId, token, scope: entry.scope };
  }

  resolve(token: string, sourceHostRef: HostRef): ResolveMcpCredentialResult {
    if (!token) return { ok: false, reason: 'unknown' };
    const tokenHash = hashBearerToken(token);
    const entry = this.byTokenHash.get(tokenHash);
    if (!entry) return { ok: false, reason: 'unknown' };

    const now = this.clock();
    if (this.expired(entry, now)) {
      this.revokeCredential(entry.credentialId);
      return { ok: false, reason: 'expired' };
    }

    if (formatHostRef(entry.scope.hostRef) !== formatHostRef(sourceHostRef)) {
      return { ok: false, reason: 'host_mismatch' };
    }

    entry.lastUsedAt = now;
    return { ok: true, entry };
  }

  private expired(entry: McpCredentialEntry, now: number): boolean {
    return (
      now - entry.lastUsedAt >= this.idleTtlMs ||
      (entry.pending && now - entry.createdAt >= 120_000)
    );
  }

  pruneExpired(): void {
    const now = this.clock();
    for (const entry of this.byCredentialId.values()) {
      if (this.expired(entry, now)) this.revokeCredential(entry.credentialId);
    }
  }

  accept(credentialId: string): void {
    const entry = this.byCredentialId.get(credentialId);
    if (!entry?.pending || !this.touch(credentialId)) return;
    entry.pending = false;
    for (const id of this.byConversationId.get(entry.scope.conversationId) ?? []) {
      if (id !== credentialId) this.revokeCredential(id);
    }
  }

  touch(credentialId: string): boolean {
    const entry = this.byCredentialId.get(credentialId);
    if (!entry) return false;
    const now = this.clock();
    if (this.expired(entry, now)) {
      this.revokeCredential(credentialId);
      return false;
    }
    entry.lastUsedAt = now;
    return true;
  }

  revokeCredential(credentialId: string): boolean {
    const entry = this.byCredentialId.get(credentialId);
    if (!entry) return false;
    this.byCredentialId.delete(credentialId);
    this.byTokenHash.delete(entry.tokenHash);
    const ids = this.byConversationId.get(entry.scope.conversationId);
    if (ids) {
      ids.delete(credentialId);
      if (ids.size === 0) this.byConversationId.delete(entry.scope.conversationId);
    }
    return true;
  }

  revokeByConversation(conversationId: string): number {
    const ids = this.byConversationId.get(conversationId);
    if (!ids) return 0;
    const toRevoke = [...ids];
    for (const credentialId of toRevoke) {
      this.revokeCredential(credentialId);
    }
    return toRevoke.length;
  }

  owns(id: string, host: HostRef) {
    const entry = this.byCredentialId.get(id);
    return !!entry && hostRefEquals(entry.scope.hostRef, host);
  }

  revokeHost(host: HostRef) {
    for (const entry of this.byCredentialId.values()) {
      if (hostRefEquals(entry.scope.hostRef, host)) this.revokeCredential(entry.credentialId);
    }
  }

  revokeRuntime(runtime: McpSessionScope['runtime']): void {
    for (const entry of this.byCredentialId.values()) {
      if (entry.scope.runtime === runtime && entry.scope.hostRef.type === 'local')
        this.revokeCredential(entry.credentialId);
    }
  }

  revokeAll(): void {
    this.byTokenHash.clear();
    this.byCredentialId.clear();
    this.byConversationId.clear();
  }
}

export function hashBearerToken(token: string): string {
  return crypto.createHash('sha256').update(token).digest('hex');
}
