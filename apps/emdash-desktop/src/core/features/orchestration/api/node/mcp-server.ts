import type { HostRef } from '@emdash/core/primitives/host/api';

export const EMDASH_MCP_SERVER_NAME = 'emdash';
export const EMDASH_MCP_HTTP_PATH = '/mcp';

export type McpSessionScope = Readonly<{
  hostRef: HostRef;
  projectId: string;
  taskId: string;
  conversationId: string;
  providerId: string;
  runtime: 'acp' | 'pty';
  workspaceId?: string;
  workspacePath?: string;
}>;

export type McpRequestContext = Readonly<{
  sourceHostRef: HostRef;
  signal?: AbortSignal;
}>;
