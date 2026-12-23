import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { resolve } from 'node:path';
import { formatHostRef, hostRef, LOCAL_HOST_REF } from '@emdash/core/primitives/host/api';
import { activationMcpContract } from '@emdash/core/primitives/mcp/api';
import type { HostDependencySnapshot } from '@emdash/core/services/host-dependencies/node';
import { mcpRelayContract } from '@emdash/core/workspace-server';
import { deferred } from '@emdash/shared/testing';
import { createTestWire } from '@emdash/wire/testing';
import { openFixture } from '@tooling/utils/db';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { createConversationRegistry } from '@core/features/conversations/api/node/registry';
import { DEFAULT_EMDASH_MCP_SETTINGS, type EmdashMcpSettings } from '../../api/settings';
import { EmdashMcpServer } from './http-server';

describe('EmdashMcpServer', () => {
  let fixture: Awaited<ReturnType<typeof openFixture>>;
  let server: EmdashMcpServer;
  let settings: EmdashMcpSettings;
  const probe = vi.fn<() => Promise<HostDependencySnapshot | undefined>>();
  let dependencySnapshot: HostDependencySnapshot | undefined;

  beforeEach(async () => {
    fixture = await openFixture('empty');
    settings = { enabled: true };
    dependencySnapshot = {
      dependencies: {
        codex: {
          status: 'available',
          candidates: [],
          installOptions: [],
          definition: { id: 'codex', category: 'agent' },
        },
        claude: {
          status: 'missing',
          candidates: [],
          installOptions: [],
          definition: { id: 'claude', category: 'agent' },
        },
      },
    } as unknown as HostDependencySnapshot;

    probe.mockReset().mockImplementation(async () => dependencySnapshot);
    server = new EmdashMcpServer({
      db: fixture.db,
      logger: {
        debug: vi.fn(),
        info: vi.fn(),
        warn: vi.fn(),
        error: vi.fn(),
      } as never,
      appVersion: '1.2.19-test',
      stdioBridge: resolve('../../packages/core/src/primitives/mcp/node/stdio.ts'),
      getSettings: async () => settings,
      getHostAvailability: (host) =>
        host.type === 'local'
          ? { kind: 'ready', generation: 1 }
          : { kind: 'unavailable', recovery: 'eligible' },
      getDependencySnapshot: probe,
    });
  });

  afterEach(async () => {
    await server.dispose();
    fixture.close();
  });

  function seedLiveConversation(suffix = '1', type: 'acp' | 'pty' = 'acp') {
    const projectId = `proj-${suffix}`;
    const workspaceId = `ws-${suffix}`;
    const taskId = `task-${suffix}`;
    const conversationId = `conv-${suffix}`;

    fixture.sqlite
      .prepare(`INSERT INTO projects (id, name) VALUES (?, ?)`)
      .run(projectId, `Project ${suffix}`);
    fixture.sqlite
      .prepare(
        `INSERT INTO workspaces (id, type, kind, location, path, observed_git) VALUES (?, 'local', 'worktree', 'local', ?, ?)`
      )
      .run(
        workspaceId,
        `/tmp/worktrees/task-${suffix}`,
        JSON.stringify({ v: 1, branch: `feat/task-${suffix}` })
      );
    fixture.sqlite
      .prepare(
        `INSERT INTO tasks (id, project_id, name, status, workspace_id, task_branch) VALUES (?, ?, ?, 'running', ?, ?)`
      )
      .run(taskId, projectId, `Task ${suffix}`, workspaceId, `feat/task-${suffix}`);
    createConversationRegistry(fixture.db).register({
      id: conversationId,
      projectId,
      taskId,
      title: `Conversation ${suffix}`,
      provider: 'codex',
      type,
      location: 'local',
      sshConnectionId: null,
    });

    return { projectId, workspaceId, taskId, conversationId };
  }

  async function register(suffix = '1') {
    const seeded = seedLiveConversation(suffix);
    const wire = createTestWire(activationMcpContract, server.controller);
    try {
      const input = {
        conversationId: seeded.conversationId,
        providerId: 'codex',
        cwd: '/tmp/worktrees/task-' + suffix,
      };
      const reg = await wire.client.acquire(input);
      if (!reg) throw new Error('Expected activation credential');
      await wire.client.accept({ credentialId: reg.credentialId });
      return { reg, seeded, input };
    } finally {
      await wire.dispose();
    }
  }

  it.each(['acp', 'pty'] as const)(
    'pins remote %s discovery and credentials to the live SSH workspace',
    async (runtime) => {
      const { conversationId } = seedLiveConversation('remote', runtime);
      fixture.sqlite.exec(`
      INSERT INTO ssh_connections(id,name,host,username) VALUES ('ssh-1','Build','build.invalid','dev');
      UPDATE workspaces SET type='project-ssh',location='remote',ssh_connection_id='ssh-1' WHERE id='ws-remote';
      UPDATE projects SET repository_workspace_id='ws-remote' WHERE id='proj-remote';
      UPDATE conversations SET location='remote',ssh_connection_id='ssh-1' WHERE id='conv-remote';
    `);
      const host = hostRef('remote', 'ssh-1');
      const wire = createTestWire(mcpRelayContract, server.remoteController(host));
      const other = createTestWire(
        mcpRelayContract,
        server.remoteController(hostRef('remote', 'ssh-2'))
      );
      const input = {
        conversationId,
        providerId: 'codex',
        cwd: '/tmp/worktrees/task-remote',
        runtime,
      };
      try {
        expect(await wire.client.acquire(input)).toBeNull();
        settings = { enabled: true, remote: true };
        expect(await server.acquire(input, runtime)).toBeNull();
        expect(await other.client.acquire(input)).toBeNull();
        expect(await wire.client.acquire({ ...input, cwd: '/wrong' })).toBeNull();
        const reg = await wire.client.acquire(input);
        if (!reg) throw new Error('registration missing');
        const request = {
          method: 'POST' as const,
          authorization: reg.authorization,
          body: JSON.stringify({
            jsonrpc: '2.0',
            id: 1,
            method: 'tools/call',
            params: { name: 'emdash_capabilities', arguments: {} },
          }),
        };
        const discovery = await wire.client.request({
          ...request,
          body: JSON.stringify({ jsonrpc: '2.0', id: 2, method: 'tools/list', params: {} }),
        });
        expect(JSON.parse(discovery.body).result.tools).toContainEqual(
          expect.objectContaining({ name: 'emdash_capabilities' })
        );
        const pending = await wire.client.request(request);
        expect(JSON.parse(pending.body).result.isError).toBe(true);
        expect(pending.body).not.toContain(conversationId);
        expect(probe).not.toHaveBeenCalled();
        await wire.client.lifecycle({ action: 'accept', credentialId: reg.credentialId });
        await other.client.lifecycle({ action: 'release', credentialId: reg.credentialId });
        expect((await other.client.request(request)).status).toBe(401);
        server.revokeRuntime(runtime);
        const response = await wire.client.request(request);
        expect(response.status).toBe(200);
        const data = JSON.parse(JSON.parse(response.body).result.content[0].text);
        expect(data.caller).toMatchObject({ runtime, hostRef: 'remote:ssh-1', conversationId });
        expect(probe).toHaveBeenCalledWith(host);
        fixture.sqlite.exec(
          "UPDATE conversations SET location='local',ssh_connection_id=NULL WHERE id='conv-remote'"
        );
        expect((await wire.client.request(request)).status).toBe(401);
      } finally {
        await wire.dispose();
        await other.dispose();
      }
    }
  );

  it('pins credentials to the requesting worker and only resets that runtime', async () => {
    const acp = await register();
    const pty = seedLiveConversation('2', 'pty');
    const wire = createTestWire(activationMcpContract, server.tuiController);
    try {
      expect(await wire.client.acquire(acp.input)).toBeNull();
      const input = {
        conversationId: pty.conversationId,
        providerId: 'codex',
        cwd: '/tmp/worktrees/task-2',
      };
      expect(await server.acquire(input)).toBeNull();
      const reg = await wire.client.acquire(input);
      if (!reg) throw new Error('Missing TUI registration');
      await wire.client.accept({ credentialId: reg.credentialId });
      server.revokeRuntime('acp');
      expect((await fetch(capabilitiesRequest(acp.reg))).status).toBe(401);
      const response = await fetch(capabilitiesRequest(reg));
      expect(response.status).toBe(200);
      const payload = (await response.json()) as { result: { content: { text: string }[] } };
      const info = JSON.parse(payload.result.content[0]!.text);
      expect(info.caller).toMatchObject({ conversationId: pty.conversationId, runtime: 'pty' });
      expect(info.providers).toContainEqual(
        expect.objectContaining({ id: 'amp', acpSupported: false, tuiMcp: true })
      );
      server.revokeRuntime('pty');
      expect((await fetch(capabilitiesRequest(reg))).status).toBe(401);
    } finally {
      await wire.dispose();
    }
  });

  it('proxies newline-delimited discovery through the real stdio child without exposing the bearer', async () => {
    const { reg } = await register();
    if (!reg.stdioBridge) throw new Error('Missing bridge');
    const child = spawn(process.execPath, [reg.stdioBridge], {
      env: {
        ELECTRON_RUN_AS_NODE: '1',
        EMDASH_MCP_AUTH: reg.authorization,
        EMDASH_MCP_URL: reg.url,
      },
      timeout: 5000,
    });
    let stdout = '',
      stderr = '';
    child.stdout.on('data', (chunk) => {
      stdout += chunk;
    });
    child.stderr.on('data', (chunk) => {
      stderr += chunk;
    });
    const closed = once(child, 'close');
    child.stdin.end(
      [
        {
          jsonrpc: '2.0',
          id: 1,
          method: 'initialize',
          params: {
            protocolVersion: '2025-03-26',
            capabilities: {},
            clientInfo: { name: 'test', version: '1' },
          },
        },
        { jsonrpc: '2.0', method: 'notifications/initialized' },
        { jsonrpc: '2.0', id: 2, method: 'tools/list', params: {} },
        {
          jsonrpc: '2.0',
          id: 3,
          method: 'tools/call',
          params: { name: 'emdash_capabilities', arguments: {} },
        },
      ]
        .map((message) => JSON.stringify(message))
        .join('\n') + '\n'
    );
    expect((await closed)[0], stderr).toBe(0);
    expect([stdout, stderr, ...child.spawnargs].join('')).not.toContain('emdash_mcp_');
    const replies = stdout
      .trim()
      .split('\n')
      .map((line) => JSON.parse(line));
    expect(replies.map((r) => r.id)).toEqual([1, 2, 3]);
    expect(replies[1].result.tools[0].name).toBe('emdash_capabilities');
    expect(JSON.parse(replies[2].result.content[0].text).caller.conversationId).toBe('conv-1');
  });

  it('defaults to opt-in and rejects mismatched launches before opening a listener', async () => {
    const { conversationId } = seedLiveConversation();
    const input = { conversationId, providerId: 'codex', cwd: '/tmp/worktrees/task-1' };
    settings = DEFAULT_EMDASH_MCP_SETTINGS;
    expect(await server.acquire(input)).toBeNull();
    settings = { enabled: true };
    expect(await server.acquire({ ...input, cwd: '/another' })).toBeNull();
    expect(await server.acquire({ ...input, providerId: 'other' })).toBeNull();
    expect(server.url).toBeNull();
  });

  it('rejects expired activations after a settings or worker reset', async () => {
    const { reg } = await register();
    server.revokeAll();
    const response = await fetch(reg.url, {
      method: 'POST',
      headers: { Authorization: reg.authorization },
    });
    expect(response.status).toBe(401);
  });

  it('rejects a credential if the workspace identity changes', async () => {
    const { reg, seeded } = await register();
    fixture.sqlite
      .prepare('UPDATE workspaces SET path = ? WHERE id = ?')
      .run('/tmp/moved', seeded.workspaceId);
    const response = await fetch(reg.url, {
      method: 'POST',
      headers: { Authorization: reg.authorization },
    });
    expect(response.status).toBe(401);
  });

  it('reports unknown availability while the local probe is incomplete', async () => {
    const { reg } = await register();
    dependencySnapshot = { ...dependencySnapshot!, dependencies: {} };
    const response = await fetch(capabilitiesRequest(reg));
    const result = (await response.json()) as { result: { content: { text: string }[] } };
    const providers = JSON.parse(result.result.content[0]!.text).providers;
    expect(providers).toContainEqual(
      expect.objectContaining({
        id: 'codex',
        status: 'unknown',
        acpPermissions: {
          runtimeModes: ['approval-required', 'auto-accept-edits', 'auto', 'full-access'],
          plan: true,
          confirmEachPrompt: false,
        },
      })
    );
    expect(providers).toContainEqual(
      expect.objectContaining({
        id: 'hermes',
        acpPermissions: {
          runtimeModes: ['approval-required'],
          plan: false,
          confirmEachPrompt: false,
          promptConfirmation: 'restricted-or-explicit-approval',
          inheritedFullAccess: {
            edits: 'session',
            commands: 'provider',
            confirmEachPrompt: false,
            requiresVerifiedEditPolicy: true,
          },
        },
      })
    );
    expect(providers).toContainEqual(
      expect.objectContaining({
        id: 'opencode',
        acpPermissions: {
          runtimeModes: ['approval-required'],
          plan: false,
          confirmEachPrompt: false,
          promptConfirmation: 'restricted-or-explicit-approval',
        },
      })
    );
  });

  function capabilitiesRequest(reg: { url: string; authorization: string }) {
    return new Request(reg.url, {
      method: 'POST',
      headers: { Authorization: reg.authorization, 'Content-Type': 'application/json' },
      body: JSON.stringify({
        jsonrpc: '2.0',
        id: 1,
        method: 'tools/call',
        params: { name: 'emdash_capabilities', arguments: {} },
      }),
    });
  }

  it('stops waiting when the caller disconnects during discovery', async () => {
    const { reg } = await register();
    const started = deferred();
    const pending = deferred<HostDependencySnapshot | undefined>();
    probe.mockImplementationOnce(() => {
      started.resolve();
      return pending.promise;
    });
    const controller = new AbortController();
    const result = server.handleMcpRequest(capabilitiesRequest(reg), {
      sourceHostRef: LOCAL_HOST_REF,
      signal: controller.signal,
    });
    try {
      await started.promise;
      controller.abort();
      await expect(result).rejects.toMatchObject({ name: 'AbortError' });
    } finally {
      pending.resolve(undefined);
    }
  });

  it('bounds the discovery response before returning it to a caller', async () => {
    const { reg, seeded } = await register();
    fixture.sqlite
      .prepare('UPDATE tasks SET name = ? WHERE id = ?')
      .run('x'.repeat(1024 * 1024), seeded.taskId);
    const response = await fetch(capabilitiesRequest(reg));
    expect(response.status).toBe(500);
    expect(await response.text()).toContain('Response exceeds maximum size');
  });

  it('bounds HTTP bodies and checks auth before reading them', async () => {
    const { reg } = await register();
    const body = 'a'.repeat(4 * 1024 * 1024 + 1);
    const response = await server.handleMcpRequest(new Request(reg.url, { method: 'POST', body }), {
      sourceHostRef: LOCAL_HOST_REF,
    });
    expect(response.status).toBe(401);
    const large = await fetch(reg.url, {
      method: 'POST',
      headers: { Authorization: reg.authorization },
      body,
    });
    expect(large.status).toBe(413);
  });

  it('rejects requests carrying an Origin header before authentication', async () => {
    const endpoint = await server.ensureStarted();
    const response = await fetch(endpoint, {
      method: 'POST',
      headers: {
        Origin: 'https://evil.example',
        'Content-Type': 'application/json',
      },
      body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'initialize', params: {} }),
    });
    expect(response.status).toBe(403);
  });

  it('rejects unsupported HTTP methods, unknown paths, and missing/invalid bearer tokens', async () => {
    const endpoint = await server.ensureStarted();

    const wrongPath = await fetch(endpoint.replace('/mcp', '/other'), { method: 'POST' });
    expect(wrongPath.status).toBe(404);

    const getRes = await fetch(endpoint, { method: 'GET' });
    expect(getRes.status).toBe(405);
    expect(getRes.headers.get('allow')).toBe('POST, DELETE');

    const missingAuth = await fetch(endpoint, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'tools/list' }),
    });
    expect(missingAuth.status).toBe(401);

    const badAuth = await fetch(endpoint, {
      method: 'POST',
      headers: {
        Authorization: 'Bearer not-a-real-token',
        'Content-Type': 'application/json',
      },
      body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'tools/list' }),
    });
    expect(badAuth.status).toBe(401);
  });

  it('serves initialize, tools/list, emdash_capabilities, and DELETE over loopback HTTP', async () => {
    fixture.sqlite
      .prepare(
        "INSERT INTO ssh_connections (id, name, host, username) VALUES ('private-id', 'private-name', 'private-host', 'owner')"
      )
      .run();
    const { reg, seeded } = await register();
    expect(reg.url).toMatch(/^http:\/\/127\.0\.0\.1:\d+\/mcp$/);
    const authHeader = reg.authorization;
    expect(authHeader).toMatch(/^Bearer /);

    const initRes = await fetch(reg.url, {
      method: 'POST',
      headers: {
        Authorization: authHeader,
        'Content-Type': 'application/json',
        Accept: 'application/json',
      },
      body: JSON.stringify({
        jsonrpc: '2.0',
        id: 1,
        method: 'initialize',
        params: {
          protocolVersion: '2025-03-26',
          capabilities: {},
          clientInfo: { name: 'test-agent', version: '1.0.0' },
        },
      }),
    });
    expect(initRes.status).toBe(200);
    const initJson = (await initRes.json()) as {
      result: { serverInfo: { name: string; version: string } };
    };
    expect(initJson.result.serverInfo).toEqual({ name: 'emdash', version: '1.2.19-test' });

    const listRes = await fetch(reg.url, {
      method: 'POST',
      headers: {
        Authorization: authHeader,
        'Content-Type': 'application/json',
        Accept: 'application/json, text/event-stream',
      },
      body: JSON.stringify({
        jsonrpc: '2.0',
        id: 2,
        method: 'tools/list',
        params: {},
      }),
    });
    expect(listRes.status).toBe(200);
    const listJson = (await listRes.json()) as {
      result: { tools: Array<{ name: string }> };
    };
    expect(listJson.result.tools.map((tool) => tool.name)).toEqual([
      'emdash_capabilities',
      'list_projects',
      'list_tasks',
      'get_task_diff',
      'read_conversation',
      'get_conversation_status',
      'start_conversation',
      'send_message',
      'cancel_conversation',
      'create_task',
      'rename_task',
    ]);

    const callRes = await fetch(reg.url, {
      method: 'POST',
      headers: {
        Authorization: authHeader,
        'Content-Type': 'application/json',
        Accept: 'application/json, text/event-stream',
      },
      body: JSON.stringify({
        jsonrpc: '2.0',
        id: 3,
        method: 'tools/call',
        params: {
          name: 'emdash_capabilities',
          arguments: {},
        },
      }),
    });
    expect(callRes.status).toBe(200);
    const callJson = (await callRes.json()) as {
      result: { content: Array<{ type: string; text: string }> };
    };
    const payload = JSON.parse(callJson.result.content[0]!.text) as {
      caller: Record<string, unknown>;

      hosts: Array<{ hostRef: string; availability: string }>;
      providers: Array<{ id: string; installed: boolean | null }>;
    };
    expect(payload.caller).toMatchObject({
      projectId: seeded.projectId,
      projectName: 'Project 1',
      taskId: seeded.taskId,
      taskName: 'Task 1',
      conversationId: seeded.conversationId,
      providerId: 'codex',
      hostRef: formatHostRef(LOCAL_HOST_REF),
      workspacePath: '/tmp/worktrees/task-1',
      branch: 'feat/task-1',
    });
    expect(payload.hosts).toHaveLength(1);
    expect(JSON.stringify(payload)).not.toContain('private-');
    expect(payload.hosts[0]).toMatchObject({
      hostRef: formatHostRef(LOCAL_HOST_REF),
      availability: 'ready',
    });
    expect(
      payload.providers.filter((provider) => provider.installed).map((provider) => provider.id)
    ).toEqual(['codex']);

    const deleteRes = await fetch(reg.url, {
      method: 'DELETE',
      headers: {
        Authorization: authHeader,
      },
    });
    expect(deleteRes.status).toBe(200);
  });

  it('enforces host pinning on handleMcpRequest, settings disablement, and archived task revocation', async () => {
    const { reg, input, seeded } = await register('2');
    const authHeader = reg.authorization;

    // Presenting a local token via a remote sourceHostRef fails closed with 401.
    const wrongHostResponse = await server.handleMcpRequest(
      new Request(reg.url, {
        method: 'POST',
        headers: {
          Authorization: authHeader,
          'Content-Type': 'application/json',
        },
        body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'tools/list', params: {} }),
      }),
      { sourceHostRef: hostRef('remote', 'ssh-1') }
    );
    expect(wrongHostResponse.status).toBe(401);

    // Disabling the built-in MCP server returns 503 and prevents new session injection.
    settings = { ...settings, enabled: false };
    const disabledRes = await fetch(reg.url, {
      method: 'POST',
      headers: {
        Authorization: authHeader,
        'Content-Type': 'application/json',
      },
      body: JSON.stringify({ jsonrpc: '2.0', id: 2, method: 'tools/list', params: {} }),
    });
    expect(disabledRes.status).toBe(503);
    expect(await server.acquire(input)).toBeNull();
    settings = { enabled: true };
    const next = await server.acquire(input);
    if (!next) throw new Error('Expected new registration');
    fixture.sqlite
      .prepare(`UPDATE tasks SET archived_at = CURRENT_TIMESTAMP WHERE id = ?`)
      .run(seeded.taskId);

    const archivedRes = await fetch(next.url, {
      method: 'POST',
      headers: {
        Authorization: next.authorization,
        'Content-Type': 'application/json',
      },
      body: JSON.stringify({ jsonrpc: '2.0', id: 3, method: 'tools/list', params: {} }),
    });
    expect(archivedRes.status).toBe(401);
  });
});
