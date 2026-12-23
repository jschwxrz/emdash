import { randomUUID } from 'node:crypto';
import { ok } from '@emdash/shared';
import { describe, expect, it, vi } from 'vitest';
import { FakeAcpAgent, makeAcpHarness, makeStartInput } from '#runtimes/acp/node/acp-test-support';
import { createMemorySessionIntentStore } from '#services/session-intents/api';
import { AcpRuntime } from './runtime';

function fixture({
  http = true,
  safe = true,
  stdioBridge,
  compatibility = false,
  nativeServer,
}: {
  http?: boolean;
  safe?: boolean;
  stdioBridge?: string;
  compatibility?: boolean;
  nativeServer?: string;
} = {}) {
  const agent = new FakeAcpAgent();
  agent.initialize.mockResolvedValue({
    protocolVersion: 1,
    agentCapabilities: { loadSession: true, mcpCapabilities: { http } },
  });
  const activationMcp = {
    acquire: vi.fn(async () => ({
      credentialId: randomUUID(),
      stdioBridge,
      url: 'http://127.0.0.1:10001/mcp',
      authorization: 'Bearer emdash_mcp_' + 'a'.repeat(43),
    })),
    accept: vi.fn(async (_key: { credentialId: string }) => {}),
    release: vi.fn(async () => {}),
    touch: vi.fn(async () => {}),
  };
  const intents = createMemorySessionIntentStore();
  const h = makeAcpHarness({
    intents,
    activationMcp,
    mcp: nativeServer
      ? { agentLoadsConfig: true, servers: [{ name: nativeServer, command: 'user-server' }] }
      : undefined,
    acpBehavior: {
      supportsPrivateMcpHeaders: safe,
      canDeliverPrivateMcp: compatibility ? async () => false : undefined,
      buildSpawn: () => ({ command: '/fake/node', args: ['adapter'], env: {} }),
      connect: agent.behavior.connect,
    },
  });
  const runtime = new AcpRuntime(h.deps);
  return { runtime, agent, activationMcp, intents, host: h.deps.agentHost, harness: h };
}

describe('activation-scoped MCP delivery', () => {
  it.each(['direct', 'attach', 'queued', 'fresh', 'resume'])(
    'delivers on %s and revokes on teardown',
    async (path) => {
      const { runtime, agent, activationMcp, intents } = fixture();
      const input = makeStartInput({
        ...(path === 'queued' ? { initialQueue: [{ text: 'review' }] } : {}),
        ...(path === 'resume' ? { sessionId: 'existing' } : {}),
      });
      try {
        if (path !== 'direct') expect((await runtime.attachSession(input)).success).toBe(true);
        expect(activationMcp.acquire).not.toHaveBeenCalled();
        expect(
          (await runtime.startSession(input, path === 'fresh' ? 'fresh' : 'resume')).success
        ).toBe(true);
        const request =
          path === 'resume'
            ? agent.loadSession.mock.calls[0]?.[0]
            : agent.newSession.mock.calls[0]?.[0];
        expect(request.mcpServers).toEqual([
          {
            name: 'emdash',
            type: 'http',
            url: 'http://127.0.0.1:10001/mcp',
            headers: [{ name: 'Authorization', value: 'Bearer emdash_mcp_' + 'a'.repeat(43) }],
          },
        ]);
        expect(activationMcp.accept).toHaveBeenCalledOnce();
        expect(JSON.stringify(intents.snapshot())).not.toContain('emdash_mcp_');
        expect(JSON.stringify(intents.snapshot())).not.toContain('127.0.0.1');
        expect((await runtime.startSession(input, 'resume')).success).toBe(true);
        expect((await runtime.startSession(input, 'fresh')).success).toBe(false);
        expect(activationMcp.acquire).toHaveBeenCalledOnce();
        expect(activationMcp.release).not.toHaveBeenCalled();
        await runtime.terminateSession(input.conversationId);
        expect(activationMcp.release).toHaveBeenCalledWith(
          activationMcp.accept.mock.calls[0]?.[0],
          { timeoutMs: 3000 }
        );
      } finally {
        await runtime.dispose();
      }
    }
  );

  it.each([
    { nativeServer: 'docs', sessionId: null },
    { nativeServer: 'docs', sessionId: 'existing' },
    { nativeServer: 'emdash', sessionId: null },
    { nativeServer: 'emdash', sessionId: 'existing' },
  ])(
    'leaves $nativeServer to the native config loader for session $sessionId',
    async ({ nativeServer, sessionId }) => {
      const { runtime, agent, activationMcp } = fixture({ nativeServer });
      try {
        expect((await runtime.startSession(makeStartInput({ sessionId }), 'resume')).success).toBe(
          true
        );
        const request = sessionId
          ? agent.loadSession.mock.calls[0]?.[0]
          : agent.newSession.mock.calls[0]?.[0];
        const collision = nativeServer === 'emdash';
        expect(request.mcpServers).toEqual(
          collision ? [] : [expect.objectContaining({ name: 'emdash', type: 'http' })]
        );
        expect(activationMcp.acquire).toHaveBeenCalledTimes(collision ? 0 : 1);
      } finally {
        await runtime.dispose();
      }
    }
  );

  it.each(['fresh', 'prompt'])('reacquires on %s after suspension', async (path) => {
    const { runtime, agent, activationMcp } = fixture();
    const input = makeStartInput();
    try {
      await runtime.startSession(input, 'resume');
      await runtime.stopSession(input.conversationId);
      expect(activationMcp.release).toHaveBeenCalledOnce();
      activationMcp.acquire.mockResolvedValueOnce({
        credentialId: randomUUID(),
        stdioBridge: undefined,
        url: 'http://127.0.0.1:1234/mcp',
        authorization: 'Bearer replacement',
      });
      if (path === 'fresh') {
        agent.newSession.mockResolvedValueOnce({ sessionId: 'second' });
        expect((await runtime.startSession(input, 'fresh')).success).toBe(true);
      } else {
        expect((await runtime.sendPrompt(input.conversationId, { text: 'continue' })).success).toBe(
          true
        );
        expect(activationMcp.touch).toHaveBeenCalledOnce();
      }
      const request =
        path === 'fresh'
          ? agent.newSession.mock.calls[1]?.[0]
          : agent.loadSession.mock.calls[0]?.[0];
      expect(request.mcpServers[0].url).toBe('http://127.0.0.1:1234/mcp');
      expect(activationMcp.accept).toHaveBeenCalledTimes(2);
    } finally {
      await runtime.dispose();
    }
  });

  it.each(['new', 'resume'])(
    'uses a private stdio bridge for a %s session without HTTP',
    async (mode) => {
      const { runtime, agent, intents, activationMcp } = fixture({
        http: false,
        stdioBridge: '/app/mcp-stdio.js',
      });
      try {
        const input = makeStartInput(mode === 'resume' ? { sessionId: 'existing' } : {});
        expect((await runtime.startSession(input, 'resume')).success).toBe(true);
        const request =
          mode === 'new'
            ? agent.newSession.mock.calls[0]?.[0]
            : agent.loadSession.mock.calls[0]?.[0];
        const server = request.mcpServers[0];
        expect(server).toMatchObject({
          name: 'emdash',
          command: process.execPath,
          args: ['/app/mcp-stdio.js'],
        });
        expect(server.env).toContainEqual({
          name: 'EMDASH_MCP_AUTH',
          value: 'Bearer emdash_mcp_' + 'a'.repeat(43),
        });
        expect(JSON.stringify(intents.snapshot())).not.toContain('emdash_mcp_');
        expect(activationMcp.accept).toHaveBeenCalledOnce();
      } finally {
        await runtime.dispose();
      }
    }
  );

  it.each(['compatibility', 'missing bridge'])(
    'discards a registration when blocked by %s',
    async (reason) => {
      const { runtime, agent, activationMcp } = fixture({
        http: reason !== 'missing bridge',
        compatibility: reason === 'compatibility',
      });
      try {
        expect((await runtime.startSession(makeStartInput(), 'resume')).success).toBe(true);
        expect(agent.newSession.mock.calls[0]?.[0].mcpServers).toEqual([]);
        expect(activationMcp.release).toHaveBeenCalledOnce();
        expect(activationMcp.accept).not.toHaveBeenCalled();
      } finally {
        await runtime.dispose();
      }
    }
  );

  it.each(['unsafe', 'collision', 'config read failure'])(
    'skips injection for %s',
    async (reason) => {
      const { runtime, agent, activationMcp, host } = fixture({
        safe: reason !== 'unsafe',
      });
      try {
        if (reason === 'config read failure')
          vi.spyOn(host, 'readMcpServers').mockRejectedValue(new Error('unreadable'));
        if (reason === 'collision')
          vi.spyOn(host, 'readMcpServers').mockResolvedValue(
            ok([{ name: 'emdash', command: 'user-server' }])
          );
        expect((await runtime.startSession(makeStartInput(), 'resume')).success).toBe(true);
        expect(activationMcp.acquire).not.toHaveBeenCalled();
        if (reason === 'collision')
          expect(agent.newSession.mock.calls[0]?.[0].mcpServers[0].command).toBe('user-server');
      } finally {
        await runtime.dispose();
      }
    }
  );

  it('releases the registration on provider exit without a desktop terminate call', async () => {
    const { runtime, activationMcp, harness } = fixture();
    try {
      expect((await runtime.startSession(makeStartInput(), 'resume')).success).toBe(true);
      harness.lastChild.emitExit(42);
      await vi.waitFor(() => expect(activationMcp.release).toHaveBeenCalledOnce());
    } finally {
      await runtime.dispose();
    }
  });

  it('releases failed launches and withholds credentials in provider errors', async () => {
    const { runtime, agent, activationMcp } = fixture();
    try {
      agent.newSession.mockRejectedValueOnce(new Error('failed with emdash_mcp_' + 'a'.repeat(43)));
      const result = await runtime.startSession(makeStartInput(), 'resume');
      expect(result.success).toBe(false);
      expect(JSON.stringify(result)).not.toContain('a'.repeat(43));
      expect(activationMcp.accept).not.toHaveBeenCalled();
      await vi.waitFor(() => expect(activationMcp.release).toHaveBeenCalledOnce());
    } finally {
      await runtime.dispose();
    }
  });
});
