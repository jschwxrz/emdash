import { describe, expect, it } from 'vitest';
import { pluginRegistry } from '../registry';

const plugins = pluginRegistry.getAll();
const tuiProviders = ['amp', 'claude', 'codebuddy', 'codex', 'copilot', 'opencode'];
describe('MCP delivery across registered providers', () => {
  it('covers the registered ACP implementations and identifies the TUI adapters', () => {
    const acp = plugins.filter((p) => p.capabilities.acp.kind === 'supported');
    expect(acp).toHaveLength(24);
    for (const plugin of acp) {
      expect(plugin.behavior.acp?.supportsPrivateMcpHeaders, plugin.metadata.id).toBe(true);
    }
    expect(
      plugins
        .filter((p) => p.behavior.prompt?.activationMcp)
        .map((p) => p.metadata.id)
        .sort()
    ).toEqual(tuiProviders);
  });
  it.each(tuiProviders)(
    'uses only an environment reference with %s for fresh and resumed launches',
    (id) => {
      const prompt = pluginRegistry.get(id)!.behavior.prompt!;
      const url = 'http://127.0.0.1:8123/mcp';
      const variable = 'EMDASH_MCP_AUTH_TEST';
      const override = prompt.activationMcp!(url, variable);
      for (const isResuming of [false, true]) {
        const command = prompt.buildCommand({
          cli: '/usr/bin/' + id,
          extraArgs: override.args,
          autoApprove: false,
          model: '',
          initialPrompt: 'my prompt',
          isResuming,
        });
        const config = JSON.stringify([command.args, override.env]);
        expect(config).toContain(url);
        expect(config).toContain(variable);
        if (!isResuming) expect(config).toContain('my prompt');
      }
    }
  );
});
