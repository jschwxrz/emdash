import type { CommandContext } from '@emdash/core/services/agent-plugins/api/plugins';
import { describe, expect, it } from 'vitest';
import { provider } from './index';

const baseContext: CommandContext = {
  cli: 'agy',
  autoApprove: false,
  sessionId: 'emdash-conversation-id',
  isResuming: false,
  model: '',
};

describe('antigravity provider', () => {
  it('uses the resolved CLI and native stdio ACP without terminal permission flags', () => {
    expect(provider.validate()).toEqual([]);
    expect(provider.capabilities.acp.kind).toBe('supported');
    expect(
      provider.behavior.acp?.buildSpawn({
        cwd: '/repo',
        env: {},
        cli: '/path with spaces/agy',
      })
    ).toEqual({ command: '/path with spaces/agy', args: ['acp'] });
    expect(provider.behavior.acp?.supportsPrivateMcpHeaders).toBe(true);
    expect(provider.behavior.acp?.orchestration?.modes.auto?.value).toBe('auto');
    expect(provider.behavior.acp?.orchestration?.modes['full-access']).toBeUndefined();
  });

  it('passes the Neon family ID to the terminal without overriding effort', () => {
    expect(
      provider.behavior.prompt!.buildCommand({ ...baseContext, model: 'gemini-4-neon' }).args
    ).toEqual(['--model', 'gemini-4-neon']);
  });

  it('starts fresh with the initial prompt without passing the emdash conversation id', () => {
    const command = provider.behavior.prompt!.buildCommand({
      ...baseContext,
      initialPrompt: 'Fix the bug',
    });

    expect(command).toEqual({
      command: 'agy',
      args: ['-i', 'Fix the bug'],
      env: {},
    });
  });

  it('resumes the captured native conversation id without replaying the initial prompt', () => {
    const command = provider.behavior.prompt!.buildCommand({
      ...baseContext,
      providerSessionId: 'native-conversation-id',
      isResuming: true,
      initialPrompt: 'Do not replay this',
    });

    expect(command.args).toEqual(['--conversation=native-conversation-id']);
  });

  it('uses the continue fallback when asked to resume without a native conversation id', () => {
    const command = provider.behavior.prompt!.buildCommand({
      ...baseContext,
      isResuming: true,
      initialPrompt: 'Do not replay this',
    });

    expect(command.args).toEqual(['-c']);
  });
});
