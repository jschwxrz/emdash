import {
  definePlugin,
  registerPluginBehavior,
} from '@emdash/core/services/agent-plugins/api/plugins';
import { buildStandardCommand } from '@emdash/core/services/agent-plugins/api/plugins/helpers';
import { createNativeAcpBehavior } from '../../helpers/acp-stdio';
import { buildAntigravityHookConfig } from './hooks';
import { icon } from './icon';

export const plugin = definePlugin(
  {
    id: 'antigravity',
    name: 'Antigravity',
    description:
      'Google Antigravity CLI for Chat and Terminal sessions with shared settings and conversation history.',
    websiteUrl: 'https://antigravity.google/docs/cli-overview',
  },
  {
    acp: { kind: 'supported' },
    autoApprove: {
      kind: 'supported',
    },
    hooks: {
      kind: 'config',
      scope: 'global',
      supportedEvents: ['session', 'start', 'stop'],
    },
    models: {
      kind: 'selectable',
      modelOptions: {
        // Cold-start hints only. ACP supplies the account's models and a separate
        // thought_level selector. The CLI accepts these family IDs with --model.
        'gemini-4-neon': { name: 'Gemini 4 Neon' },
        'gemini-4-carbon': { name: 'Gemini 4 Carbon' },
        'gemini-4-hydrogen': { name: 'Gemini 4 Hydrogen' },
        'gemini-pro-orchestrator-neon': { name: 'Orchestrator (Neon)' },
        'gemini-pro-orchestrator': { name: 'Orchestrator (Carbon)' },
        'gemini-pro-orchestrator-argon': { name: 'Orchestrator (Argon)' },
        'claude-opus-5-5': { name: 'Claude Opus 5.5' },
        'claude-sonnet-5-5': { name: 'Claude Sonnet 5.5' },
      },
    },
    hostDependency: {
      id: 'antigravity',
      binaryNames: ['agy', 'antigravity'],
      installCommands: {
        macos: [
          {
            method: 'curl',
            command: 'curl -fsSL https://antigravity.google/cli/install.sh | bash',
          },
        ],
        linux: [
          {
            method: 'curl',
            command: 'curl -fsSL https://antigravity.google/cli/install.sh | bash',
          },
        ],
      },
      updates: {
        kind: 'supported',
        releaseSource: {
          kind: 'none',
        },
        update: {
          kind: 'package-manager',
        },
      },
    },
    prompt: {
      kind: 'argv',
      flag: '-i',
    },
    sessions: {
      kind: 'resumable',
    },
  },
  { icon }
);

export const provider = registerPluginBehavior(plugin, {
  acp: {
    ...createNativeAcpBehavior(() => ({ args: ['acp'] })),
    orchestration: {
      modes: {
        'approval-required': {
          value: 'default',
          files: 'ask',
          commands: 'ask',
          network: false,
          reviewer: 'human',
        },
        'auto-accept-edits': {
          value: 'accept-edits',
          files: 'workspace',
          commands: 'ask',
          network: false,
          reviewer: 'human',
        },
        // Auto reviews commands itself, without a verified OS sandbox. Only
        // inherit it when the parent already allows that level of access.
        auto: { value: 'auto', files: 'any', commands: 'any', network: true, reviewer: 'agent' },
      },
      plan: { id: 'mode', value: 'plan' },
    },
  },
  hooks: buildAntigravityHookConfig(),
  prompt: {
    buildCommand: (ctx) =>
      buildStandardCommand(ctx, {
        autoApproveFlag: '--dangerously-skip-permissions',
        initialPromptFlag: '-i',
        // Checked against agy: a joined value does not cover every prompt there; one leading space
        // does. The agent receives the prompt after that space.
        promptForm: 'leading-space',
        // --conversation resumes an existing native agy session by id; passing an
        // unknown id makes agy warn and mint a fresh session, so only pass the
        // hook-captured native id on resume and fall back to -c (most recent).
        resumeFlag: '--conversation=',
        sessionIdFlag: '--conversation=',
        sessionIdOnResumeOnly: true,
        resumeWithoutSessionFlag: '-c',
        modelFlag: '--model',
      }),
  },
});
