# MCP

## Main Files

- `src/main/core/mcp/services/McpService.ts`
- `src/main/core/mcp/utils/` — adapters, catalog, config IO, config paths, conversion
- `src/main/core/mcp/controller.ts`
- `src/core/primitives/mcp/api/`
- `src/core/features/mcp/browser/` (`mcp-view.tsx`, `components/`)

## Current Behavior

- MCP server configs are read, adapted, merged, and written across supported agent ecosystems
- provider-specific config formats are handled through adapters in `src/main/core/mcp/utils/`
- the renderer MCP UI manages installed servers and catalog entries
- Chat's MCP list reports configured servers, not inferred connection health. Codex's recognized
  synthetic startup failures are translated by its ACP enrichment hook and displayed on the
  composer MCP trigger/popover instead of opening a transcript turn. Startup errors are scoped to
  the current Session activation and are not retained as configuration. Other provider diagnostics
  and ordinary failed MCP tool invocations remain unchanged; there is no health polling.

## Rules

- do not assume all providers support the same MCP transport types
- keep canonical MCP data in shared types and adapt at the edges
- if you add provider-specific MCP behavior, update both service and UI compatibility handling

## Built-in Emdash server

Settings → MCP enables discovery for new local Chat and Terminal agent sessions. It defaults
to off. Disabling it invalidates credentials immediately. Restart a running agent to pick up
a new registration. A plain terminal, a reattached tmux process and a remote workspace do
not receive a new registration.

Electron main binds IPv4 loopback and exposes only `emdash_capabilities`. It checks the
current project, task, workspace, conversation, provider and runtime. The ACP and TUI
workers use the same private Wire contract. Each controller pins its own runtime, so one
worker restarting only revokes its own credentials. Each accepted activation owns a fresh
credential. A pending launch expires after two minutes and idle access expires after 24 hours.

### Provider compatibility

These are the delivery paths implemented in Emdash. The installed CLI version, workspace
trust and the provider's own MCP policy still determine whether the agent can use a tool.
The registry test covers the adapter declarations. It does not launch every third-party CLI.

| Registered plugins | Chat (ACP) | Terminal agent (TUI) |
| --- | --- | --- |
| [Codex](https://developers.openai.com/codex/mcp/) | HTTP or stdio | Launch overrides with `bearer_token_env_var` |
| [Claude Code](https://code.claude.com/docs/en/mcp) | HTTP or stdio with Claude Code 2.1.326 or later | Inline `--mcp-config` with an environment reference |
| [CodeBuddy Code](https://www.codebuddy.ai/docs/cli/mcp) | HTTP or stdio | Inline `--mcp-config` with an environment reference |
| [GitHub Copilot](https://docs.github.com/en/copilot/reference/copilot-cli-reference/cli-command-reference) | HTTP or stdio | `--additional-mcp-config` with an environment reference |
| [OpenCode](https://opencode.ai/docs/mcp-servers/) | HTTP or stdio | `OPENCODE_CONFIG_CONTENT` with an environment reference |
| [Amp](https://ampcode.com/docs/customize/mcp) | No ACP adapter | `--mcp-config` with an environment reference |
| IBM Bob, Cursor, Droid, Goose, Grok, MiMo Code, Prime Agent, Qwen Code | HTTP or stdio | Config file support exists. A private launch override is unverified. |
| Auggie, Cline, Devin, Hermes Agent, Junie, Kilocode, Kimi, Kiro, Mistral Vibe, Oh My Pi, Qoder CLI | HTTP or stdio | No launch adapter with both credential delivery and configuration collision checks |
| Charm | No ACP adapter | Config file support only |
| Antigravity, Autohand Code, Codebuff, Command Code, Continue, Freebuff, Jules, Letta, Muse Code, Pi, Rovo Dev, Zero | No ACP adapter | No verified temporary MCP configuration in the plugin |

### Adding a provider

- The [ACP session protocol](https://agentclientprotocol.com/protocol/session-setup) defines
  stdio as the baseline. Use HTTP when advertised. Otherwise pass the bundled
  `mcp-stdio.js` entry and per-child environment through the ACP request. The bridge
  forwards newline-delimited messages to the same loopback endpoint. It never follows redirects.
- Native ACP providers receive the registration over the existing stdin connection. Check
  any adapter that launches a second CLI before setting `supportsPrivateMcpHeaders`.
  Claude uses SDK initialization for private MCP data only after the actual CLI version
  check succeeds. An older or unknown version skips the registration.
- For a TUI, implement `prompt.activationMcp` with launch-only flags or inline configuration.
  It receives the URL and a variable name. Only the PTY environment receives the token.
  Child processes can inherit it. Keep the token out of arguments, saved intents and config
  files. Use the existing PTY launch planner, including shell quoting and tmux environment
  handling. Test direct launch, resume, existing overrides, cancellation and exit.
- Preserve a configured server named `emdash` and explicit MCP flags. The checks cover
  configuration Emdash can read. A CLI may discover additional project or managed settings.
  Report configuration-file support separately from built-in registration support.

## Local conversation coordinator

The desktop conversation backend owns a headless coordinator. The public server still
exposes discovery only. Keep the coordinator's turn context private to Electron main.
An activation token alone cannot prove which foreground turn invoked a tool.

- The desktop and coordinator share ACP start and send paths. Only a submitted human prompt
  observed in the foreground may establish a root. A queued human prompt blocks previous
  authority immediately. Initial queues and unverified replay have no launch authority.
- Local operations stay inside one task and workspace. Follow-ups require an idle activation.
  The initial permission mapping covers Codex ACP `read-only` and `workspace-write` with
  human review. Add an explicit capability mapping and dispatch checks for each new mode.
- Each parent can have six active operations. Each root allows one level of autonomous work,
  twelve launches, six completion prompts and thirty minutes. A wake continues the original
  budget. Changing the workspace, generation or mode invalidates dispatch.
- The operation journal in the desktop database reserves the caller's request key and digest
  before provisioning. Match cancellation to the control turn and generation, and results
  to the transcript turn and prompt. A terminal watch awaiting notification is the outbox.
  An idle caller receives a fixed batch capped at 16 KiB including JSON escaping. Treat the
  contents as untrusted. Canonical results remain accessible by prompt ID.
- On restart, reconcile receiver claims against the recorded acceptance or matching ACP
  evidence. Report unknown outcomes when evidence is missing. Never replay an ambiguous
  submission. Human takeover suppresses pending wakes and leaves completed results readable.

Exercise the coordinator and desktop boundary with the `main-db` project, and the worker
guards with the ACP session manager suite in `packages/core`.
