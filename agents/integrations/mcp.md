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
- The shared MCP adapter expects an object for the config root and the server map. It skips
  malformed maps and individual non-object entries when listing servers. A save refuses to
  overwrite a malformed map or an entry skipped from the list.
- the renderer MCP UI manages installed servers and catalog entries. Saving an existing stdio
  server preserves its original arguments unless the arguments field changes.
- ACP chats send each new or loaded session the provider's synced servers as `mcpServers`, except
  when the provider's MCP capability sets `agentLoadsConfig`. Such an agent loads its own config
  file and applies its own server review and disable rules. Rovo Dev sets it. The optional
  built-in Emdash server is session-only and still respects name collisions in the file.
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

Settings → MCP → Emdash enables project tools for new local Chat and supported Terminal
agent sessions. Remote orchestration is a separate switch. Both default to off. Changing
either switch invalidates existing credentials immediately. Restart an agent to pick up a
new registration. Plain terminals and reattached tmux processes keep their existing environment.

Electron main binds IPv4 loopback and checks the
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
| IBM Bob, Cursor, Droid, Goose, Grok, MiMo Code, Prime Agent, Qwen Code, Rovo Dev | HTTP or stdio | Config file support exists. A private launch override is unverified. |
| Auggie, Cline, Devin, Hermes Agent, Junie, Kilocode, Kimi, Kiro, Mistral Vibe, Oh My Pi, Qoder CLI | HTTP or stdio | No launch adapter with both credential delivery and configuration collision checks |
| Charm | No ACP adapter | Config file support only |
| [Antigravity](https://antigravity.google/docs/cli/acp/) | Native ACP with stdio MCP | No launch adapter |
| Autohand Code, Codebuff, Command Code, Continue, Freebuff, Jules, Letta, Muse Code, Pi, Zero | No ACP adapter | No verified temporary MCP configuration in the plugin |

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

## Remote orchestration

Enable both switches and connect to a machine running workspace protocol 13.5 or later
within major 13. Older servers continue to support ordinary workspaces. The desktop
coordinates work over the existing SSH connection. No additional port forward is required.

- Use `list_projects` to find destinations. With remote access enabled, Chat agents can
  discover project names on other connected machines, including the desktop. Pass the
  destination `projectId` to `emdash_capabilities` for its provider catalog and to
  `list_tasks` for task names, IDs and branches. Terminal agents stay in their project.
- Pass that `projectId` to `start_conversation` with an existing `taskId` or
  `workspace: new_worktree`. A new worktree starts from the destination branch unless
  `baseRef` is supplied. Enabling remote orchestration permits work in both directions
  across connected destinations, including follow-ups and cancellation. The desktop
  checks the active turn and current host binding on each action without a dialog.
  Only the originating conversation can use its operation IDs to retrieve delegated
  results. General transcript and Git reads stay within the caller's project.
- The workspace daemon hosts an IPv4 loopback endpoint. Its relay serves only the
  activating desktop over the negotiated Wire peer. A private in-memory proof rebinds
  the route after reconnecting to the same daemon. Machine replacement or a desktop
  or daemon restart requires fresh agent credentials. Never use a client-supplied ID
  as authorization or log the proof or bearer token.
- An undispatched relay request can wait up to 2.5 seconds for a reconnect. A dispatched
  request is never replayed. The desktop separately tracks completion in the operation
  journal until the root deadline. Reconciliation resumes after a transient outage and
  checks receiver claims before delivering a result to the original activation.

## Conversation coordinator

The desktop conversation backend owns a headless coordinator. The loopback server
registers a small tool catalog. A pending activation can discover tools. Project data and
actions require an accepted activation in the same live workspace.

| Tool | Behavior |
| --- | --- |
| `emdash_capabilities` | Inspect the caller, available providers, model IDs, permissions and limits. |
| `list_projects`, `list_tasks` | Discover the caller's project, its tasks and conversations, and permitted destinations. |
| `get_task_diff` | Read tracked changes against the worktree base branch or HEAD. Use literal relative paths, `statOnly` and `maxBytes` to narrow the response. |
| `read_conversation` | Read visible ACP messages from runtime history or the latest cached page without starting the provider. Check coverage, freshness and `nextCursor`. Supply a returned `promptId` for the durable result. |
| `get_conversation_status` | Check the current conversation and the caller's operation without suppressing a completion. |
| `start_conversation` | Start an ACP conversation here, on an existing task, or in a new task using `workspace: new_worktree`. |
| `send_message` | Send a follow-up to an idle session. Use `placement: queue` to wait behind one of your running operations. |
| `cancel_conversation` | Cancel only the specified conversation and operation pair. |
| `create_task` | Create an independent top-level task in a new worktree, optionally starting a conversation without a wake. |
| `rename_task` | Set a task's visible title. The branch and filesystem path stay unchanged. |

Terminal agents have read access only. Chat agents can use all five actions without
a desktop approval dialog. Provider permission checks and the handoffs below apply
independently. Supply a unique `clientRequestId` and reuse the same key and payload
after a lost reply. The receipt includes resource IDs. Inspect an uncertain reservation
before starting a different action.

- Worktree branches stay local to the destination. Normal project lifecycle scripts
  and Git checkout hooks can run when both the root and caller have Full access and
  the request inherits or selects Full access outside plan mode. Restricted worktrees
  skip these steps, including on retry. Remote restricted worktrees require the
  `restrictedWorktrees` capability. Without it, use an existing task or update the server.
- The desktop assigns stable IDs to the initial prompts of interactive tasks across
  attach and start. Automation queues receive no such authority. The coordinator
  checks the worker's active prompt, turn and generation against the desktop's human
  input or recorded child and completion operations. Unrecognized turns cannot act.
  A queued human prompt blocks previous authority.
- A new conversation reserves its assignment, title, provider, requested selection and
  prompt ID in the watch before setup begins. A new task includes the conversation in
  the task transaction. Attach can display the assignment immediately. Keep delegated
  text out of the human queue and saved session intents.
- The ACP worker prepares the model, effort and Fast mode against the live provider
  catalog. After saving the resolved options, the desktop rechecks the caller and claims
  the prompt. The worker accepts one release for the same prompt and activation. Older
  hosts use guarded configuration and submission. A failed, unsent assignment can be
  reviewed in the child composer. A restart never sends it automatically.
- Stop during preparation revokes the launch before dispatch. After a claim, Stop
  follows the exact queued prompt or active turn. Session changes trigger reconciliation,
  with a periodic recovery check while work or completion delivery remains outstanding.
- The coordinator pins the project, host, task, workspace, path and provider. It checks
  permissions at dispatch. The worker independently checks target
  generation, idle state and permission selection. A follow-up waiting for an operation
  requires its successful completion and the same activation. On restart an unsent
  follow-up becomes unknown. Its text is never replayed.
- Each parent can have six active operations. Each root allows one level of autonomous work,
  twelve launches, six completion prompts and thirty minutes. A wake continues the original
  budget. Changing the workspace, generation or mode invalidates dispatch.
- The operation journal in the desktop database reserves the caller's request key and digest
  before provisioning. Match cancellation to the control turn and generation, and results
  to the transcript turn and prompt. A terminal watch awaiting notification is the outbox.
  An idle caller receives a fixed batch capped at 16 KiB including JSON escaping. Treat the
  contents as untrusted. Send the batch as hidden ACP context so the user sees the
  parent's answer. Canonical results remain accessible by prompt ID.
- The desktop uses native subagent rows for delegated conversations. The row stays visible
  when the child finishes. Only the surrounding tool calls fold into the turn's work.
  Match by caller prompt ID, or by the recorded tool request ID on provider replay.
  A retry with the same request ID produces one row. Opening a starting child joins its
  launch even before the provider assigns an ID. Only an explicit reset starts fresh.
- The parent shows a pending approval for the observed child turn. Open the child to
  review and decide. Approval text stays in memory. An interrupted connection hides Stop
  until the coordinator verifies the turn again. A completed child can still have an
  uncertain delivery to its parent.
- A separate worktree shows its task and branch. Pinning it from the row uses the normal
  sidebar pin and preserves the task parent, conversation and operation history.
- The receiving chat folds assignments and reports into expandable sender messages. The
  sender and the bounded report body come from local operation and delivery records.
  Hidden completion blocks retain a display reference on replay. Never treat a replay
  reference as prompt authority or infer a sender from the visible message text.
  Keep Stop bound to the exact operation, turn and activation even after the parent settles.
  Use the returned Markdown `link` verbatim when mentioning a conversation. Both the row
  and the link resolve against current project membership before opening the tab.
- On restart, reconcile receiver claims against the recorded acceptance or matching ACP
  evidence. Report unknown outcomes when evidence is missing. Never replay an ambiguous
  submission. Human takeover suppresses pending wakes and leaves completed results readable.
  For a suppressed wake, keep the folded report only when the receiving conversation
  already accepted its delivery ID in the recorded generation.

Exercise the coordinator and desktop boundary with the `main-db` project, and the worker
guards with the ACP session manager suite in `packages/core`.

### ACP model selection

`emdash_capabilities` includes `modelIds`, labeled `models`, and `modelSource`. On the caller's
host, live ACP options take precedence over that host's most recent provider catalog.
Effort choices and Fast mode support come from observations of that specific model.
A missing `fastMode` field means the model has yet to be observed. A boolean indicates
whether that model exposes the control, regardless of its current setting. Bundled model
IDs are startup hints. Discovery does not launch providers or borrow other hosts' catalogs.

Pass `model`, `effort` and `fastMode` separately to `start_conversation` or to `create_task`
with a prompt. Set `fastMode` to true or false only when requested. Omission preserves the
provider setting. The new session applies the model first, resolves the provider's current
`thought_level` selector and boolean `speed` control, then verifies each requested value
before dispatch and again after a pending permission decision. Selections belong to the child
conversation and leave personal defaults unchanged. An unsupported choice can leave a
created conversation or worktree, but the provider receives no prompt.

### ACP permission inheritance

Every registered ACP provider can participate. The capabilities response includes
`acpPermissions` for each ACP plugin. Terminal flags and provider names grant no permissions.
The coordinator accepts the following shared mode names. Omitted modes inherit by default.

| Runtime mode | Codex ACP | Claude Code ACP | Antigravity ACP |
| --- | --- | --- | --- |
| `approval-required` | `read-only` | `default` | `default` |
| `auto-accept-edits` | `workspace-write` | `acceptEdits` | `accept-edits` |
| `auto` | `agent` | `auto` | `auto` |
| `full-access` | `agent-full-access` | `bypassPermissions` | Unavailable |

Antigravity inherits full access as native Auto and can still request approval.
A sandboxed Codex writer inherits Accept edits because Auto can run unsandboxed commands.

Hermes ACP exposes an edit policy separately from command approval. When both the root
and current caller have Full Access, an inherited launch requests Hermes’ session edit
policy (`edit_approval_policy=session`). If the provider accepts it, the policy covers
ordinary edits even outside the worktree. Otherwise Hermes retains its own settings.
Hermes may still ask about sensitive paths or commands. The edit policy grants no
additional authority to Hermes as a caller.

An inherited selection can narrow. Explicit unsupported modes and elevations are refused.
Compare file, command, network and reviewer permissions independently. For example, a Codex
workspace-write caller falls back to Claude's manual mode because Claude's edit mode lacks
the same workspace boundary. Plan mode can only continue in a verified planning mode.
Follow-ups never rewrite an existing session's settings.

An inherited launch or follow-up from a Full access root and caller can use the
target provider's defaults without a separate prompt confirmation. For restricted
callers or explicit `approval-required` requests, an unmapped provider or a minimum
mode with broader rights needs a one-time decision in the target chat. The worker
withholds the prompt until approval. This decision covers one prompt and provides
no OS sandbox. Individual provider permission requests still go to the human.
Declining, stopping, queuing human input or reaching the deadline prevents the
pending prompt from reaching the provider. Completion notifications go back to
the same caller at its original generation and mode without a second handoff.

To add native mappings, declare `behavior.acp.orchestration` in the provider plugin and test
the actual adapter selections against the provider's session configuration. Keep native values
out of orchestration requests. Update both the mapping and registry tests when semantics change.
