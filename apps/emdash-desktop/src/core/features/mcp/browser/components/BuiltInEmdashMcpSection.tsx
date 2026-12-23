import { SettingsCard, SettingsRow } from '@emdash/ui/react/patterns';
import { Switch } from '@emdash/ui/react/primitives';
import { Globe } from 'lucide-react';
import React from 'react';
import { DEFAULT_EMDASH_MCP_SETTINGS } from '@core/features/orchestration/api/settings';
import { useAppSettingsKey } from '@core/features/settings/api/browser/use-app-settings-key';

type BuiltInEmdashMcpSectionProps = {
  search?: string;
};

export const BuiltInEmdashMcpSection: React.FC<BuiltInEmdashMcpSectionProps> = ({
  search = '',
}) => {
  const { value: settings, update, isLoading, isSaving } = useAppSettingsKey('emdashMcp');

  const query = search.trim().toLowerCase();
  if (
    query &&
    !'emdash built-in orchestration local remote ssh mcp server chat terminal acp codex claude codebuddy amp copilot opencode'.includes(
      query
    )
  )
    return null;

  const effective = settings ?? DEFAULT_EMDASH_MCP_SETTINGS;
  const disabled = isLoading || isSaving;

  return (
    <section className="flex flex-col gap-3 pt-3">
      <div className="flex items-center gap-2">
        <h2 className="text-xs font-medium tracking-wide text-foreground-muted uppercase">
          Built-in
        </h2>
      </div>
      <SettingsCard>
        <SettingsRow
          label={
            <span className="inline-flex items-center gap-2">
              <span>Emdash</span>
              <span className="inline-flex shrink-0 items-center gap-0.5 rounded bg-background-2 px-1.5 py-0.5 text-[10px] font-normal text-foreground-muted">
                <Globe className="size-2.5" />
                http
              </span>
              <span className="inline-flex shrink-0 items-center rounded bg-background-2 px-1.5 py-0.5 text-[10px] font-normal text-foreground-muted">
                Built-in
              </span>
            </span>
          }
          description="Let new Chat sessions and supported Terminal agents read tasks, Chat history and Git changes in this project. Chat agents can start conversations and manage tasks in this project without asking each time. With Full access, new worktrees may run setup scripts. Turning this off revokes access immediately."
          control={
            <Switch
              aria-label="Enable built-in Emdash MCP server"
              checked={effective.enabled}
              disabled={disabled}
              onCheckedChange={(checked) =>
                update({ ...effective, enabled: checked, ...(!checked ? { remote: false } : {}) })
              }
            />
          }
        />
        <SettingsRow
          label="Remote orchestration"
          description="Enable Emdash MCP for new agents on connected SSH machines. Chat agents can see project and task names and branches, and send work between connected machines, including this computer, without asking each time. With Full access, new worktrees may run setup scripts on the destination. Requires an updated workspace server."
          control={
            <Switch
              aria-label="Enable remote orchestration"
              checked={effective.enabled && !!effective.remote}
              disabled={disabled || !effective.enabled}
              onCheckedChange={(remote) => update({ ...effective, remote })}
            />
          }
        />
      </SettingsCard>
    </section>
  );
};
