import type { HostSettings } from '@core/primitives/app-settings/api';
import { defineSettingsContribution } from '@core/primitives/settings/api';
import { hostSettingsSchemaContribution } from '../contributions/settings';
import { forkReleases } from './workspace-server/artifact-source';

// The schema is contributed from the shared contributions surface; the
// defaults read process.env, so the full contribution is assembled here and
// aggregated by the node settings manifest.
export const hostSettingsContribution = defineSettingsContribution<'remoteMachine', HostSettings>({
  ...hostSettingsSchemaContribution,
  defaults: () => ({
    installBaseUrl: process.env['EMDASH_WORKSPACE_SERVER_ARTIFACTS_URL'] ?? forkReleases,
  }),
});
