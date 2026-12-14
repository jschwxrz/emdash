import { join } from 'node:path';
import { snapshot } from '@emdash/wire/state';
import { sql } from 'drizzle-orm';
import { app, dialog } from 'electron';
import {
  conversationRegistryTable as conversations,
  liveConversations,
} from '@core/features/conversations/api/node/registry';
import { conversationSubject } from '@core/features/conversations/contributions/subject';
import { EmdashMcpServer } from '@core/features/orchestration/node/mcp/http-server';
import { bindRemoteMcp } from '@core/features/orchestration/node/mcp/remote';
import { projectSubject } from '@core/features/projects/contributions/subject';
import { taskSubject } from '@core/features/tasks/contributions/subject';
import { projects, tasks } from '@core/services/app-db/node/schema';
import { desktopRuntimes, type DesktopRuntimes } from '@main/gateway/desktop-runtimes';
import { startDesktopWorkers, type DesktopWorkersHandle } from '@main/gateway/desktop-workers';
import { createDesktopHostAvailability } from '@main/gateway/host-availability';
import { createDesktopRuntimeBroker } from '@main/gateway/runtime-broker';
import { log } from '@main/lib/logger';
import { appScope } from '../../core/app-scope';
import { runInBackground } from '../../core/background';
import type { DatabaseBundle } from './database';
import type { InfrastructureBundle } from './infrastructure';

export async function bootRuntimes(
  database: DatabaseBundle,
  infrastructure: InfrastructureBundle
): Promise<DesktopRuntimes> {
  const scope = appScope.child('runtimes');
  let workers: DesktopWorkersHandle | undefined;
  try {
    let confirming = false;
    const mcp: EmdashMcpServer = new EmdashMcpServer({
      async confirm(detail, signal) {
        if (confirming) return false;
        confirming = true;
        try {
          const answer = await dialog.showMessageBox({
            signal,
            type: 'question',
            message: 'Allow this agent action in Emdash?',
            detail,
            buttons: ['Decline', 'Allow once'],
            defaultId: 0,
            cancelId: 0,
            noLink: true,
          });
          return answer.response === 1;
        } finally {
          confirming = false;
        }
      },
      db: database.db,
      logger: log,
      appVersion: app.getVersion(),
      stdioBridge: join(app.getAppPath(), 'out', 'main', 'mcp-stdio.js'),
      getSettings: () => database.appSettings.get('emdashMcp'),
      getHostAvailability: (host) =>
        host.type === 'remote'
          ? remoteMcp.isBound(host.id)
            ? snapshot(infrastructure.hosts.availability(host.id)).value
            : { kind: 'unavailable', recovery: 'eligible' }
          : { kind: 'ready', generation: 1 },
      getDependencySnapshot: async (host) => {
        const dependencies =
          host.type === 'local'
            ? workers?.clients.hostDependencies
            : (await infrastructure.hosts.get(host)?.runtime.client({ waitForReady: false }))
                ?.client.hostDependencies;
        const snapshot = await dependencies?.snapshot.state(undefined, 'current').snapshot();
        return snapshot?.data;
      },
    });
    scope.add(() => mcp.dispose());
    const remoteMcp = bindRemoteMcp(infrastructure.hosts, mcp);
    scope.add(remoteMcp.dispose);
    const onSettingsChange = (key: string) => {
      if (key === 'emdashMcp') mcp.revokeAll();
    };
    database.appSettings.on('app-settings:changed', onSettingsChange);
    scope.add(() => {
      database.appSettings.off('app-settings:changed', onSettingsChange);
    });
    workers = await startDesktopWorkers({
      activationMcp: mcp.controller,
      tuiActivationMcp: mcp.tuiController,
      scope,
      getFilesSettings: () => database.appSettings.get('files'),
    });
    scope.add(
      workers.workers.acp.onStateChanged((state) => {
        if (state.kind !== 'ready') mcp.revokeRuntime('acp');
      })
    );
    scope.add(
      workers.workers.tuiAgents.onStateChanged((state) => {
        if (state.kind !== 'ready') mcp.revokeRuntime('pty');
      })
    );
    const runtimeWorkers = workers;
    const broker = createDesktopRuntimeBroker(runtimeWorkers.clients, infrastructure.hosts);
    scope.add(() => broker.dispose());
    const hostAvailability = createDesktopHostAvailability({
      scope,
      hosts: infrastructure.hosts,
      runtimes: broker,
      localReady: () => runtimeWorkers.runtimeReady(),
    });
    runMementosOrphanPruning(database, runtimeWorkers.clients.mementos);
    return desktopRuntimes(runtimeWorkers, broker, hostAvailability, scope);
  } catch (error) {
    try {
      await workers?.dispose();
    } finally {
      await scope.dispose(error);
    }
    throw error;
  }
}

function runMementosOrphanPruning(
  database: DatabaseBundle,
  mementos: DesktopRuntimes['clients']['mementos']
): void {
  runInBackground(
    'mementos-orphan-pruning',
    async () => {
      const [conversationRows, taskRows, projectRows] = await Promise.all([
        database.db.select({ id: conversations.id }).from(conversations).where(liveConversations()),
        database.db.select({ id: tasks.id }).from(tasks),
        database.db.select({ id: projects.id }).from(projects),
      ]);
      const [conversationResult, taskResult, projectResult] = await Promise.all([
        mementos.deleteOrphans({
          kind: conversationSubject.kind,
          validKeys: conversationRows.map(({ id }) => id),
        }),
        mementos.deleteOrphans({
          kind: taskSubject.kind,
          validKeys: taskRows.map(({ id }) => id),
        }),
        mementos.deleteOrphans({
          kind: projectSubject.kind,
          validKeys: projectRows.map(({ id }) => id),
        }),
      ]);
      if (!conversationResult.success) throw new Error(conversationResult.error.message);
      if (!taskResult.success) throw new Error(taskResult.error.message);
      if (!projectResult.success) throw new Error(projectResult.error.message);
      database.db.run(sql`DELETE FROM kv WHERE key LIKE 'view-state:%'`);
    },
    {
      onError: (error) => log.warn('mementos: failed to prune orphaned entries', { error }),
    }
  );
}
