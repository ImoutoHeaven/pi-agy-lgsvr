/// <reference types="node" />

/**
 * L5 Pi Coding Agent extension composition root (Spec §2.2, §3.8).
 *
 * Strictly L5: imports ONLY from L0 (`./src/types.ts`), L3 (`./src/runtime.ts`),
 * L4 (`./src/pi-adapter.ts`), and `@earendil-works/pi-coding-agent`.
 *
 * Guarantees zero I/O at cold startup (`models: []`, no child processes, sockets,
 * or timers until first `refreshModels`, `streamSimple`, or `/agy-lgsvr` command).
 */

import type {
  ExtensionAPI,
  ExtensionCommandContext,
  ProviderConfig,
} from '@earendil-works/pi-coding-agent';
import {
  createRefreshModels,
  createStreamSimple,
  PROVIDER_API,
  PROVIDER_API_KEY,
  PROVIDER_BASE_URL,
  PROVIDER_ID,
  redactAdapterSecrets,
  toProviderModelConfigs,
} from './src/pi-adapter.ts';
import { LgsvrRuntime } from './src/runtime.ts';
import type { RuntimeStatus } from './src/runtime.ts';
import type { CatalogModel, TestHostOverrides } from './src/types.ts';

export { PROVIDER_API, PROVIDER_ID };

const COMMAND_NAME = 'agy-lgsvr';

const SUBCOMMANDS = ['status', 'quota', 'refresh', 'models', 'reset', 'help'] as const;

const COMMAND_USAGE = [
  'Usage: /agy-lgsvr <subcommand>',
  '  status                   Show runtime, server, MCP bridge, and live session status',
  '  quota [remaining|used]   Fetch and display live model quota (default: remaining)',
  '  refresh                  Refresh live model catalog from language_server.exe',
  '  models                   List available models and capabilities',
  '  reset [sessionId]        Reset one session (or all live sessions if omitted)',
  '  help                     Show this help message',
].join('\n');

function formatRuntimeStatus(status: RuntimeStatus): string {
  const lines = [
    `antigravity-lgsvr status:`,
    `- running: ${status.running ? 'yes' : 'no'}${status.disposed ? ' (disposed)' : ''}`,
    `- server: ${status.serverBaseUrl ?? 'not started'}`,
    `- mcpBridge: ${status.mcpUrl ?? 'not started'}`,
    `- liveSessions: ${status.liveSessionCount} (parked: ${status.parkedSessionCount})`,
    `- activeTurnLocked: ${status.activeTurnLocked ? 'yes' : 'no'}`,
    `- cachedModels: ${status.cachedModelCount}`,
  ];

  if (status.sessions.length > 0) {
    lines.push('- sessions:');
    for (const s of status.sessions) {
      lines.push(
        `  - ${s.sessionId}: cascade=${s.cascadeId}, model=${s.modelId}, steps=${s.lastStepCount}, anchors=${s.anchorCount}, parkedCalls=${s.parkedCallCount}${s.dirty ? ', dirty' : ''}`,
      );
    }
  }

  return lines.join('\n');
}

function formatModelsList(models: readonly CatalogModel[]): string {
  if (models.length === 0) {
    return 'No models available.';
  }
  const lines = [`Available models (${models.length}):`];
  for (const model of models) {
    const caps: string[] = [];
    if (model.supportsImages) {
      caps.push('image');
    }
    if (model.supportsThinking) {
      caps.push('reasoning');
    }
    const capsLabel = caps.length > 0 ? ` [${caps.join(', ')}]` : '';
    lines.push(
      `- ${model.id}: ${model.name} (ctx=${model.contextWindow}, maxOut=${model.maxOutputTokens})${capsLabel}`,
    );
  }
  return lines.join('\n');
}

function notify(
  ctx: ExtensionCommandContext,
  message: string,
  level: 'info' | 'warning' | 'error' = 'info',
): void {
  ctx.ui.notify(message, level);
}

/**
 * Pi Coding Agent extension factory for `antigravity-lgsvr`.
 *
 * @param pi - Pi ExtensionAPI instance
 * @param testHost - `@internal` offline test hook (never read from env or public config)
 */
export default function agyLgsvrExtension(
  pi: ExtensionAPI,
  testHost?: TestHostOverrides,
): void {
  const runtime = new LgsvrRuntime(undefined, testHost);
  const streamSimple = createStreamSimple(runtime);
  const refreshModels = createRefreshModels(runtime);

  const baseProviderConfig: ProviderConfig = {
    name: 'Antigravity Language Server',
    api: PROVIDER_API,
    baseUrl: PROVIDER_BASE_URL,
    apiKey: PROVIDER_API_KEY,
    models: [],
    streamSimple,
    refreshModels,
  };

  pi.registerProvider(PROVIDER_ID, baseProviderConfig);

  pi.on('session_shutdown', async () => {
    await runtime.dispose();
  });

  pi.registerCommand(COMMAND_NAME, {
    description: 'Manage Antigravity Language Server runtime (status, quota, refresh, models, reset)',
    getArgumentCompletions(argumentPrefix: string) {
      const trimmed = argumentPrefix.trimStart();
      const parts = trimmed.split(/\s+/);
      if (parts.length <= 1) {
        const prefix = (parts[0] ?? '').toLowerCase();
        return SUBCOMMANDS.filter((cmd) => cmd.startsWith(prefix)).map((cmd) => ({
          value: cmd,
          label: cmd,
        }));
      }
      if (parts[0]?.toLowerCase() === 'quota' && parts.length === 2) {
        const modePrefix = (parts[1] ?? '').toLowerCase();
        return (['remaining', 'used'] as const)
          .filter((mode) => mode.startsWith(modePrefix))
          .map((mode) => ({
            value: `quota ${mode}`,
            label: `quota ${mode}`,
          }));
      }
      return null;
    },
    async handler(args: string, ctx: ExtensionCommandContext): Promise<void> {
      const tokens = args.trim().length > 0 ? args.trim().split(/\s+/) : [];
      const subcommand = (tokens[0] ?? 'status').toLowerCase();

      try {
        switch (subcommand) {
          case 'status': {
            notify(ctx, formatRuntimeStatus(runtime.getStatus()), 'info');
            return;
          }

          case 'quota': {
            const rawMode = tokens[1]?.toLowerCase();
            if (rawMode !== undefined && rawMode !== 'remaining' && rawMode !== 'used') {
              notify(
                ctx,
                `Invalid quota display mode "${tokens[1]}". Expected "remaining" or "used".`,
                'warning',
              );
              return;
            }
            const mode = rawMode === 'used' ? 'used' : 'remaining';
            const quota = await runtime.getQuota({ force: true, mode });
            notify(ctx, `Model quota (${mode}):\n${quota.summary}`, 'info');
            return;
          }

          case 'refresh': {
            const models = await runtime.listModels({ force: true });
            const providerModels = toProviderModelConfigs(models);
            pi.registerProvider(PROVIDER_ID, {
              ...baseProviderConfig,
              models: providerModels,
            });
            notify(
              ctx,
              `Refreshed ${models.length} model(s) from antigravity-lgsvr.\n${formatModelsList(models)}`,
              'info',
            );
            return;
          }

          case 'models': {
            const models = await runtime.listModels();
            notify(ctx, formatModelsList(models), 'info');
            return;
          }

          case 'reset': {
            const targetSessionId = tokens[1];
            await runtime.resetSession(targetSessionId);
            const msg = targetSessionId
              ? `Reset session "${targetSessionId}".`
              : 'Reset all live antigravity-lgsvr sessions.';
            notify(ctx, msg, 'info');
            return;
          }

          case 'help': {
            notify(ctx, COMMAND_USAGE, 'info');
            return;
          }

          default: {
            notify(
              ctx,
              `Unknown subcommand "${tokens[0] ?? subcommand}".\n\n${COMMAND_USAGE}`,
              'warning',
            );
            return;
          }
        }
      } catch (err) {
        const message = err instanceof Error ? err.message : String(err);
        notify(ctx, `agy-lgsvr ${subcommand} failed: ${redactAdapterSecrets(message)}`, 'error');
      }
    },
  });
}
