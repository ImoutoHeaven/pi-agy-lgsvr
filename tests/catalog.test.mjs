import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import * as http from 'node:http';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import * as catalogModule from '../src/catalog.ts';
import {
  DEFAULT_CONTEXT_WINDOW,
  DEFAULT_MAX_OUTPUT_TOKENS,
  MAX_MODEL_CATALOG_DISK_BYTES,
  MAX_PERSISTED_CATALOG_MODELS,
  MODEL_CATALOG_DISK_VERSION,
  ModelCatalogCache,
  fetchModelCatalog,
  findCatalogModel,
  formatQuotaReport,
  formatQuotaStatusPill,
  formatQuotaSummary,
  formatRelativeReset,
  normalizeThinkingLevel,
  parsePersistedModelCatalog,
  serializeModelCatalogForDisk,
  stripModelQuota,
} from '../src/catalog.ts';
import {
  ConnectClient,
  TRAJECTORY_STEPS_PAGE_SIZE,
  fetchAllTrajectorySteps,
} from '../src/connect-client.ts';
import { createMcpBridge } from '../src/mcp-bridge.ts';
import { LgsvrError } from '../src/types.ts';
import { createFakeLgsvr, createTrajectoryStore } from './fake-lgsvr.mjs';

const REPO_ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const GET_AVAILABLE_MODELS_PATH =
  '/exa.language_server_pb.LanguageServerService/GetAvailableModels';

async function withStubServer(handler, fn) {
  const server = http.createServer(handler);
  await new Promise((resolveServer, rejectServer) => {
    server.once('error', rejectServer);
    server.listen(0, '127.0.0.1', resolveServer);
  });
  const addr = server.address();
  assert.ok(addr && typeof addr === 'object');
  const baseUrl = `http://127.0.0.1:${addr.port}`;
  try {
    await fn({ baseUrl, server });
  } finally {
    server.closeAllConnections();
    await new Promise((resolveClose) => server.close(resolveClose));
  }
}

describe('Pure L2 catalog DAG & surface invariants', () => {
  it('contains zero @earendil-works/*, node:fs, or doorstop.ts imports and zero static fallback or L4 provider helpers', () => {
    const srcText = readFileSync(join(REPO_ROOT, 'src', 'catalog.ts'), 'utf8');
    assert.equal(srcText.includes('@earendil-works/'), false);
    assert.equal(srcText.includes('node:fs'), false);
    assert.equal(srcText.includes('doorstop.ts'), false);

    assert.equal('FALLBACK_CATALOG_MODELS' in catalogModule, false);
    assert.equal('getFallbackCatalogModels' in catalogModule, false);
    assert.equal('toProviderModelConfigs' in catalogModule, false);
    assert.equal('buildThinkingLevelMap' in catalogModule, false);
  });
});

describe('fetchModelCatalog (local Connect-RPC stub)', () => {
  it('parses 1M (1048576) context, maxOutputTokens, quotaInfo, image and reasoning capabilities', async () => {
    const csrfToken = 'catalog-test-csrf';
    let seenPath = '';
    let seenCsrf = '';

    await withStubServer(
      (req, res) => {
        seenPath = req.url ?? '';
        seenCsrf = String(req.headers['x-codeium-csrf-token'] ?? '');
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(
          JSON.stringify({
            response: {
              models: {
                'claude-opus-5-5-high': {
                  displayName: 'Claude Opus 5.5 High',
                  model: 'MODEL_PLACEHOLDER_M402',
                  maxTokens: 1048576,
                  maxOutputTokens: 65536,
                  supportsImages: true,
                  supportsThinking: true,
                  thinkingLevel: 'high',
                  quotaInfo: {
                    remainingFraction: 0.82,
                    resetTime: '2026-12-15T00:00:00Z',
                  },
                },
                'gemini-3-flash': {
                  displayName: 'Gemini 3 Flash',
                  model: 'MODEL_PLACEHOLDER_M18',
                  maxTokens: '1048576',
                  maxOutputTokens: '32768',
                  supportsImages: true,
                  supportsThinking: false,
                  quotaInfo: {
                    remainingFraction: '0.5',
                  },
                },
                'text-only-lite': {
                  displayName: 'Text Lite',
                  model: 'MODEL_PLACEHOLDER_M99',
                  maxTokens: 128000,
                  maxOutputTokens: 16384,
                  supportsImages: false,
                  supportsThinking: false,
                },
              },
            },
          }),
        );
      },
      async ({ baseUrl }) => {
        const client = new ConnectClient({ baseUrl, csrfToken });
        const models = await fetchModelCatalog(client);

        assert.equal(seenPath, GET_AVAILABLE_MODELS_PATH);
        assert.equal(seenCsrf, csrfToken);
        assert.equal(models.length, 3);

        assert.deepEqual(models[0], {
          id: 'claude-opus-5-5-high',
          modelEnum: 'MODEL_PLACEHOLDER_M402',
          name: 'Claude Opus 5.5 High',
          contextWindow: 1048576,
          maxOutputTokens: 65536,
          supportsImages: true,
          supportsThinking: true,
          thinkingLevel: 'high',
          quota: {
            remainingFraction: 0.82,
            resetTime: '2026-12-15T00:00:00Z',
          },
        });

        assert.deepEqual(models[1], {
          id: 'gemini-3-flash',
          modelEnum: 'MODEL_PLACEHOLDER_M18',
          name: 'Gemini 3 Flash',
          contextWindow: 1048576,
          maxOutputTokens: 32768,
          supportsImages: true,
          supportsThinking: false,
          quota: {
            remainingFraction: 0.5,
          },
        });

        assert.deepEqual(models[2], {
          id: 'text-only-lite',
          modelEnum: 'MODEL_PLACEHOLDER_M99',
          name: 'Text Lite',
          contextWindow: 128000,
          maxOutputTokens: 16384,
          supportsImages: false,
          supportsThinking: false,
        });
      },
    );
  });

  it('propagates AbortSignal to ConnectClient.getAvailableModels', async () => {
    await withStubServer(
      (_req, _res) => {
        // Intentionally hold open until aborted.
      },
      async ({ baseUrl }) => {
        const client = new ConnectClient({ baseUrl, csrfToken: 'tok' });
        const ac = new AbortController();
        setTimeout(() => ac.abort(new Error('user canceled')), 25);

        await assert.rejects(
          () => fetchModelCatalog(client, ac.signal),
          (err) => err instanceof LgsvrError && err.code === 'canceled',
        );
      },
    );
  });
});

describe('fetchModelCatalog (malformed & edge-case fallbacks)', () => {
  it('filters unsupported/unavailable entries and applies safe numeric fallbacks', async () => {
    const stubClient = {
      async getAvailableModels() {
        return {
          response: {
            models: {
              '': { model: '', displayName: 'Empty' },
              'null-entry': null,
              'array-entry': [],
              'unspecified-entry': { model: 'MODEL_UNSPECIFIED', displayName: 'Bad' },
              'unknown-entry': { model: 'MODEL_UNKNOWN', displayName: 'Unknown' },
              'disabled-entry': { model: 'MODEL_X', disabled: true },
              'unsupported-entry': { model: 'MODEL_Y', supported: false },
              'is-supported-false': { model: 'MODEL_Y2', isSupported: false },
              'unavailable-entry': { model: 'MODEL_Z', available: false },
              'missing-fields': {
                model: 'MODEL_PLACEHOLDER_M18',
                maxTokens: 0,
                maxOutputTokens: -10,
                quotaInfo: { remainingFraction: 'not-a-number' },
              },
              'clamped-output': {
                displayName: 'Small Context Model',
                model: 'MODEL_SMALL',
                maxTokens: 8192,
                maxOutputTokens: 999999,
                quotaInfo: { remainingFraction: 1.75, resetTime: '  2026-12-16T00:00:00Z  ' },
              },
              'negative-quota': {
                displayName: 'Exhausted Model',
                model: 'MODEL_ZERO',
                maxTokens: 500,
                quotaInfo: { remainingFraction: -0.2 },
              },
              'key-as-enum': {
                displayName: '  Enum Key Model  ',
                maxTokens: 200000,
              },
            },
          },
        };
      },
    };

    const models = await fetchModelCatalog(stubClient);
    assert.equal(models.length, 4);

    assert.deepEqual(models[0], {
      id: 'missing-fields',
      modelEnum: 'MODEL_PLACEHOLDER_M18',
      name: 'missing-fields',
      contextWindow: DEFAULT_CONTEXT_WINDOW,
      maxOutputTokens: DEFAULT_MAX_OUTPUT_TOKENS,
      supportsImages: false,
      supportsThinking: false,
    });

    assert.deepEqual(models[1], {
      id: 'clamped-output',
      modelEnum: 'MODEL_SMALL',
      name: 'Small Context Model',
      contextWindow: 8192,
      maxOutputTokens: 8192,
      supportsImages: false,
      supportsThinking: false,
      quota: {
        remainingFraction: 1,
        resetTime: '2026-12-16T00:00:00Z',
      },
    });

    assert.deepEqual(models[2], {
      id: 'negative-quota',
      modelEnum: 'MODEL_ZERO',
      name: 'Exhausted Model',
      contextWindow: DEFAULT_CONTEXT_WINDOW,
      maxOutputTokens: DEFAULT_MAX_OUTPUT_TOKENS,
      supportsImages: false,
      supportsThinking: false,
      quota: {
        remainingFraction: 0,
      },
    });

    assert.deepEqual(models[3], {
      id: 'key-as-enum',
      modelEnum: 'key-as-enum',
      name: 'Enum Key Model',
      contextWindow: 200000,
      maxOutputTokens: DEFAULT_MAX_OUTPUT_TOKENS,
      supportsImages: false,
      supportsThinking: false,
    });
  });

  it('returns empty array when response.models is absent or invalid', async () => {
    const emptyRes1 = await fetchModelCatalog({
      async getAvailableModels() {
        return {};
      },
    });
    assert.deepEqual(emptyRes1, []);

    const emptyRes2 = await fetchModelCatalog({
      async getAvailableModels() {
        return { response: { models: null } };
      },
    });
    assert.deepEqual(emptyRes2, []);
  });
});

describe('formatQuotaSummary', () => {
  it('handles empty model list', () => {
    assert.equal(formatQuotaSummary([]), 'No models available.');
  });

  it('formats remaining and used quota percentages with resetTime and unavailable fallback', () => {
    const models = [
      {
        id: 'claude-opus-5-5-high',
        modelEnum: 'MODEL_PLACEHOLDER_M402',
        name: 'Claude Opus 5.5 High',
        contextWindow: 1048576,
        maxOutputTokens: 65536,
        supportsImages: true,
        supportsThinking: true,
        quota: { remainingFraction: 0.754, resetTime: '2026-12-15T00:00:00Z' },
      },
      {
        id: 'gemini-3-flash',
        modelEnum: 'MODEL_PLACEHOLDER_M18',
        name: 'gemini-3-flash',
        contextWindow: 1048576,
        maxOutputTokens: 65536,
        supportsImages: true,
        supportsThinking: false,
      },
    ];

    const remainingOut = formatQuotaSummary(models);
    assert.equal(
      remainingOut,
      [
        '- Claude Opus 5.5 High (claude-opus-5-5-high): 75% remaining (resets 2026-12-15T00:00:00Z)',
        '- gemini-3-flash: quota unavailable',
      ].join('\n'),
    );

    const usedOut = formatQuotaSummary(models, 'used');
    assert.equal(
      usedOut,
      [
        '- Claude Opus 5.5 High (claude-opus-5-5-high): 25% used (resets 2026-12-15T00:00:00Z)',
        '- gemini-3-flash: quota unavailable',
      ].join('\n'),
    );
  });
});

describe('ModelCatalogCache (empty initial state, 120s TTL, force refresh)', () => {
  it('starts null with zero static placeholder models and caches live fetches for 120_000 ms', async () => {
    let nowMs = 1_000;
    let calls = 0;
    const stubClient = {
      async getAvailableModels() {
        calls += 1;
        return {
          response: {
            models: {
              'gemini-3-flash': {
                displayName: `Gemini 3 Flash #${calls}`,
                model: 'MODEL_PLACEHOLDER_M18',
                maxTokens: 1048576,
                maxOutputTokens: 65536,
                supportsImages: true,
                supportsThinking: true,
              },
            },
          },
        };
      },
    };

    const cache = new ModelCatalogCache({ ttlMs: 120_000, now: () => nowMs });
    assert.equal(cache.peek(), null);
    assert.equal(cache.isFresh(), false);
    assert.equal(cache.findModel('gemini-3-flash'), undefined);
    assert.equal(cache.findModel('MODEL_PLACEHOLDER_M18'), undefined);

    const first = await cache.get(stubClient);
    assert.equal(calls, 1);
    assert.equal(first[0]?.name, 'Gemini 3 Flash #1');
    assert.equal(cache.isFresh(), true);
    assert.equal(cache.findModel('gemini-3-flash')?.modelEnum, 'MODEL_PLACEHOLDER_M18');
    assert.equal(cache.findModel('MODEL_PLACEHOLDER_M18')?.id, 'gemini-3-flash');
    assert.equal(cache.findModel('nonexistent-model'), undefined);

    nowMs += 119_999;
    assert.equal(cache.isFresh(), true);
    const second = await cache.get(stubClient);
    assert.equal(calls, 1);
    assert.equal(second[0]?.name, 'Gemini 3 Flash #1');

    const forced = await cache.get(stubClient, { force: true });
    assert.equal(calls, 2);
    assert.equal(forced[0]?.name, 'Gemini 3 Flash #2');

    nowMs += 120_000;
    assert.equal(cache.isFresh(), false);
    const expired = await cache.get(stubClient);
    assert.equal(calls, 3);
    assert.equal(expired[0]?.name, 'Gemini 3 Flash #3');

    cache.invalidate();
    assert.equal(cache.peek(), null);
    assert.equal(cache.isFresh(), false);
    assert.equal(cache.findModel('gemini-3-flash'), undefined);
  });
});

describe('normalizeThinkingLevel', () => {
  it('normalizes optional THINKING_LEVEL_ prefix, case, whitespace, and rejects invalid values', () => {
    assert.equal(normalizeThinkingLevel('THINKING_LEVEL_MINIMAL'), 'minimal');
    assert.equal(normalizeThinkingLevel('THINKING_LEVEL_LOW'), 'low');
    assert.equal(normalizeThinkingLevel('thinking_level_medium'), 'medium');
    assert.equal(normalizeThinkingLevel('  HIGH  '), 'high');
    assert.equal(normalizeThinkingLevel('THINKING_LEVEL_XHIGH'), 'xhigh');
    assert.equal(normalizeThinkingLevel('Max'), 'max');

    assert.equal(normalizeThinkingLevel(undefined), undefined);
    assert.equal(normalizeThinkingLevel(''), undefined);
    assert.equal(normalizeThinkingLevel('THINKING_LEVEL_UNSPECIFIED'), undefined);
    assert.equal(normalizeThinkingLevel('off'), undefined);
    assert.equal(normalizeThinkingLevel('ultra'), undefined);
  });
});

describe('Effort family grouping & ModelCatalogCache.findModel', () => {
  it('groups 2+ thinking siblings, merges capabilities and worst quota, and resolves raw IDs and effort enums via findModel', async () => {
    const stubClient = {
      async getAvailableModels() {
        return {
          response: {
            models: {
              'claude-opus-5-5-low': {
                displayName: 'Claude Opus 5.5 (Low)',
                model: 'MODEL_OPUS_LOW',
                maxTokens: 200_000,
                maxOutputTokens: 16_384,
                supportsImages: false,
                supportsThinking: true,
                thinkingLevel: 'THINKING_LEVEL_LOW',
                quotaInfo: { remainingFraction: 0.4, resetTime: '2026-12-15T12:00:00Z' },
              },
              'claude-opus-5-5-high': {
                displayName: 'Claude Opus 5.5 (High)',
                model: 'MODEL_OPUS_HIGH',
                maxTokens: 1_048_576,
                maxOutputTokens: 65_536,
                supportsImages: true,
                supportsThinking: true,
                thinkingLevel: 'THINKING_LEVEL_HIGH',
                quotaInfo: { remainingFraction: 0.4, resetTime: '2026-12-15T06:00:00Z' },
              },
              'claude-opus-5-5-medium': {
                displayName: 'Claude Opus 5.5 Medium',
                model: 'MODEL_OPUS_MED',
                maxTokens: 512_000,
                maxOutputTokens: 32_768,
                supportsImages: false,
                supportsThinking: true,
                quotaInfo: { remainingFraction: 0.8, resetTime: '2026-12-15T01:00:00Z' },
              },
              'gpt-oss-120b-medium': {
                displayName: 'GPT OSS 120B Medium',
                model: 'MODEL_GPT_OSS_MED',
                maxTokens: 131_072,
                maxOutputTokens: 16_384,
                supportsImages: false,
                supportsThinking: true,
                thinkingLevel: 'medium',
              },
              'fast-lite-low': {
                displayName: 'Fast Lite Low',
                model: 'MODEL_FAST_LOW',
                supportsImages: false,
                supportsThinking: false,
              },
              'fast-lite-high': {
                displayName: 'Fast Lite High',
                model: 'MODEL_FAST_HIGH',
                supportsImages: false,
                supportsThinking: false,
              },
            },
          },
        };
      },
    };

    const cache = new ModelCatalogCache({ ttlMs: 120_000, now: () => 1_000 });
    const models = await cache.get(stubClient);
    assert.equal(models.length, 4);

    // 1. Grouped thinking family
    const opus = models[0];
    assert.deepEqual(opus, {
      id: 'claude-opus-5-5',
      modelEnum: 'MODEL_OPUS_HIGH',
      name: 'Claude Opus 5.5',
      contextWindow: 1_048_576,
      maxOutputTokens: 65_536,
      supportsImages: true,
      supportsThinking: true,
      thinkingLevel: 'high',
      defaultEffort: 'high',
      effortVariants: {
        low: 'MODEL_OPUS_LOW',
        medium: 'MODEL_OPUS_MED',
        high: 'MODEL_OPUS_HIGH',
      },
      rawVariantsById: {
        'claude-opus-5-5-low': { tier: 'low', modelEnum: 'MODEL_OPUS_LOW' },
        'claude-opus-5-5-medium': { tier: 'medium', modelEnum: 'MODEL_OPUS_MED' },
        'claude-opus-5-5-high': { tier: 'high', modelEnum: 'MODEL_OPUS_HIGH' },
      },
      quota: {
        remainingFraction: 0.4,
        resetTime: '2026-12-15T06:00:00Z',
      },
    });

    // 2. Single-variant thinking model stays ungrouped
    assert.equal(models[1]?.id, 'gpt-oss-120b-medium');
    assert.equal(models[1]?.effortVariants, undefined);
    assert.equal(models[1]?.rawVariantsById, undefined);

    // 3. Non-thinking siblings stay ungrouped and never forced to supportsThinking: true
    assert.equal(models[2]?.id, 'fast-lite-low');
    assert.equal(models[2]?.supportsThinking, false);
    assert.equal(models[3]?.id, 'fast-lite-high');
    assert.equal(models[3]?.supportsThinking, false);

    // 4. findCatalogModel and cache.findModel resolve logical ID, raw suffixed ID, default modelEnum, and non-default effort enum
    for (const key of [
      'claude-opus-5-5',
      'claude-opus-5-5-low',
      'claude-opus-5-5-medium',
      'MODEL_OPUS_HIGH',
      'MODEL_OPUS_LOW',
      'MODEL_OPUS_MED',
    ]) {
      assert.equal(findCatalogModel(models, key), opus);
      assert.equal(cache.findModel(key), opus);
    }
    assert.equal(findCatalogModel(models, 'nonexistent-model'), undefined);
  });

  it('applies thinkingLevel > ID suffix precedence, keeps first-seen on duplicate tier collision, and selects defaultEffort fallback', async () => {
    const stubClient = {
      async getAvailableModels() {
        return {
          response: {
            models: {
              // Duplicate (baseId, tier) collision: first-seen 'alpha-high' wins over 'alpha' (both tier high)
              'alpha-high': {
                displayName: 'Alpha -high',
                model: 'MODEL_ALPHA_HIGH_FIRST',
                supportsThinking: true,
                thinkingLevel: 'THINKING_LEVEL_HIGH',
                quotaInfo: { remainingFraction: 0.3 },
              },
              alpha: {
                displayName: 'Alpha Base',
                model: 'MODEL_ALPHA_HIGH_DUP',
                supportsThinking: true,
                thinkingLevel: 'THINKING_LEVEL_HIGH',
                quotaInfo: { remainingFraction: 0.01 },
              },
              'alpha-low': {
                displayName: 'Alpha Low',
                model: 'MODEL_ALPHA_LOW',
                supportsThinking: true,
                // thinkingLevel overrides ID suffix (-low -> medium)
                thinkingLevel: 'THINKING_LEVEL_MEDIUM',
                quotaInfo: { remainingFraction: 0.5 },
              },
              // No 'high', has 'medium' -> defaultEffort = 'medium'
              'beta-low': {
                displayName: 'Beta Low',
                model: 'MODEL_BETA_LOW',
                supportsThinking: true,
              },
              'beta-medium': {
                displayName: 'Beta Medium',
                model: 'MODEL_BETA_MED',
                supportsThinking: true,
              },
              'beta-max': {
                displayName: 'Beta Max',
                model: 'MODEL_BETA_MAX',
                supportsThinking: true,
              },
              // Neither 'high' nor 'medium' -> highest-ranked tier ('xhigh')
              'gamma-minimal': {
                displayName: 'Gamma Minimal',
                model: 'MODEL_GAMMA_MIN',
                supportsThinking: true,
              },
              'gamma-xhigh': {
                displayName: 'Gamma XHigh',
                model: 'MODEL_GAMMA_XHIGH',
                supportsThinking: true,
              },
              // Same baseId with only 1 distinct tier -> stays ungrouped
              'delta-low': {
                displayName: 'Delta Low',
                model: 'MODEL_DELTA_1',
                supportsThinking: true,
                thinkingLevel: 'low',
              },
              delta: {
                displayName: 'Delta',
                model: 'MODEL_DELTA_2',
                supportsThinking: true,
                thinkingLevel: 'low',
              },
            },
          },
        };
      },
    };

    const models = await fetchModelCatalog(stubClient);
    assert.equal(models.length, 5);

    const alpha = models.find((m) => m.id === 'alpha');
    assert.ok(alpha);
    assert.equal(alpha.name, 'Alpha');
    assert.equal(alpha.defaultEffort, 'high');
    assert.equal(alpha.modelEnum, 'MODEL_ALPHA_HIGH_FIRST');
    assert.deepEqual(alpha.effortVariants, {
      medium: 'MODEL_ALPHA_LOW',
      high: 'MODEL_ALPHA_HIGH_FIRST',
    });
    assert.deepEqual(alpha.rawVariantsById, {
      'alpha-low': { tier: 'medium', modelEnum: 'MODEL_ALPHA_LOW' },
      'alpha-high': { tier: 'high', modelEnum: 'MODEL_ALPHA_HIGH_FIRST' },
    });
    // Dropped duplicate 'alpha' (0.01 quota) did not pollute the kept family's quota (0.3)
    assert.equal(alpha.quota?.remainingFraction, 0.3);

    const beta = models.find((m) => m.id === 'beta');
    assert.ok(beta);
    assert.equal(beta.defaultEffort, 'medium');
    assert.equal(beta.modelEnum, 'MODEL_BETA_MED');

    const gamma = models.find((m) => m.id === 'gamma');
    assert.ok(gamma);
    assert.equal(gamma.defaultEffort, 'xhigh');
    assert.equal(gamma.modelEnum, 'MODEL_GAMMA_XHIGH');

    // Delta had only 1 distinct tier ('low') -> both entries remain ungrouped
    assert.ok(models.some((m) => m.id === 'delta-low' && m.effortVariants === undefined));
    assert.ok(models.some((m) => m.id === 'delta' && m.effortVariants === undefined));
  });
});

describe('formatRelativeReset', () => {
  const baseMs = Date.parse('2026-12-14T12:00:00Z');

  it('handles unparseable strings, elapsed times, sub-minute, minutes, hours, and days', () => {
    assert.equal(formatRelativeReset('not-a-timestamp', baseMs), 'not-a-timestamp');
    assert.equal(formatRelativeReset('2026-12-14T12:00:00Z', baseMs), 'now');
    assert.equal(formatRelativeReset('2026-12-14T11:55:00Z', baseMs), 'now');
    assert.equal(formatRelativeReset('2026-12-14T12:00:45Z', baseMs), '<1m');
    assert.equal(formatRelativeReset('2026-12-14T12:42:30Z', baseMs), '42m');
    assert.equal(formatRelativeReset('2026-12-14T15:00:00Z', baseMs), '3h');
    assert.equal(formatRelativeReset('2026-12-14T15:15:00Z', baseMs), '3h 15m');
    assert.equal(formatRelativeReset('2026-12-16T12:00:00Z', baseMs), '2d');
    assert.equal(formatRelativeReset('2026-12-16T17:30:00Z', baseMs), '2d 5h');
  });
});

describe('formatQuotaStatusPill', () => {
  const mkModel = (remainingFraction) => ({
    id: 'gemini-3-flash',
    modelEnum: 'MODEL_PLACEHOLDER_M18',
    name: 'Gemini 3 Flash',
    contextWindow: 1_048_576,
    maxOutputTokens: 65_536,
    supportsImages: true,
    supportsThinking: true,
    ...(remainingFraction !== undefined ? { quota: { remainingFraction } } : {}),
  });

  it('returns null when model or quota is missing', () => {
    assert.equal(formatQuotaStatusPill(undefined, 'remaining'), null);
    assert.equal(formatQuotaStatusPill(mkModel(undefined), 'remaining'), null);
  });

  it('formats remaining and used percentages with severity thresholds aligned to remainingPct', () => {
    assert.deepEqual(formatQuotaStatusPill(mkModel(0.82), 'remaining'), {
      text: 'AGY 82%',
      level: 'normal',
      remainingPct: 82,
    });
    assert.deepEqual(formatQuotaStatusPill(mkModel(0.82), 'used'), {
      text: 'AGY 18%',
      level: 'normal',
      remainingPct: 82,
    });
    assert.deepEqual(formatQuotaStatusPill(mkModel(0.2), 'remaining'), {
      text: 'AGY 20%',
      level: 'warning',
      remainingPct: 20,
    });
    assert.deepEqual(formatQuotaStatusPill(mkModel(0.2), 'used'), {
      text: 'AGY 80%',
      level: 'warning',
      remainingPct: 20,
    });
    assert.deepEqual(formatQuotaStatusPill(mkModel(0.05), 'remaining'), {
      text: 'AGY 5%',
      level: 'error',
      remainingPct: 5,
    });
    assert.deepEqual(formatQuotaStatusPill(mkModel(-0.1), 'used'), {
      text: 'AGY 100%',
      level: 'error',
      remainingPct: 0,
    });
  });
});

describe('formatQuotaReport', () => {
  const nowMs = Date.parse('2026-12-14T12:00:00Z');

  it('handles empty model list', () => {
    assert.deepEqual(formatQuotaReport([], 'remaining', nowMs), {
      text: 'No models available.',
      level: 'info',
    });
  });

  it('renders 10-cell ASCII bars, relative/raw reset times, and worst-case severity level', () => {
    const models = [
      {
        id: 'claude-opus-5-5',
        modelEnum: 'MODEL_OPUS_HIGH',
        name: 'Claude Opus 5.5',
        contextWindow: 1_048_576,
        maxOutputTokens: 65_536,
        supportsImages: true,
        supportsThinking: true,
        quota: { remainingFraction: 0.8, resetTime: '2026-12-14T14:30:00Z' },
      },
      {
        id: 'gemini-3-flash',
        modelEnum: 'MODEL_FLASH',
        name: 'gemini-3-flash',
        contextWindow: 1_048_576,
        maxOutputTokens: 65_536,
        supportsImages: true,
        supportsThinking: false,
        quota: { remainingFraction: 0.15, resetTime: 'tomorrow-ish' },
      },
      {
        id: 'no-quota-model',
        modelEnum: 'MODEL_NOQ',
        name: 'No Quota',
        contextWindow: 1_048_576,
        maxOutputTokens: 65_536,
        supportsImages: false,
        supportsThinking: false,
      },
    ];

    const warnReport = formatQuotaReport(models, 'remaining', nowMs);
    assert.equal(warnReport.level, 'warning');
    assert.equal(
      warnReport.text,
      [
        '- Claude Opus 5.5 (claude-opus-5-5): [████████░░] 80% remaining (resets in 2h 30m)',
        '- gemini-3-flash: [██░░░░░░░░] 15% remaining (resets tomorrow-ish)',
        '- No Quota (no-quota-model): quota unavailable',
      ].join('\n'),
    );

    const usedReport = formatQuotaReport(
      [
        ...models,
        {
          id: 'low-model',
          modelEnum: 'MODEL_LOW',
          name: 'low-model',
          contextWindow: 1_048_576,
          maxOutputTokens: 65_536,
          supportsImages: false,
          supportsThinking: false,
          quota: { remainingFraction: 0.03, resetTime: '2026-12-14T11:00:00Z' },
        },
      ],
      'used',
      nowMs,
    );
    assert.equal(usedReport.level, 'error');
    assert.equal(
      usedReport.text,
      [
        '- Claude Opus 5.5 (claude-opus-5-5): [██░░░░░░░░] 20% used (resets in 2h 30m)',
        '- gemini-3-flash: [█████████░] 85% used (resets tomorrow-ish)',
        '- No Quota (no-quota-model): quota unavailable',
        '- low-model: [██████████] 97% used (resets now)',
      ].join('\n'),
    );
  });
});

describe('fake-lgsvr binary wire contract alignment (pagination, fork, shallow MCP refresh, concurrent turns, durable store)', () => {
  it('enforces 256-step clamping, strict ForkConversation bounds, shallow RefreshMcpServers, per-cascade MCP meta, and trajectoryStore persistence', async () => {
    const bridge = await createMcpBridge();
    const store = createTrajectoryStore();
    let fake1 = null;
    let fake2 = null;

    try {
      bridge.setTools([
        { name: 'tool_v1', description: 'v1', inputSchema: { type: 'object' } },
      ]);

      fake1 = await createFakeLgsvr({
        mcpUrl: bridge.url,
        mcpToken: bridge.token,
        trajectoryStore: store,
      });

      const client1 = new ConnectClient({ baseUrl: fake1.baseUrl, csrfToken: fake1.csrfToken });

      // 1. Catalog works against fake-lgsvr
      const catalog = await fetchModelCatalog(client1);
      assert.equal(catalog.length, 3);

      // 2. RefreshMcpServers: initial load succeeds, non-shallow skips, shallow reloads in place
      await client1.refreshMcpServers({});
      assert.equal(fake1.mcpTools.length, 1);
      assert.equal(fake1.refreshCalls.at(-1)?.reloaded, true);

      bridge.setTools([
        { name: 'tool_v1', description: 'v1', inputSchema: { type: 'object' } },
        { name: 'tool_v2', description: 'v2', inputSchema: { type: 'object' } },
      ]);

      // Non-shallow RefreshMcpServers({}) skips append once host is already loaded
      await client1.refreshMcpServers({});
      assert.equal(fake1.mcpTools.length, 1);
      assert.equal(fake1.refreshCalls.at(-1)?.reloaded, false);

      // Shallow RefreshMcpServers({ shallow: true, serverName: 'host' }) reloads tools in place
      await client1.refreshMcpServers({ shallow: true, serverName: 'host' });
      assert.equal(fake1.mcpTools.length, 2);
      assert.equal(fake1.refreshCalls.at(-1)?.reloaded, true);

      // 3. Seed > 256 steps and verify 256-step page clamping + negative stepOffset rejection
      const seededSteps = Array.from({ length: 300 }, (_, idx) => ({
        type: idx % 2 === 0 ? 'CORTEX_STEP_TYPE_USER_INPUT' : 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
        status: 'CORTEX_STEP_STATUS_DONE',
        plannerResponse: idx % 2 === 1 ? { response: `r-${idx}` } : undefined,
      }));
      fake1.seedSteps('cas-300', seededSteps);

      const firstPage = await client1.getCascadeTrajectorySteps({ cascadeId: 'cas-300' });
      assert.equal(firstPage.steps?.length, TRAJECTORY_STEPS_PAGE_SIZE);

      await assert.rejects(
        () => client1.getCascadeTrajectorySteps({ cascadeId: 'cas-300', stepOffset: -1 }),
        (err) => err instanceof LgsvrError && err.code === 'invalid_argument',
      );

      const all300 = await fetchAllTrajectorySteps(client1, 'cas-300');
      assert.equal(all300.length, 300);

      // 4. ForkConversation: rejects USER_INPUT step (0), accepts turn-boundary step (1), returns { newCascadeId, forkedAtStepIndex }
      fake1.seedSteps(
        'cas-fork',
        [
          { type: 'CORTEX_STEP_TYPE_USER_INPUT', status: 'CORTEX_STEP_STATUS_DONE' },
          {
            type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
            status: 'CORTEX_STEP_STATUS_DONE',
            plannerResponse: { response: 'turn1' },
          },
        ],
        {
          generatorMetadata: [{ chatModel: { usage: { inputTokens: 10, outputTokens: 5 } } }],
          metaStepIndices: [1],
        },
      );
      await assert.rejects(
        () => client1.forkConversation({ sourceCascadeId: 'cas-fork', forkAtStepIndex: 0 }),
        (err) => err instanceof LgsvrError && err.code === 'failed_precondition',
      );
      const forkRes = await client1.forkConversation({
        sourceCascadeId: 'cas-fork',
        forkAtStepIndex: 1,
      });
      assert.ok(typeof forkRes.newCascadeId === 'string' && forkRes.newCascadeId.length > 0);
      assert.equal(forkRes.forkedAtStepIndex, 1);

      // 5. Concurrent multi-cascade turns with per-cascade _meta["antigravity.google/conversation_id"]
      const cA = (await client1.startCascade({ source: 1, requestedModel: 'MODEL_PLACEHOLDER_M18' }))
        .cascadeId;
      const cB = (await client1.startCascade({ source: 1, requestedModel: 'MODEL_PLACEHOLDER_M18' }))
        .cascadeId;

      const seenBridgeCalls = [];
      bridge.registerCascadeHandler(cA, async (name, args) => {
        seenBridgeCalls.push({ cascadeId: cA, name, args });
        return { content: [{ type: 'text', text: 'res-A' }] };
      });
      bridge.registerCascadeHandler(cB, async (name, args) => {
        seenBridgeCalls.push({ cascadeId: cB, name, args });
        return { content: [{ type: 'text', text: 'res-B' }] };
      });

      fake1.enqueueScenarioForCascade(cA, {
        delayMs: 15,
        toolBatches: [[{ id: 'call-a', name: 'tool_v1', args: { who: 'A' } }]],
        postToolText: ['done-A'],
      });
      fake1.enqueueScenarioForCascade(cB, {
        delayMs: 5,
        toolBatches: [[{ id: 'call-b', name: 'tool_v2', args: { who: 'B' } }]],
        postToolText: ['done-B'],
      });

      const waitIdle = async (cid) => {
        const ac = new AbortController();
        const stream = client1.streamAgentStateUpdates(
          { conversationId: cid, subscriberId: `sub-${cid}` },
          {
            signal: ac.signal,
            onOpen: () => {
              void client1.sendUserCascadeMessage({
                cascadeId: cid,
                items: [{ text: `hi ${cid}` }],
                cascadeConfig: { plannerConfig: { requestedModel: { model: 'MODEL_PLACEHOLDER_M18' } } },
                blocking: false,
              });
            },
          },
        );
        let sawRunning = false;
        try {
          for await (const frame of stream) {
            if (frame.update?.status === 'CASCADE_RUN_STATUS_RUNNING') sawRunning = true;
            if (sawRunning && frame.update?.status === 'CASCADE_RUN_STATUS_IDLE') {
              ac.abort();
              break;
            }
          }
        } catch (err) {
          if (!(err instanceof LgsvrError && err.code === 'canceled')) throw err;
        }
      };

      await Promise.all([waitIdle(cA), waitIdle(cB)]);
      assert.equal(seenBridgeCalls.length, 2);

      // 7. Simulated server crash & restart preserves all trajectories via shared trajectoryStore
      await fake1.simulateExit(1, null);
      fake1 = null;

      fake2 = await createFakeLgsvr({
        mcpUrl: bridge.url,
        mcpToken: bridge.token,
        trajectoryStore: store,
      });
      const client2 = new ConnectClient({ baseUrl: fake2.baseUrl, csrfToken: fake2.csrfToken });
      const recoveredA = await fetchAllTrajectorySteps(client2, cA);
      const recovered300 = await fetchAllTrajectorySteps(client2, 'cas-300');
      assert.equal(recoveredA.length, 4); // USER_INPUT, PLANNER(tool_use), MCP_TOOL, PLANNER(done-A)
      assert.equal(recovered300.length, 300);
    } finally {
      if (fake1) await fake1.close();
      if (fake2) await fake2.close();
      await bridge.close();
    }
  });
});

describe('Persisted model catalog schema, sanitization & disk seeding (Cold-Start Spec §3.1)', () => {
  it('stripModelQuota and serializeModelCatalogForDisk strip quota, clone nested maps, and cap at 256 models', () => {
    assert.equal(MODEL_CATALOG_DISK_VERSION, 1);
    assert.equal(MAX_MODEL_CATALOG_DISK_BYTES, 2 * 1024 * 1024);
    assert.equal(MAX_PERSISTED_CATALOG_MODELS, 256);

    const original = {
      id: 'claude-sonnet-4-6',
      modelEnum: 'MODEL_CLAUDE_SONNET_HIGH',
      name: 'Claude Sonnet 4.6',
      contextWindow: 1_000_000,
      maxOutputTokens: 65_536,
      supportsImages: true,
      supportsThinking: true,
      thinkingLevel: 'high',
      effortVariants: { low: 'MODEL_CLAUDE_SONNET_LOW', high: 'MODEL_CLAUDE_SONNET_HIGH' },
      defaultEffort: 'high',
      rawVariantsById: {
        'claude-sonnet-4-6-low': { tier: 'low', modelEnum: 'MODEL_CLAUDE_SONNET_LOW' },
        'claude-sonnet-4-6-high': { tier: 'high', modelEnum: 'MODEL_CLAUDE_SONNET_HIGH' },
      },
      quota: { remainingFraction: 0.42, resetTime: '2026-12-15T00:00:00Z' },
    };

    const stripped = stripModelQuota(original);
    assert.equal('quota' in stripped, false);
    assert.deepEqual(stripped.effortVariants, original.effortVariants);
    assert.equal(stripped.defaultEffort, 'high');
    assert.deepEqual(stripped.rawVariantsById, original.rawVariantsById);

    // Mutating returned nested objects must not mutate original
    stripped.effortVariants.low = 'MUTATED';
    stripped.rawVariantsById['claude-sonnet-4-6-low'].modelEnum = 'MUTATED';
    assert.equal(original.effortVariants.low, 'MODEL_CLAUDE_SONNET_LOW');
    assert.equal(original.rawVariantsById['claude-sonnet-4-6-low'].modelEnum, 'MODEL_CLAUDE_SONNET_LOW');

    const manyModels = Array.from({ length: 300 }, (_, i) => ({
      ...original,
      id: `model-${i}`,
      modelEnum: `MODEL_ENUM_${i}`,
      name: `Model ${i}`,
    }));
    const payload = serializeModelCatalogForDisk(manyModels, { savedAt: 1_700_000_000_123.9 });
    assert.equal(payload.version, 1);
    assert.equal(payload.savedAt, 1_700_000_000_123);
    assert.equal(payload.models.length, MAX_PERSISTED_CATALOG_MODELS);
    assert.equal(payload.models[0]?.id, 'model-0');
    assert.equal(payload.models[255]?.id, 'model-255');
    for (const m of payload.models) {
      assert.equal('quota' in m, false);
    }
  });

  it('parsePersistedModelCatalog round-trips valid v1 JSON (with BOM), strips hand-injected quota, and rejects malformed envelopes', () => {
    const validPayload = {
      version: 1,
      savedAt: 1_700_000_000_000,
      models: [
        {
          id: 'gemini-3-pro',
          modelEnum: 'MODEL_GEMINI_3_PRO_HIGH',
          name: 'Gemini 3 Pro',
          contextWindow: 1_048_576,
          maxOutputTokens: 65_536,
          supportsImages: true,
          supportsThinking: true,
          thinkingLevel: 'high',
          effortVariants: { low: 'MODEL_GEMINI_3_PRO_LOW', high: 'MODEL_GEMINI_3_PRO_HIGH' },
          defaultEffort: 'high',
          rawVariantsById: {
            'gemini-3-pro-low': { tier: 'low', modelEnum: 'MODEL_GEMINI_3_PRO_LOW' },
            'gemini-3-pro-high': { tier: 'high', modelEnum: 'MODEL_GEMINI_3_PRO_HIGH' },
          },
          // Hand-injected quota on disk must be stripped unconditionally
          quota: { remainingFraction: 0.99, resetTime: '2026-12-31T00:00:00Z' },
        },
      ],
    };

    const parsed = parsePersistedModelCatalog(`\uFEFF${JSON.stringify(validPayload)}`);
    assert.ok(Array.isArray(parsed));
    assert.equal(parsed.length, 1);
    assert.equal(parsed[0].id, 'gemini-3-pro');
    assert.equal('quota' in parsed[0], false);
    assert.equal(parsed[0].contextWindow, 1_048_576);
    assert.equal(parsed[0].maxOutputTokens, 65_536);
    assert.equal(parsed[0].defaultEffort, 'high');
    assert.deepEqual(parsed[0].effortVariants, validPayload.models[0].effortVariants);
    assert.deepEqual(parsed[0].rawVariantsById, validPayload.models[0].rawVariantsById);

    // Malformed outer envelopes return null
    assert.equal(parsePersistedModelCatalog('{not valid json'), null);
    assert.equal(parsePersistedModelCatalog('[]'), null);
    assert.equal(parsePersistedModelCatalog('null'), null);
    assert.equal(parsePersistedModelCatalog(JSON.stringify({ version: 2, savedAt: 1, models: [] })), null);
    assert.equal(parsePersistedModelCatalog(JSON.stringify({ version: 1, savedAt: '100', models: [] })), null);
    assert.equal(parsePersistedModelCatalog(JSON.stringify({ version: 1, savedAt: -1, models: [] })), null);
    assert.equal(parsePersistedModelCatalog(JSON.stringify({ version: 1, models: [] })), null);
    assert.equal(parsePersistedModelCatalog(JSON.stringify({ version: 1, savedAt: 0, models: {} })), null);
  });

  it('parsePersistedModelCatalog sanitizes malformed entries, clamps limits, filters variants, deduplicates by id, and caps at 256', () => {
    const raw = JSON.stringify({
      version: 1,
      savedAt: 0,
      models: [
        null,
        { id: '', modelEnum: 'MODEL_A' },
        { id: 'MODEL_UNSPECIFIED', modelEnum: 'MODEL_A' },
        { id: 'm-bad-enum', modelEnum: 'MODEL_UNKNOWN' },
        {
          id: '  m-clean  ',
          modelEnum: '  MODEL_CLEAN  ',
          name: '   ',
          contextWindow: 500, // below 1024 -> DEFAULT_CONTEXT_WINDOW
          maxOutputTokens: 9_999_999, // clamped to contextWindow
          supportsImages: 'yes', // strict boolean -> false
          supportsThinking: true,
          effortVariants: {
            bogus: 'MODEL_BOGUS',
            low: '  MODEL_CLEAN_LOW  ',
            high: '   ',
          },
          defaultEffort: 'high', // not in filtered effortVariants -> dropped
          rawVariantsById: {
            '': { tier: 'low', modelEnum: 'MODEL_X' },
            'v-bad': { tier: 'invalid', modelEnum: 'MODEL_X' },
            'v-good': { tier: 'low', modelEnum: 'MODEL_CLEAN_LOW' },
          },
          quota: { remainingFraction: 0.5 },
        },
        // Duplicate id -> dropped (keep first-seen)
        {
          id: 'm-clean',
          modelEnum: 'MODEL_CLEAN_DUP',
          name: 'Duplicate',
          contextWindow: 200_000,
          maxOutputTokens: 4_096,
          supportsImages: true,
          supportsThinking: false,
        },
        // Valid entry with small valid contextWindow to test maxOutputTokens clamp
        {
          id: 'm-small',
          modelEnum: 'MODEL_SMALL',
          name: 'Small Model',
          contextWindow: 4_096,
          maxOutputTokens: 8_192,
          supportsImages: false,
          supportsThinking: false,
        },
      ],
    });

    const parsed = parsePersistedModelCatalog(raw);
    assert.ok(Array.isArray(parsed));
    assert.equal(parsed.length, 2);

    assert.deepEqual(parsed[0], {
      id: 'm-clean',
      modelEnum: 'MODEL_CLEAN',
      name: 'm-clean',
      contextWindow: DEFAULT_CONTEXT_WINDOW,
      maxOutputTokens: DEFAULT_CONTEXT_WINDOW,
      supportsImages: false,
      supportsThinking: true,
      effortVariants: { low: 'MODEL_CLEAN_LOW' },
      rawVariantsById: { 'v-good': { tier: 'low', modelEnum: 'MODEL_CLEAN_LOW' } },
    });

    assert.deepEqual(parsed[1], {
      id: 'm-small',
      modelEnum: 'MODEL_SMALL',
      name: 'Small Model',
      contextWindow: 4_096,
      maxOutputTokens: 4_096,
      supportsImages: false,
      supportsThinking: false,
    });

    // Verify 256-model cap even when input has >256 unique models
    const oversized = JSON.stringify({
      version: 1,
      savedAt: 10,
      models: Array.from({ length: 280 }, (_, i) => ({
        id: `cap-${i}`,
        modelEnum: `MODEL_CAP_${i}`,
        name: `Cap ${i}`,
        contextWindow: 100_000,
        maxOutputTokens: 8_192,
        supportsImages: false,
        supportsThinking: false,
      })),
    });
    const capped = parsePersistedModelCatalog(oversized);
    assert.equal(capped?.length, 256);
    assert.equal(capped?.[255]?.id, 'cap-255');
  });

  it('ModelCatalogCache.seedFromDisk and hasLiveSnapshot preserve non-fresh state even at now=0 and refresh on live get()', async () => {
    let nowMs = 0;
    const cache = new ModelCatalogCache({ ttlMs: 120_000, now: () => nowMs });

    assert.equal(cache.peek(), null);
    assert.equal(cache.isFresh(), false);
    assert.equal(cache.hasLiveSnapshot(), false);

    // Empty array is ignored
    assert.equal(cache.seedFromDisk([]), false);
    assert.equal(cache.peek(), null);

    const seededInput = [
      {
        id: 'gemini-3-pro',
        modelEnum: 'MODEL_GEMINI_3_PRO',
        name: 'Gemini 3 Pro',
        contextWindow: 1_000_000,
        maxOutputTokens: 65_536,
        supportsImages: true,
        supportsThinking: true,
        quota: { remainingFraction: 0.77, resetTime: '2026-12-15T00:00:00Z' },
      },
    ];
    assert.equal(cache.seedFromDisk(seededInput), true);
    assert.equal(cache.peek()?.length, 1);
    assert.equal(cache.peek()?.[0]?.quota, undefined);
    // Non-fresh even when fake clock is at 0
    assert.equal(cache.isFresh(), false);
    assert.equal(cache.hasLiveSnapshot(), false);

    // Cannot overwrite already-populated cache
    assert.equal(cache.seedFromDisk([{ ...seededInput[0], id: 'other' }]), false);
    assert.equal(cache.peek()?.[0]?.id, 'gemini-3-pro');

    // Live get() with force: false still fetches from server
    nowMs = 1_000;
    let fetchCalls = 0;
    const fakeClient = {
      async getAvailableModels() {
        fetchCalls += 1;
        return {
          response: {
            models: {
              'gemini-3-pro': {
                model: 'MODEL_GEMINI_3_PRO',
                displayName: 'Gemini 3 Pro Live',
                maxTokens: 1_000_000,
                maxOutputTokens: 65_536,
                supportsImages: true,
                supportsThinking: true,
                quotaInfo: { remainingFraction: 0.85 },
              },
            },
          },
        };
      },
    };

    const live = await cache.get(fakeClient, { force: false });
    assert.equal(fetchCalls, 1);
    assert.equal(live.length, 1);
    assert.equal(live[0]?.name, 'Gemini 3 Pro Live');
    assert.equal(live[0]?.quota?.remainingFraction, 0.85);
    assert.equal(cache.isFresh(), true);
    assert.equal(cache.hasLiveSnapshot(), true);

    // seedFromDisk does not overwrite live cache
    assert.equal(cache.seedFromDisk(seededInput), false);
    assert.equal(cache.peek()?.[0]?.name, 'Gemini 3 Pro Live');

    // After TTL expiry: isFresh() becomes false while hasLiveSnapshot() stays true
    nowMs = 121_001;
    assert.equal(cache.isFresh(), false);
    assert.equal(cache.hasLiveSnapshot(), true);
  });

  it('findCatalogModel guards rawVariantsById against Object.prototype keys, parsePersistedModelCatalog skips __proto__ keys, and groupEffortFamilies avoids ungrouped ID collisions', async () => {
    const models = [
      {
        id: 'claude-sonnet',
        modelEnum: 'MODEL_CLAUDE_SONNET_HIGH',
        name: 'Claude Sonnet',
        contextWindow: 1_000_000,
        maxOutputTokens: 65_536,
        supportsImages: true,
        supportsThinking: true,
        rawVariantsById: {
          'claude-sonnet-high': { tier: 'high', modelEnum: 'MODEL_CLAUDE_SONNET_HIGH' },
        },
      },
    ];
    assert.equal(findCatalogModel(models, 'toString'), undefined);
    assert.equal(findCatalogModel(models, 'constructor'), undefined);
    assert.equal(findCatalogModel(models, 'claude-sonnet-high')?.id, 'claude-sonnet');

    const tamperedJson = JSON.stringify({
      version: 1,
      savedAt: 1_700_000_000_000,
      models: [
        {
          id: 'gemini-3-pro',
          modelEnum: 'MODEL_GEMINI_3_PRO',
          name: 'Gemini 3 Pro',
          contextWindow: 1_048_576,
          maxOutputTokens: 65_536,
          supportsImages: true,
          supportsThinking: true,
          rawVariantsById: {
            ['__proto__']: { tier: 'high', modelEnum: 'MODEL_HIJACK' },
            constructor: { tier: 'low', modelEnum: 'MODEL_CTOR' },
            prototype: { tier: 'medium', modelEnum: 'MODEL_PROTO' },
            'gemini-3-pro-high': { tier: 'high', modelEnum: 'MODEL_GEMINI_3_PRO_HIGH' },
          },
        },
      ],
    });
    assert.equal(tamperedJson.includes('"__proto__"'), true);
    const parsed = parsePersistedModelCatalog(tamperedJson);
    assert.ok(parsed);
    assert.equal(parsed.length, 1);
    const parsedRaw = parsed[0]?.rawVariantsById;
    assert.ok(parsedRaw);
    assert.equal(Object.getPrototypeOf(parsedRaw), Object.prototype);
    assert.equal(Object.hasOwn(parsedRaw, '__proto__'), false);
    assert.equal(Object.hasOwn(parsedRaw, 'constructor'), false);
    assert.equal(Object.hasOwn(parsedRaw, 'prototype'), false);
    assert.deepEqual(Object.keys(parsedRaw), ['gemini-3-pro-high']);

    const collided = await fetchModelCatalog({
      async getAvailableModels() {
        return {
          response: {
            models: {
              'claude-sonnet': {
                displayName: 'Claude Sonnet Base',
                model: 'MODEL_CLAUDE_SONNET_BASE',
                maxTokens: 1_048_576,
                maxOutputTokens: 65_536,
                supportsImages: true,
                supportsThinking: false,
              },
              'claude-sonnet-low': {
                displayName: 'Claude Sonnet Low',
                model: 'MODEL_CLAUDE_SONNET_LOW',
                maxTokens: 1_048_576,
                maxOutputTokens: 65_536,
                supportsImages: true,
                supportsThinking: true,
                thinkingLevel: 'low',
              },
              'claude-sonnet-high': {
                displayName: 'Claude Sonnet High',
                model: 'MODEL_CLAUDE_SONNET_HIGH',
                maxTokens: 1_048_576,
                maxOutputTokens: 65_536,
                supportsImages: true,
                supportsThinking: true,
                thinkingLevel: 'high',
              },
            },
          },
        };
      },
    });
    const ids = collided.map((m) => m.id);
    assert.equal(ids.filter((id) => id === 'claude-sonnet').length, 1);
    assert.deepEqual(ids, ['claude-sonnet', 'claude-sonnet-low', 'claude-sonnet-high']);
  });
});
