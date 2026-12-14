import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as http from 'node:http';
import { ConnectClient } from '../src/connect-client.ts';
import { LgsvrError } from '../src/types.ts';
import {
  DEFAULT_CONTEXT_WINDOW,
  DEFAULT_MAX_OUTPUT_TOKENS,
  FALLBACK_CATALOG_MODELS,
  ModelCatalogCache,
  fetchModelCatalog,
  formatQuotaSummary,
  getFallbackCatalogModels,
  toProviderModelConfigs,
} from '../src/catalog.ts';

const GET_AVAILABLE_MODELS_PATH =
  '/exa.language_server_pb.LanguageServerService/GetAvailableModels';

async function withStubServer(handler, fn) {
  const server = http.createServer(handler);
  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', resolve);
  });
  const addr = server.address();
  assert.ok(addr && typeof addr === 'object');
  const baseUrl = `http://127.0.0.1:${addr.port}`;
  try {
    await fn({ baseUrl, server });
  } finally {
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  }
}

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
              'disabled-entry': { model: 'MODEL_X', disabled: true },
              'unsupported-entry': { model: 'MODEL_Y', supported: false },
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
                maxTokens: 500, // below min valid context -> fallback to DEFAULT_CONTEXT_WINDOW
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

    // missing-fields
    assert.deepEqual(models[0], {
      id: 'missing-fields',
      modelEnum: 'MODEL_PLACEHOLDER_M18',
      name: 'missing-fields',
      contextWindow: DEFAULT_CONTEXT_WINDOW,
      maxOutputTokens: DEFAULT_MAX_OUTPUT_TOKENS,
      supportsImages: false,
      supportsThinking: false,
    });

    // clamped-output: maxOutputTokens clamped to contextWindow, quota clamped to 1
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

    // negative-quota: context fallback + quota clamped to 0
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

    // key-as-enum: missing wire.model falls back to map key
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
    const emptyRes1 = await fetchModelCatalog({ async getAvailableModels() { return {}; } });
    assert.deepEqual(emptyRes1, []);

    const emptyRes2 = await fetchModelCatalog({
      async getAvailableModels() {
        return { response: { models: null } };
      },
    });
    assert.deepEqual(emptyRes2, []);
  });
});

describe('toProviderModelConfigs (Pi 1.9.1 ProviderModelConfig contract)', () => {
  it('maps CatalogModel entries to Pi ProviderChatModelConfig fields accurately', () => {
    const catalog = [
      {
        id: 'claude-opus-5-5-high',
        modelEnum: 'MODEL_PLACEHOLDER_M402',
        name: 'Claude Opus 5.5 High',
        contextWindow: 1048576,
        maxOutputTokens: 65536,
        supportsImages: true,
        supportsThinking: true,
        thinkingLevel: 'high',
        quota: { remainingFraction: 0.9, resetTime: '2026-12-15T00:00:00Z' },
      },
      {
        id: 'plain-text-model',
        modelEnum: 'MODEL_PLACEHOLDER_M99',
        name: 'Plain Text',
        contextWindow: 32768,
        maxOutputTokens: 65536, // exceeds contextWindow -> must clamp
        supportsImages: false,
        supportsThinking: false,
      },
    ];

    const configs = toProviderModelConfigs(catalog);
    assert.equal(configs.length, 2);

    assert.deepEqual(configs[0], {
      id: 'claude-opus-5-5-high',
      name: 'Claude Opus 5.5 High',
      input: ['text', 'image'],
      reasoning: true,
      thinkingLevelMap: {
        minimal: 'minimal',
        low: 'low',
        medium: 'medium',
        high: 'high',
      },
      cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
      contextWindow: 1048576,
      maxTokens: 65536,
    });

    assert.deepEqual(configs[1], {
      id: 'plain-text-model',
      name: 'Plain Text',
      input: ['text'],
      reasoning: false,
      cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
      contextWindow: 32768,
      maxTokens: 32768,
    });
    assert.equal('thinkingLevelMap' in configs[1], false);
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

describe('fallback catalog models & ModelCatalogCache', () => {
  it('provides frozen fallback models and mutable copies compatible with toProviderModelConfigs', () => {
    assert.ok(FALLBACK_CATALOG_MODELS.length >= 1);
    assert.ok(Object.isFrozen(FALLBACK_CATALOG_MODELS));

    const copy = getFallbackCatalogModels();
    assert.equal(copy.length, FALLBACK_CATALOG_MODELS.length);
    copy[0].name = 'Mutated';
    assert.notEqual(FALLBACK_CATALOG_MODELS[0].name, 'Mutated');

    const providerConfigs = toProviderModelConfigs(FALLBACK_CATALOG_MODELS);
    for (const cfg of providerConfigs) {
      assert.ok(cfg.id.length > 0);
      assert.ok(cfg.name.length > 0);
      assert.ok(cfg.contextWindow >= 1000000);
      assert.ok(cfg.maxTokens > 0 && cfg.maxTokens <= cfg.contextWindow);
      assert.deepEqual(cfg.cost, { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 });
    }
  });

  it('caches fetched catalog within TTL and supports force refresh and invalidate', async () => {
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
    // findModel falls back to FALLBACK_CATALOG_MODELS before first fetch
    assert.equal(cache.findModel('MODEL_PLACEHOLDER_M18')?.id, 'gemini-3-flash');

    const first = await cache.get(stubClient);
    assert.equal(calls, 1);
    assert.equal(first[0]?.name, 'Gemini 3 Flash #1');
    assert.equal(cache.isFresh(), true);

    // Within TTL -> cached
    nowMs += 60_000;
    const second = await cache.get(stubClient);
    assert.equal(calls, 1);
    assert.equal(second[0]?.name, 'Gemini 3 Flash #1');

    // Force refresh -> refetches
    const forced = await cache.get(stubClient, { force: true });
    assert.equal(calls, 2);
    assert.equal(forced[0]?.name, 'Gemini 3 Flash #2');

    // Past TTL -> refetches
    nowMs += 120_001;
    assert.equal(cache.isFresh(), false);
    const expired = await cache.get(stubClient);
    assert.equal(calls, 3);
    assert.equal(expired[0]?.name, 'Gemini 3 Flash #3');

    // Invalidate -> clears cache
    cache.invalidate();
    assert.equal(cache.peek(), null);
    assert.equal(cache.isFresh(), false);
  });
});
