/// <reference types="node" />

/**
 * L2 Model Catalog & Quota snapshot (Spec §2.2, §3.7, §3.8).
 *
 * Exclusive owner of `GetAvailableModels({})`:
 * - Parses live model inventory, 1M context windows, max output tokens, capabilities,
 *   and real-time quota snapshots from `language_server.exe`
 * - Maps `CatalogModel[]` to Pi 1.9.1 `ProviderModelConfig[]`
 * - Formats `/agy-lgsvr quota` summaries
 * - Provides static fallback placeholder models prior to server startup / `refreshModels`
 *
 * Strictly L2: runtime dependencies are limited to `./types.ts` and `./connect-client.ts`.
 */

import type { ThinkingLevelMap } from '@earendil-works/pi-ai';
import type { ProviderModelConfig } from '@earendil-works/pi-coding-agent';
import type { ConnectClient } from './connect-client.ts';
import { DEFAULT_CONFIG } from './types.ts';
import type { CatalogModel, ModelQuotaInfo, WireAvailableModel } from './types.ts';

export const DEFAULT_CONTEXT_WINDOW = 1_000_000;
export const DEFAULT_MAX_OUTPUT_TOKENS = 65_536;
const MIN_VALID_CONTEXT_WINDOW = 1_024;

export type QuotaDisplayMode = 'remaining' | 'used';

export type CatalogClient = Pick<ConnectClient, 'getAvailableModels'>;

const UNSUPPORTED_MODEL_ENUMS: ReadonlySet<string> = new Set([
  'MODEL_UNSPECIFIED',
  'MODEL_UNKNOWN',
]);

/**
 * Built-in static placeholder models used before `language_server.exe` starts
 * or before Pi invokes `refreshModels`.
 */
export const FALLBACK_CATALOG_MODELS: readonly CatalogModel[] = Object.freeze([
  Object.freeze({
    id: 'gemini-3-flash',
    modelEnum: 'MODEL_PLACEHOLDER_M18',
    name: 'Gemini 3 Flash',
    contextWindow: 1_048_576,
    maxOutputTokens: DEFAULT_MAX_OUTPUT_TOKENS,
    supportsImages: true,
    supportsThinking: true,
  }),
  Object.freeze({
    id: 'claude-opus-5-5-high',
    modelEnum: 'MODEL_PLACEHOLDER_M402',
    name: 'Claude Opus 5.5 High',
    contextWindow: 1_048_576,
    maxOutputTokens: DEFAULT_MAX_OUTPUT_TOKENS,
    supportsImages: true,
    supportsThinking: true,
  }),
]);

/**
 * Returns mutable shallow copies of the built-in fallback catalog models.
 */
export function getFallbackCatalogModels(): CatalogModel[] {
  return FALLBACK_CATALOG_MODELS.map((model) => ({
    ...model,
    ...(model.quota ? { quota: { ...model.quota } } : {}),
  }));
}

function isPlainRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function parseNonEmptyString(value: unknown): string | undefined {
  if (typeof value !== 'string') {
    return undefined;
  }
  const trimmed = value.trim();
  return trimmed.length > 0 ? trimmed : undefined;
}

function parseFiniteNumber(value: unknown): number | undefined {
  if (typeof value === 'number') {
    return Number.isFinite(value) ? value : undefined;
  }
  if (typeof value === 'string') {
    const trimmed = value.trim();
    if (trimmed.length === 0) {
      return undefined;
    }
    const parsed = Number(trimmed);
    return Number.isFinite(parsed) ? parsed : undefined;
  }
  return undefined;
}

function parsePositiveInt(value: unknown): number | undefined {
  const num = parseFiniteNumber(value);
  if (num === undefined || num <= 0) {
    return undefined;
  }
  return Math.floor(num);
}

function isExplicitlyUnavailable(raw: Record<string, unknown>): boolean {
  if (raw['disabled'] === true) {
    return true;
  }
  if (raw['supported'] === false || raw['isSupported'] === false || raw['available'] === false) {
    return true;
  }
  return false;
}

function parseQuotaInfo(rawQuota: unknown): ModelQuotaInfo | undefined {
  if (!isPlainRecord(rawQuota)) {
    return undefined;
  }
  const rawFraction = parseFiniteNumber(rawQuota['remainingFraction']);
  if (rawFraction === undefined) {
    return undefined;
  }
  const remainingFraction = Math.min(1, Math.max(0, rawFraction));
  const resetTime = parseNonEmptyString(rawQuota['resetTime']);
  return resetTime !== undefined ? { remainingFraction, resetTime } : { remainingFraction };
}

function parseWireModel(rawKey: string, rawValue: unknown): CatalogModel | undefined {
  if (!isPlainRecord(rawValue)) {
    return undefined;
  }
  if (isExplicitlyUnavailable(rawValue)) {
    return undefined;
  }

  const wire = rawValue as WireAvailableModel;
  const key = parseNonEmptyString(rawKey);
  const wireModelEnum = parseNonEmptyString(wire.model);

  const id = key ?? wireModelEnum;
  const modelEnum = wireModelEnum ?? key;

  if (id === undefined || modelEnum === undefined) {
    return undefined;
  }
  if (UNSUPPORTED_MODEL_ENUMS.has(id) || UNSUPPORTED_MODEL_ENUMS.has(modelEnum)) {
    return undefined;
  }

  const name = parseNonEmptyString(wire.displayName) ?? id;

  const parsedContext = parsePositiveInt(wire.maxTokens);
  const contextWindow =
    parsedContext !== undefined && parsedContext >= MIN_VALID_CONTEXT_WINDOW
      ? parsedContext
      : DEFAULT_CONTEXT_WINDOW;

  const parsedMaxOutput = parsePositiveInt(wire.maxOutputTokens);
  const maxOutputTokens = Math.min(
    parsedMaxOutput ?? DEFAULT_MAX_OUTPUT_TOKENS,
    contextWindow,
  );

  const supportsImages = wire.supportsImages === true;
  const supportsThinking = wire.supportsThinking === true;
  const thinkingLevel = parseNonEmptyString(wire.thinkingLevel);
  const quota = parseQuotaInfo(wire.quotaInfo);

  const result: CatalogModel = {
    id,
    modelEnum,
    name,
    contextWindow,
    maxOutputTokens,
    supportsImages,
    supportsThinking,
  };

  if (thinkingLevel !== undefined) {
    result.thinkingLevel = thinkingLevel;
  }
  if (quota !== undefined) {
    result.quota = quota;
  }

  return result;
}

/**
 * Fetches and normalizes the live model catalog and quota snapshot from
 * `language_server.exe` via `GetAvailableModels({})`.
 */
export async function fetchModelCatalog(
  client: CatalogClient,
  signal?: AbortSignal,
): Promise<CatalogModel[]> {
  const res = await client.getAvailableModels({}, signal !== undefined ? { signal } : undefined);
  const modelsMap = res?.response?.models;
  if (!isPlainRecord(modelsMap)) {
    return [];
  }

  const catalog: CatalogModel[] = [];
  for (const [rawKey, rawValue] of Object.entries(modelsMap)) {
    const parsed = parseWireModel(rawKey, rawValue);
    if (parsed !== undefined) {
      catalog.push(parsed);
    }
  }
  return catalog;
}

function buildThinkingLevelMap(model: CatalogModel): ThinkingLevelMap | undefined {
  if (!model.supportsThinking) {
    return undefined;
  }
  return {
    minimal: 'minimal',
    low: 'low',
    medium: 'medium',
    high: 'high',
  };
}

/**
 * Maps internal `CatalogModel` entries to Pi 1.9.1 `ProviderModelConfig` entries.
 * Note: Pi's `maxTokens` field represents maximum output tokens (Spec §3.8).
 */
export function toProviderModelConfigs(models: readonly CatalogModel[]): ProviderModelConfig[] {
  return models.map((model): ProviderModelConfig => {
    const contextWindow =
      Number.isFinite(model.contextWindow) && model.contextWindow >= MIN_VALID_CONTEXT_WINDOW
        ? Math.floor(model.contextWindow)
        : DEFAULT_CONTEXT_WINDOW;
    const rawMaxOut =
      Number.isFinite(model.maxOutputTokens) && model.maxOutputTokens > 0
        ? Math.floor(model.maxOutputTokens)
        : DEFAULT_MAX_OUTPUT_TOKENS;
    const maxTokens = Math.min(rawMaxOut, contextWindow);
    const thinkingLevelMap = buildThinkingLevelMap(model);

    return {
      id: model.id,
      name: model.name,
      input: model.supportsImages ? ['text', 'image'] : ['text'],
      reasoning: model.supportsThinking,
      ...(thinkingLevelMap !== undefined ? { thinkingLevelMap } : {}),
      cost: {
        input: 0,
        output: 0,
        cacheRead: 0,
        cacheWrite: 0,
      },
      contextWindow,
      maxTokens,
    };
  });
}

/**
 * Formats live model quota information for the `/agy-lgsvr quota` command.
 */
export function formatQuotaSummary(
  models: readonly CatalogModel[],
  mode: QuotaDisplayMode = 'remaining',
): string {
  if (models.length === 0) {
    return 'No models available.';
  }

  const lines: string[] = [];
  for (const model of models) {
    const label = model.name !== model.id ? `${model.name} (${model.id})` : model.id;
    if (!model.quota || !Number.isFinite(model.quota.remainingFraction)) {
      lines.push(`- ${label}: quota unavailable`);
      continue;
    }

    const clampedRemaining = Math.min(1, Math.max(0, model.quota.remainingFraction));
    const pct =
      mode === 'used'
        ? Math.round((1 - clampedRemaining) * 100)
        : Math.round(clampedRemaining * 100);
    const suffix = model.quota.resetTime ? ` (resets ${model.quota.resetTime})` : '';
    lines.push(`- ${label}: ${pct}% ${mode}${suffix}`);
  }

  return lines.join('\n');
}

export interface ModelCatalogCacheOptions {
  ttlMs?: number;
  now?: () => number;
}

/**
 * Lightweight TTL cache for live model catalog & quota snapshots (Spec §3.7).
 */
export class ModelCatalogCache {
  readonly #ttlMs: number;
  readonly #now: () => number;
  #models: CatalogModel[] | null = null;
  #fetchedAt = 0;

  constructor(options?: ModelCatalogCacheOptions) {
    this.#ttlMs = options?.ttlMs ?? DEFAULT_CONFIG.quotaTtlMs;
    this.#now = options?.now ?? (() => Date.now());
  }

  peek(): readonly CatalogModel[] | null {
    return this.#models;
  }

  isFresh(): boolean {
    if (this.#models === null) {
      return false;
    }
    return this.#now() - this.#fetchedAt < this.#ttlMs;
  }

  invalidate(): void {
    this.#models = null;
    this.#fetchedAt = 0;
  }

  async get(
    client: CatalogClient,
    options?: { force?: boolean; signal?: AbortSignal },
  ): Promise<CatalogModel[]> {
    if (!options?.force && this.isFresh() && this.#models !== null) {
      return this.#models;
    }
    const fetched = await fetchModelCatalog(client, options?.signal);
    this.#models = fetched;
    this.#fetchedAt = this.#now();
    return fetched;
  }

  findModel(idOrEnum: string): CatalogModel | undefined {
    const source = this.#models ?? FALLBACK_CATALOG_MODELS;
    return source.find((m) => m.id === idOrEnum || m.modelEnum === idOrEnum);
  }
}
