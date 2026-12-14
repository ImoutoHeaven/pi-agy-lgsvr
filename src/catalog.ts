/// <reference types="node" />

/**
 * L2 Live Model Catalog & TTL Quota Cache (Spec §2.2, §3.7).
 *
 * Exclusive owner of `GetAvailableModels({})`:
 * - Parses live model inventory, 1M context windows, max output tokens, capabilities,
 *   and real-time quota snapshots from `language_server.exe`
 * - Caches live catalog snapshots with a 120s TTL (`ModelCatalogCache`, starts `null`,
 *   zero static placeholder models)
 * - Formats `/agy-lgsvr quota` summaries
 *
 * Strictly L2: depends only on `./types.ts` and `./connect-client.ts`.
 */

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
 * Starts empty (`null`) with zero static placeholder models.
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
    if (this.#models === null) {
      return undefined;
    }
    return this.#models.find((m) => m.id === idOrEnum || m.modelEnum === idOrEnum);
  }
}
