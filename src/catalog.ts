/// <reference types="node" />

/**
 * L2 Live Model Catalog & TTL Quota Cache (Spec §2.2, §2.3, §3.7).
 *
 * Exclusive owner of `GetAvailableModels({})`:
 * - Parses live model inventory, 1M context windows, max output tokens, capabilities,
 *   effort family groupings, and real-time quota snapshots from `language_server.exe`
 * - Caches live catalog snapshots with a 120s TTL (`ModelCatalogCache`, starts `null`,
 *   zero static placeholder models)
 * - Pure quota formatting helpers (`formatQuotaSummary`, `formatRelativeReset`,
 *   `formatQuotaStatusPill`, `formatQuotaReport`)
 *
 * Strictly L2: depends only on `./types.ts` and `./connect-client.ts`.
 */

import type { ConnectClient } from './connect-client.ts';
import {
  DEFAULT_CONFIG,
  DEFAULT_CONTEXT_WINDOW,
  DEFAULT_MAX_OUTPUT_TOKENS,
  THINKING_LEVEL_ORDER,
  isPlainRecord,
} from './types.ts';
import type {
  CatalogModel,
  ModelQuotaInfo,
  QuotaDisplayMode,
  QuotaStatusPill,
  ThinkingLevelName,
  WireAvailableModel,
} from './types.ts';

export { DEFAULT_CONTEXT_WINDOW, DEFAULT_MAX_OUTPUT_TOKENS };
export type { QuotaDisplayMode, QuotaStatusPill };

export const MODEL_CATALOG_DISK_VERSION = 1;
export const MAX_MODEL_CATALOG_DISK_BYTES = 2 * 1024 * 1024; // 2 MiB
export const MAX_PERSISTED_CATALOG_MODELS = 256;

export interface PersistedModelCatalog {
  version: 1;
  savedAt: number;
  models: CatalogModel[];
}

const MIN_VALID_CONTEXT_WINDOW = 1_024;

export type CatalogClient = Pick<ConnectClient, 'getAvailableModels'>;

const UNSUPPORTED_MODEL_ENUMS: ReadonlySet<string> = new Set([
  'MODEL_UNSPECIFIED',
  'MODEL_UNKNOWN',
]);

const THINKING_LEVEL_SET: ReadonlySet<string> = new Set(THINKING_LEVEL_ORDER);
const EFFORT_ID_SUFFIX_RE = /^(.+)-(minimal|low|medium|high|xhigh|max)$/i;
const EFFORT_NAME_SUFFIX_RE =
  /(?:\s*\(\s*(?:minimal|low|medium|high|xhigh|max)\s*\)|\s*-\s*(?:minimal|low|medium|high|xhigh|max)|\s+(?:minimal|low|medium|high|xhigh|max))$/i;

export function normalizeThinkingLevel(raw?: string): ThinkingLevelName | undefined {
  if (typeof raw !== 'string') {
    return undefined;
  }
  const normalized = raw.trim().replace(/^THINKING_LEVEL_/i, '').toLowerCase();
  return THINKING_LEVEL_SET.has(normalized) ? (normalized as ThinkingLevelName) : undefined;
}

function stripEffortDisplayNameSuffix(name: string): string {
  const stripped = name.replace(EFFORT_NAME_SUFFIX_RE, '').trim();
  return stripped.length > 0 ? stripped : name;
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

function pickWorstQuota(entries: readonly CatalogModel[]): ModelQuotaInfo | undefined {
  let worst: ModelQuotaInfo | undefined;
  let worstResetMs = Number.POSITIVE_INFINITY;

  for (const entry of entries) {
    const quota = entry.quota;
    if (quota === undefined) {
      continue;
    }
    const parsedReset = quota.resetTime !== undefined ? Date.parse(quota.resetTime) : Number.NaN;
    const resetMs = Number.isFinite(parsedReset) ? parsedReset : Number.POSITIVE_INFINITY;

    if (worst === undefined) {
      worst = quota;
      worstResetMs = resetMs;
      continue;
    }
    if (quota.remainingFraction < worst.remainingFraction) {
      worst = quota;
      worstResetMs = resetMs;
      continue;
    }
    if (quota.remainingFraction === worst.remainingFraction) {
      if (resetMs < worstResetMs) {
        worst = quota;
        worstResetMs = resetMs;
      } else if (
        resetMs === worstResetMs &&
        worst.resetTime === undefined &&
        quota.resetTime !== undefined
      ) {
        worst = quota;
      }
    }
  }
  return worst;
}

function selectDefaultEffort(
  effortVariants: Partial<Record<ThinkingLevelName, string>>,
): ThinkingLevelName {
  if (effortVariants.high !== undefined) {
    return 'high';
  }
  if (effortVariants.medium !== undefined) {
    return 'medium';
  }
  for (let i = THINKING_LEVEL_ORDER.length - 1; i >= 0; i -= 1) {
    const tier = THINKING_LEVEL_ORDER[i];
    if (tier !== undefined && effortVariants[tier] !== undefined) {
      return tier;
    }
  }
  return 'medium';
}

function isSafeRecordKey(key: string): boolean {
  return key !== '__proto__' && key !== 'constructor' && key !== 'prototype';
}

function groupEffortFamilies(entries: readonly CatalogModel[]): CatalogModel[] {
  interface Candidate {
    readonly index: number;
    readonly baseId: string;
    readonly tier: ThinkingLevelName;
    readonly entry: CatalogModel;
  }

  const byBaseId = new Map<string, Candidate[]>();
  const indexToBaseId = new Map<number, string>();
  const ungroupedIds = new Set<string>();

  for (let i = 0; i < entries.length; i += 1) {
    const entry = entries[i];
    if (entry === undefined) {
      continue;
    }
    if (!entry.supportsThinking) {
      ungroupedIds.add(entry.id);
      continue;
    }
    const suffixMatch = EFFORT_ID_SUFFIX_RE.exec(entry.id);
    const baseId = suffixMatch?.[1] ?? entry.id;
    const suffixTier = normalizeThinkingLevel(suffixMatch?.[2]);
    const tier = normalizeThinkingLevel(entry.thinkingLevel) ?? suffixTier;
    if (tier === undefined) {
      ungroupedIds.add(entry.id);
      continue;
    }
    let group = byBaseId.get(baseId);
    if (group === undefined) {
      group = [];
      byBaseId.set(baseId, group);
    }
    group.push({ index: i, baseId, tier, entry });
    indexToBaseId.set(i, baseId);
  }

  const groupedByBaseId = new Map<string, CatalogModel>();
  for (const [baseId, candidates] of byBaseId.entries()) {
    if (candidates.length < 2 || ungroupedIds.has(baseId)) {
      for (const candidate of candidates) {
        ungroupedIds.add(candidate.entry.id);
      }
      continue;
    }
    // Keep first-seen entry on duplicate (baseId, tier) collision.
    const tierToEntry = new Map<ThinkingLevelName, CatalogModel>();
    for (const candidate of candidates) {
      if (!tierToEntry.has(candidate.tier)) {
        tierToEntry.set(candidate.tier, candidate.entry);
      }
    }
    if (tierToEntry.size < 2) {
      for (const candidate of candidates) {
        ungroupedIds.add(candidate.entry.id);
      }
      continue;
    }

    const effortVariants: Partial<Record<ThinkingLevelName, string>> = {};
    const rawVariantsById: Record<string, { tier: ThinkingLevelName; modelEnum: string }> = {};
    const keptEntries: CatalogModel[] = [];

    for (const tier of THINKING_LEVEL_ORDER) {
      const member = tierToEntry.get(tier);
      if (member !== undefined) {
        effortVariants[tier] = member.modelEnum;
        if (isSafeRecordKey(member.id)) {
          rawVariantsById[member.id] = { tier, modelEnum: member.modelEnum };
        }
        keptEntries.push(member);
      }
    }

    const defaultEffort = selectDefaultEffort(effortVariants);
    const defaultEntry = tierToEntry.get(defaultEffort) ?? keptEntries[0]!;
    const modelEnum = effortVariants[defaultEffort] ?? defaultEntry.modelEnum;
    const quota = pickWorstQuota(keptEntries);

    const grouped: CatalogModel = {
      id: baseId,
      modelEnum,
      name: stripEffortDisplayNameSuffix(defaultEntry.name),
      contextWindow: Math.max(...keptEntries.map((m) => m.contextWindow)),
      maxOutputTokens: Math.max(...keptEntries.map((m) => m.maxOutputTokens)),
      supportsImages: keptEntries.some((m) => m.supportsImages),
      supportsThinking: true,
      thinkingLevel: defaultEffort,
      effortVariants,
      defaultEffort,
      rawVariantsById,
    };
    if (quota !== undefined) {
      grouped.quota = quota;
    }
    groupedByBaseId.set(baseId, grouped);
  }

  // Re-check for collisions caused by candidates whose groups failed later in the pass.
  let changed = true;
  while (changed) {
    changed = false;
    for (const baseId of groupedByBaseId.keys()) {
      if (ungroupedIds.has(baseId)) {
        groupedByBaseId.delete(baseId);
        for (const candidate of byBaseId.get(baseId) ?? []) {
          ungroupedIds.add(candidate.entry.id);
        }
        changed = true;
      }
    }
  }

  const result: CatalogModel[] = [];
  const emittedGroups = new Set<string>();
  for (let i = 0; i < entries.length; i += 1) {
    const entry = entries[i];
    if (entry === undefined) {
      continue;
    }
    const baseId = indexToBaseId.get(i);
    if (baseId !== undefined && groupedByBaseId.has(baseId)) {
      if (!emittedGroups.has(baseId)) {
        emittedGroups.add(baseId);
        result.push(groupedByBaseId.get(baseId)!);
      }
      continue;
    }
    result.push(entry);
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

  const parsedModels: CatalogModel[] = [];
  for (const [rawKey, rawValue] of Object.entries(modelsMap)) {
    const parsed = parseWireModel(rawKey, rawValue);
    if (parsed !== undefined) {
      parsedModels.push(parsed);
    }
  }
  return groupEffortFamilies(parsedModels);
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

/**
 * Formats an ISO reset timestamp as a compact relative duration (`Xd Yh` / `Xh Ym` / `Xm`),
 * returning `'now'` when elapsed, `'<1m'` when under 60s, or the raw string when unparseable.
 */
export function formatRelativeReset(resetTimeIso: string, nowMs = Date.now()): string {
  const targetMs = Date.parse(resetTimeIso);
  if (!Number.isFinite(targetMs)) {
    return resetTimeIso;
  }
  const deltaMs = targetMs - nowMs;
  if (deltaMs <= 0) {
    return 'now';
  }
  if (deltaMs < 60_000) {
    return '<1m';
  }
  const totalMinutes = Math.floor(deltaMs / 60_000);
  const days = Math.floor(totalMinutes / (24 * 60));
  const hours = Math.floor((totalMinutes % (24 * 60)) / 60);
  const minutes = totalMinutes % 60;
  if (days > 0) {
    return hours > 0 ? `${days}d ${hours}h` : `${days}d`;
  }
  if (hours > 0) {
    return minutes > 0 ? `${hours}h ${minutes}m` : `${hours}h`;
  }
  return `${minutes}m`;
}

/**
 * Formats a concise status-bar quota pill (`AGY XX%`) and severity level for one model.
 */
export function formatQuotaStatusPill(
  model: CatalogModel | undefined,
  mode: QuotaDisplayMode = 'remaining',
): QuotaStatusPill | null {
  if (!model?.quota || !Number.isFinite(model.quota.remainingFraction)) {
    return null;
  }
  const clamped = Math.min(1, Math.max(0, model.quota.remainingFraction));
  const remainingPct = Math.round(clamped * 100);
  const displayPct = mode === 'used' ? 100 - remainingPct : remainingPct;
  const level: 'normal' | 'warning' | 'error' =
    remainingPct <= 5 ? 'error' : remainingPct <= 20 ? 'warning' : 'normal';
  return {
    text: `AGY ${displayPct}%`,
    level,
    remainingPct,
  };
}

/**
 * Formats a multi-model quota report with 10-cell ASCII bars, relative reset times,
 * and worst-case severity level.
 */
export function formatQuotaReport(
  models: readonly CatalogModel[],
  mode: QuotaDisplayMode = 'remaining',
  nowMs = Date.now(),
): { text: string; level: 'info' | 'warning' | 'error' } {
  if (models.length === 0) {
    return { text: 'No models available.', level: 'info' };
  }

  let level: 'info' | 'warning' | 'error' = 'info';
  const lines: string[] = [];

  for (const model of models) {
    const label = model.name !== model.id ? `${model.name} (${model.id})` : model.id;
    if (!model.quota || !Number.isFinite(model.quota.remainingFraction)) {
      lines.push(`- ${label}: quota unavailable`);
      continue;
    }

    const clamped = Math.min(1, Math.max(0, model.quota.remainingFraction));
    const remainingPct = Math.round(clamped * 100);
    const displayPct = mode === 'used' ? 100 - remainingPct : remainingPct;

    if (remainingPct <= 5) {
      level = 'error';
    } else if (remainingPct <= 20 && level !== 'error') {
      level = 'warning';
    }

    const filled = Math.min(10, Math.max(0, Math.round(displayPct / 10)));
    const bar = `[${'█'.repeat(filled)}${'░'.repeat(10 - filled)}]`;

    let suffix = '';
    if (model.quota.resetTime !== undefined) {
      const parsedReset = Date.parse(model.quota.resetTime);
      if (Number.isFinite(parsedReset)) {
        const relative = formatRelativeReset(model.quota.resetTime, nowMs);
        suffix = relative === 'now' ? ' (resets now)' : ` (resets in ${relative})`;
      } else {
        suffix = ` (resets ${model.quota.resetTime})`;
      }
    }

    lines.push(`- ${label}: ${bar} ${displayPct}% ${mode}${suffix}`);
  }

  return { text: lines.join('\n'), level };
}

/**
 * Returns a shallow-cloned `CatalogModel` with live `quota` omitted and nested
 * maps cloned so callers cannot mutate cached entries.
 */
export function stripModelQuota(model: CatalogModel): CatalogModel {
  const stripped: CatalogModel = {
    id: model.id,
    modelEnum: model.modelEnum,
    name: model.name,
    contextWindow: model.contextWindow,
    maxOutputTokens: model.maxOutputTokens,
    supportsImages: model.supportsImages,
    supportsThinking: model.supportsThinking,
  };
  if (model.thinkingLevel !== undefined) {
    stripped.thinkingLevel = model.thinkingLevel;
  }
  if (model.effortVariants !== undefined) {
    stripped.effortVariants = { ...model.effortVariants };
  }
  if (model.defaultEffort !== undefined) {
    stripped.defaultEffort = model.defaultEffort;
  }
  if (model.rawVariantsById !== undefined) {
    const clonedRaw: Record<string, { tier: ThinkingLevelName; modelEnum: string }> = {};
    for (const [key, value] of Object.entries(model.rawVariantsById)) {
      if (!isSafeRecordKey(key)) {
        continue;
      }
      clonedRaw[key] = { tier: value.tier, modelEnum: value.modelEnum };
    }
    stripped.rawVariantsById = clonedRaw;
  }
  return stripped;
}

/**
 * Serializes a sanitized, quota-free model catalog payload for disk persistence.
 */
export function serializeModelCatalogForDisk(
  models: readonly CatalogModel[],
  options?: { savedAt?: number },
): PersistedModelCatalog {
  const rawSavedAt = options?.savedAt;
  const savedAt =
    typeof rawSavedAt === 'number' && Number.isFinite(rawSavedAt) && rawSavedAt >= 0
      ? Math.floor(rawSavedAt)
      : Math.floor(Date.now());
  return {
    version: MODEL_CATALOG_DISK_VERSION,
    savedAt,
    models: models.slice(0, MAX_PERSISTED_CATALOG_MODELS).map(stripModelQuota),
  };
}

function parseStrictPositiveInt(value: unknown): number | undefined {
  if (typeof value !== 'number' || !Number.isFinite(value) || value <= 0) {
    return undefined;
  }
  return Math.floor(value);
}

function parseExactThinkingLevel(value: unknown): ThinkingLevelName | undefined {
  if (typeof value !== 'string') {
    return undefined;
  }
  return THINKING_LEVEL_SET.has(value) ? (value as ThinkingLevelName) : undefined;
}

/**
 * Parses and sanitizes a v1 `model-catalog.json` payload. Returns `null` if the
 * outer envelope is malformed, or a sanitized `CatalogModel[]` with live `quota`
 * unconditionally stripped.
 */
export function parsePersistedModelCatalog(rawText: string): CatalogModel[] | null {
  const text = rawText.startsWith('\uFEFF') ? rawText.slice(1) : rawText;
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    return null;
  }
  if (!isPlainRecord(parsed)) {
    return null;
  }
  if (parsed['version'] !== MODEL_CATALOG_DISK_VERSION) {
    return null;
  }
  const savedAt = parsed['savedAt'];
  if (typeof savedAt !== 'number' || !Number.isFinite(savedAt) || savedAt < 0) {
    return null;
  }
  const rawModels = parsed['models'];
  if (!Array.isArray(rawModels)) {
    return null;
  }

  const models: CatalogModel[] = [];
  const seenIds = new Set<string>();

  for (const rawEntry of rawModels) {
    if (models.length >= MAX_PERSISTED_CATALOG_MODELS) {
      break;
    }
    if (!isPlainRecord(rawEntry)) {
      continue;
    }
    const id = parseNonEmptyString(rawEntry['id']);
    const modelEnum = parseNonEmptyString(rawEntry['modelEnum']);
    if (id === undefined || modelEnum === undefined) {
      continue;
    }
    if (UNSUPPORTED_MODEL_ENUMS.has(id) || UNSUPPORTED_MODEL_ENUMS.has(modelEnum)) {
      continue;
    }
    if (seenIds.has(id)) {
      continue;
    }
    seenIds.add(id);

    const name = parseNonEmptyString(rawEntry['name']) ?? id;
    const parsedContext = parseStrictPositiveInt(rawEntry['contextWindow']);
    const contextWindow =
      parsedContext !== undefined && parsedContext >= MIN_VALID_CONTEXT_WINDOW
        ? parsedContext
        : DEFAULT_CONTEXT_WINDOW;
    const parsedMaxOutput = parseStrictPositiveInt(rawEntry['maxOutputTokens']);
    const maxOutputTokens = Math.min(
      parsedMaxOutput ?? DEFAULT_MAX_OUTPUT_TOKENS,
      contextWindow,
    );
    const supportsImages = rawEntry['supportsImages'] === true;
    const supportsThinking = rawEntry['supportsThinking'] === true;
    const thinkingLevel = parseNonEmptyString(rawEntry['thinkingLevel']);

    let effortVariants: Partial<Record<ThinkingLevelName, string>> | undefined;
    const rawEffortVariants = rawEntry['effortVariants'];
    if (isPlainRecord(rawEffortVariants)) {
      const filtered: Partial<Record<ThinkingLevelName, string>> = {};
      let count = 0;
      for (const [k, v] of Object.entries(rawEffortVariants)) {
        const tier = parseExactThinkingLevel(k);
        const variantEnum = parseNonEmptyString(v);
        if (tier !== undefined && variantEnum !== undefined) {
          filtered[tier] = variantEnum;
          count += 1;
        }
      }
      if (count > 0) {
        effortVariants = filtered;
      }
    }

    let defaultEffort = parseExactThinkingLevel(rawEntry['defaultEffort']);
    if (
      defaultEffort !== undefined &&
      effortVariants !== undefined &&
      effortVariants[defaultEffort] === undefined
    ) {
      defaultEffort = undefined;
    }

    let rawVariantsById:
      | Record<string, { tier: ThinkingLevelName; modelEnum: string }>
      | undefined;
    const rawVariants = rawEntry['rawVariantsById'];
    if (isPlainRecord(rawVariants)) {
      const filtered: Record<string, { tier: ThinkingLevelName; modelEnum: string }> = {};
      let count = 0;
      for (const [k, v] of Object.entries(rawVariants)) {
        const variantId = parseNonEmptyString(k);
        if (variantId === undefined || !isSafeRecordKey(variantId) || !isPlainRecord(v)) {
          continue;
        }
        const tier = parseExactThinkingLevel(v['tier']);
        const variantEnum = parseNonEmptyString(v['modelEnum']);
        if (tier !== undefined && variantEnum !== undefined) {
          filtered[variantId] = { tier, modelEnum: variantEnum };
          count += 1;
        }
      }
      if (count > 0) {
        rawVariantsById = filtered;
      }
    }

    const sanitized: CatalogModel = {
      id,
      modelEnum,
      name,
      contextWindow,
      maxOutputTokens,
      supportsImages,
      supportsThinking,
    };
    if (thinkingLevel !== undefined) {
      sanitized.thinkingLevel = thinkingLevel;
    }
    if (effortVariants !== undefined) {
      sanitized.effortVariants = effortVariants;
    }
    if (defaultEffort !== undefined) {
      sanitized.defaultEffort = defaultEffort;
    }
    if (rawVariantsById !== undefined) {
      sanitized.rawVariantsById = rawVariantsById;
    }

    models.push(sanitized);
  }

  return models;
}

/**
 * Pure 4-way catalog lookup matching logical `id`, `rawVariantsById`, `modelEnum`,
 * and `effortVariants` values.
 */
export function findCatalogModel(
  models: readonly CatalogModel[],
  modelId: string,
): CatalogModel | undefined {
  return (
    models.find((m) => m.id === modelId) ??
    models.find((m) => m.rawVariantsById !== undefined && Object.hasOwn(m.rawVariantsById, modelId)) ??
    models.find((m) => m.modelEnum === modelId) ??
    models.find((m) => Object.values(m.effortVariants ?? {}).includes(modelId))
  );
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
    if (this.#models === null || this.#fetchedAt <= 0) {
      return false;
    }
    return this.#now() - this.#fetchedAt < this.#ttlMs;
  }

  hasLiveSnapshot(): boolean {
    return this.#models !== null && this.#fetchedAt > 0;
  }

  seedFromDisk(models: readonly CatalogModel[]): boolean {
    if (this.#models !== null || models.length === 0) {
      return false;
    }
    this.#models = models.map(stripModelQuota);
    this.#fetchedAt = 0;
    return true;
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
    return findCatalogModel(this.#models, idOrEnum);
  }
}
