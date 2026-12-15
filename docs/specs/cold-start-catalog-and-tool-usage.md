# Cold-Start Model Catalog Cache & Mid-Loop Tool-Use Usage Specification

## 0. Verdict Evaluation

Three runtime/UX defects were evaluated against the current `pi-agy-lgsvr` architecture:

1. **Verdict 1 — Cold-start empty model catalog: Confirmed & In Scope.**
   - At Pi startup, `index.ts` registers the provider with `models: toProviderModelConfigs(initialState.runtime.peekCachedModels())` and `refreshModels({ allowNetwork: false })` returns `peekCachedModels()`. Because `ModelCatalogCache` is memory-only (`#models = null`), a fresh Pi process exposes `[]` until the user triggers a network refresh or starts `language_server.exe`, breaking cold-start model pickers and offline `/model` selection.
   - **Resolution**: Persist the sanitized live catalog (with live `quota` stripped) to `<rootHomeDir>/model-catalog.json` and hydrate `ModelCatalogCache` in a non-fresh (`#fetchedAt = 0`) state on cold start with zero server spawn and zero network.

2. **Verdict 2 — Tool-call turns report zero usage: Confirmed & In Scope.**
   - Currently, `TurnEvent` `{ type: 'tool_use'; toolCalls: TurnToolCall[] }` carries no `TurnUsage`, and `src/pi-adapter.ts` leaves `partial.usage` at `createZeroUsage()` when emitting `done` (`reason: 'toolUse'`). Multi-turn tool loops therefore display `0` context/output tokens on every intermediate tool-calling turn, and `TurnCoordinator.#settleIdle()` sums every `generatorMetadata` entry since `baselineMetaCount` onto the final `done` event — misattributing all earlier rounds' `output`/`thinkingOutput` tokens onto the final text turn.
   - **Resolution**: Add `usage: TurnUsage` to `TurnEvent['tool_use']`, track a per-phase watermark (`#phaseMetaWatermark` + `#emittedUsageStepIndices`) in `TurnCoordinator`, fold `max_tokens` continuation usage into `tool_use` in `LgsvrRuntime`, and assign `partial.usage = toPiUsage(event.usage)` in `src/pi-adapter.ts`. Also fixes stale `#lastStopReason` carryover across strictly newer `PLANNER_RESPONSE` steps.

3. **Verdict 3 — Streaming `toolcall_delta` arguments: Confirmed but Intentionally Skipped.**
   - Streaming partial `argumentsJson` deltas from `PLANNER_RESPONSE` before MCP tool invocation is blocked by four concrete architectural constraints:
     1. **`call_tool` unwrapping**: Dynamic and schema-updated tools are invoked through the synthetic `call_tool` wrapper (`{"name": "<target>", "arguments": { ... }}`). Until `argumentsJson` is complete and parsed, L3 cannot determine the unwrapped target tool name or inner arguments to emit.
     2. **Short-circuited forbidden/malformed tools with no Pi retraction event**: `createCascadeMcpHandler` short-circuits disabled tools and malformed `call_tool` payloads directly back to `language_server.exe` as internal MCP errors without yielding to Pi. Pi's `AssistantMessageEventStream` has no `toolcall_retract` event, so prematurely streamed tool calls would strand phantom blocks in the UI and transcript.
     3. **Serialized multi-tool execution from one `PLANNER_RESPONSE`**: A single `PLANNER_RESPONSE` step may declare multiple `toolCalls` that `language_server.exe` dispatches sequentially across separate MCP batches. Streaming all declared calls early would emit tool calls whose MCP promises have not arrived yet.
     4. **Out-of-order MCP arrival / pre-MCP abort**: MCP `tools/call` requests arrive on a separate loopback HTTP connection, may arrive out of order relative to `PLANNER_RESPONSE.toolCalls`, or may abort before reaching `McpBridge`; correlation only settles once both `PLANNER_RESPONSE` reaches `DONE` and the MCP request arrives.
   - `shortcut: keep atomic toolcall_start/delta/end on tool_use`

---

## 1. Mandatory Repo Invariants & DAG Compliance

All changes obey `AGENTS.md` locked invariants:

1. **Strict L0–L5 Lower-Triangular DAG** (no same-layer or upward imports):
   - **L0 (`src/types.ts`)**: Zero internal or external imports.
   - **L1 (`src/connect-client.ts`, `src/doorstop.ts`, `src/mcp-bridge.ts`)**: Unchanged.
   - **L2 (`src/catalog.ts`, `src/server-process.ts`, `src/turn-coordinator.ts`)**: Depend only on L0–L1 and Node built-ins. `src/catalog.ts` stays pure (zero `node:fs` imports, zero `./server-process.ts` imports).
   - **L3 (`src/runtime.ts`)**: Depends only on L0–L2 and Node built-ins (zero `@earendil-works/*` imports). Owns all disk I/O (`model-catalog.json`, `sessions.json`, `quota-display.json`).
   - **L4 (`src/pi-adapter.ts`)**: Depends only on L0, L3, `@earendil-works/pi-ai`, and Node built-ins.
   - **L5 (`index.ts`)**: Zero behavioral changes (JSDoc comment tightening only at `index.ts:9`); automatically benefits from disk-hydrated `peekCachedModels()` at extension registration.
2. **TypeScript 7 Strictness & Zero New Dependencies**: `erasableSyntaxOnly: true`, `verbatimModuleSyntax: true`, `strict: true`, `noUncheckedIndexedAccess: true`, `noImplicitOverride: true`, `noFallthroughCasesInSwitch: true`, `noUnusedLocals: true`, `noUnusedParameters: true`; zero new npm dependencies; zero internal legacy/compat shims.
3. **100% Offline Verification & Home Isolation**: `npm run check`, `npm run test:doorstop`, and `npm test` run offline against local fakes without touching `~/.cache/antigravity-lgsvr`.
4. **Trust-Boundary Fail-Closed Hygiene**: Reject ancestor and leaf symlinks on all managed paths, enforce regular-file and byte-size limits before reading, and redact diagnostics via L0 `redactSecrets` / `reportError`.

---

## 2. Axiomatic Design Matrix (FR -> DP)

| Functional Requirement (FR) | Design Parameter (DP) | Layer / File | Depends On |
|---|---|---|---|
| FR1: Carry per-phase token usage on `tool_use` events | DP1: Add `usage: TurnUsage` to `TurnEvent['tool_use']` | L0 `src/types.ts` | — |
| FR2: Versioned, quota-free catalog disk schema & non-fresh hydration | DP2: Export `MODEL_CATALOG_DISK_VERSION`, `MAX_MODEL_CATALOG_DISK_BYTES`, `PersistedModelCatalog`, `stripModelQuota`, `serializeModelCatalogForDisk`, `parsePersistedModelCatalog`, plus `ModelCatalogCache.seedFromDisk()` (`#fetchedAt = 0`) and `hasLiveSnapshot()` | L2 `src/catalog.ts` | — |
| FR3: Reuse canonical root home resolution without duplicating path rules | DP3: Export existing `resolveCandidateIsolatedHome` | L2 `src/server-process.ts` | — |
| FR4: Accurate per-phase usage on `tool_use` & `done` + fresh stop reason per planner step | DP4: `#phaseMetaWatermark`, `#consumedThroughStepIndex`, `#stepUsageByIndex`, `#emittedUsageStepIndices`, `#yieldingToolBatch`, shared `#collectPhaseUsage()`, and `#lastStopReason = 'stop'` reset on newer `PLANNER_RESPONSE` | L2 `src/turn-coordinator.ts` | DP1 |
| FR5: Root-anchored cold-start catalog disk cache & `max_tokens` continuation usage folding | DP5: `#resolveCatalogHomeDir()`, `#ensureCatalogHydratedFromDisk()`, `#persistCatalogSync()` via `#writeJsonFileAtomicSync`, `!hasLiveSnapshot()` refresh in `#resolveModel()`, and continuation usage folding on `tool_use` in `#drainTurnWithContinuations()` | L3 `src/runtime.ts` | DP1, DP2, DP3, DP4 |
| FR6: Expose `tool_use` usage on Pi `AssistantMessage` | DP6: Assign `partial.usage = toPiUsage(event.usage)` in `case 'tool_use':` in `createStreamSimple()` | L4 `src/pi-adapter.ts` | DP1, DP5 |

The matrix is strictly lower-triangular (`L0 -> L2 -> L3 -> L4`); L1 requires zero edits and L5 requires only a JSDoc comment tightening (`index.ts:9`).

---

## 3. Detailed Design

### 3.1 Verdict 1 — Persistent Root-Anchored Model Catalog Disk Cache

#### A. File Path & Test Isolation (`src/server-process.ts`, `src/runtime.ts`)
- **Location**: `<rootHomeDir>/model-catalog.json`, anchored to the root isolated home (shared across `rootHomeDir` and `slots/slot-1..8`, matching `quota-display.json` from `docs/specs/cross-slot-session-continuity.md`).
- Export `resolveCandidateIsolatedHome` from L2 `src/server-process.ts` (already implemented at `src/server-process.ts:139-162`).
- In L3 `LgsvrRuntime`, add `#resolveCatalogHomeDir(): string | undefined`:
  ```ts
  #resolveCatalogHomeDir(): string | undefined {
    if (this.#testHost?.startServer !== undefined) {
      const fromConfig = this.#config.isolatedHome?.trim();
      return fromConfig && fromConfig.length > 0 ? resolve(fromConfig) : undefined;
    }
    if (this.#serverHandle?.rootHomeDir !== undefined) {
      return resolve(this.#serverHandle.rootHomeDir);
    }
    return resolveCandidateIsolatedHome(this.#config, process.env, false).resolvedHome;
  }
  ```
- **Test Isolation Guarantee**:
  - In production (`#testHost?.startServer === undefined`), cold start resolves `config.isolatedHome` -> `PI_AGY_LGSVR_HOME` -> `~/.cache/antigravity-lgsvr` via `resolveCandidateIsolatedHome`, and after startup uses `serverHandle.rootHomeDir`.
  - In offline mock-host tests (`#testHost?.startServer !== undefined`), `#resolveCatalogHomeDir()` uses **only** `this.#config.isolatedHome` and returns `undefined` if omitted — never inheriting ambient `process.env.PI_AGY_LGSVR_HOME` and never reading from or writing to `~/.cache/antigravity-lgsvr`, preserving existing unit tests that expect `[]` on cold start.
  - Tests that pass a temp `isolatedHome` exercise the full disk hydration and persistence path offline.

#### B. Disk Schema & Pure Sanitization (`src/catalog.ts`)
Export pure constants, types, and functions from L2 `src/catalog.ts` (zero filesystem I/O):

```ts
export const MODEL_CATALOG_DISK_VERSION = 1;
export const MAX_MODEL_CATALOG_DISK_BYTES = 2 * 1024 * 1024; // 2 MiB
export const MAX_PERSISTED_CATALOG_MODELS = 256;

export interface PersistedModelCatalog {
  version: 1;
  savedAt: number;
  models: CatalogModel[];
}
```

- **`stripModelQuota(model: CatalogModel): CatalogModel`**:
  - Returns a shallow-cloned `CatalogModel` with `quota` omitted (cloning `effortVariants` and `rawVariantsById` when present so callers cannot mutate cached entries).
- **`serializeModelCatalogForDisk(models: readonly CatalogModel[], options?: { savedAt?: number }): PersistedModelCatalog`**:
  - Sets `version: 1`, `savedAt` (finite non-negative integer, defaulting to `Date.now()`), and `models: models.slice(0, MAX_PERSISTED_CATALOG_MODELS).map(stripModelQuota)`.
  - Live `quota` is **always stripped** on serialization so stale remaining fractions and reset times are never written to disk or shown in status pills / `/agy-lgsvr quota`.
- **`parsePersistedModelCatalog(rawText: string): CatalogModel[] | null`**:
  - Strips leading UTF-8 BOM (`\uFEFF`) and parses JSON. Returns `null` on syntax error, non-plain-object root, `version !== 1`, invalid `savedAt` (requires `typeof parsed['savedAt'] === 'number' && Number.isFinite(parsed['savedAt']) && parsed['savedAt'] >= 0`), or `!Array.isArray(parsed['models'])`.
  - Validates and sanitizes each entry in `parsed['models']` (up to `MAX_PERSISTED_CATALOG_MODELS`, deduplicating by `id` keeping first-seen):
    - `id`, `modelEnum`: required non-empty trimmed strings; reject `MODEL_UNSPECIFIED` / `MODEL_UNKNOWN`.
    - `name`: non-empty trimmed string, defaulting to `id`.
    - `contextWindow`: positive integer `>= 1_024`, else `DEFAULT_CONTEXT_WINDOW`.
    - `maxOutputTokens`: positive integer capped at `contextWindow`, else `Math.min(DEFAULT_MAX_OUTPUT_TOKENS, contextWindow)`.
    - `supportsImages`, `supportsThinking`: strict booleans (`=== true`).
    - `thinkingLevel`: optional non-empty trimmed string.
    - `effortVariants`: optional plain record mapping valid `ThinkingLevelName` keys to non-empty trimmed strings (omitted if empty after filtering).
    - `defaultEffort`: optional valid `ThinkingLevelName` (kept only if present in `effortVariants` when `effortVariants` is defined).
    - `rawVariantsById`: optional plain record mapping non-empty string keys to `{ tier: ThinkingLevelName, modelEnum: non-empty string }` (omitted if empty).
    - **`quota`**: unconditionally ignored/stripped even if hand-edited into the JSON file on disk.
  - Returns the sanitized `CatalogModel[]` (empty array if all entries were invalid).

#### C. Non-Fresh Disk Seeding & Live Snapshot Check in `ModelCatalogCache` (`src/catalog.ts`)
Add two methods to `ModelCatalogCache`:
- **`seedFromDisk(models: readonly CatalogModel[]): boolean`**:
  - If `this.#models !== null` or `models.length === 0`, returns `false` (never overwrites an already-populated live cache, and never marks cache non-null with an empty list).
  - Sets `this.#models = models.map(stripModelQuota)` and **keeps `this.#fetchedAt = 0`** so `this.isFresh()` remains `false` (update `isFresh()` to `if (this.#models === null || this.#fetchedAt <= 0) return false;` so even fake clocks starting at `now = 0` treat disk-seeded caches as non-fresh).
- **`hasLiveSnapshot(): boolean`**:
  - Returns `this.#models !== null && this.#fetchedAt > 0`. Distinguishes a live-fetched snapshot (whether within or past TTL) from an empty or disk-seeded cache.
- Result:
  - `peek()` returns the disk-seeded `CatalogModel[]` immediately.
  - `isFresh()` and `hasLiveSnapshot()` both return `false`.
  - `get(client)` (even with `force: false`) still performs live `GetAvailableModels({})`, replaces `#models` with live models (including live `quota`), and sets `#fetchedAt = this.#now()`.

#### D. Trust-Boundary Read, Atomic Write & Refresh Lifecycle (`src/runtime.ts`)
- **Cold-start read (`#ensureCatalogHydratedFromDisk()`)**:
  - Guard: `if (this.#disposed || this.#catalogCache.peek() !== null) return;`.
  - Resolve `homeDir = this.#resolveCatalogHomeDir()`. If `homeDir === undefined`, return.
  - Track `#catalogDiskLoadedHomeDir: string | null = null`. If already attempted for `samePath(this.#catalogDiskLoadedHomeDir, homeDir)`, return (avoids repeated disk reads when `model-catalog.json` is absent or corrupt).
  - Set `this.#catalogDiskLoadedHomeDir = homeDir`.
  - **Server exit / teardown retention**: `#handleServerExit()` intentionally retains `#catalogDiskLoadedHomeDir` (and does not clear it) so server exit or teardown never triggers unexpected disk re-hydration.
  - Validate inside `try/catch`:
    1. `assertSafePersistencePath(homeDir, 'model catalog home directory')` (rejects ancestor symlinks).
    2. `const catalogPath = join(homeDir, 'model-catalog.json')`; `assertSafePersistencePath(catalogPath, 'model-catalog.json')`.
    3. `const st = lstatSync(catalogPath, { throwIfNoEntry: false })`:
       - If `st === undefined`: return silently (`ENOENT` is normal on first run).
       - If `st.isSymbolicLink() || !st.isFile()`: report via `reportError('runtime: read model-catalog.json', new LgsvrError('failed_precondition', ...))` and return (fail-open to `[]`).
       - If `st.size > MAX_MODEL_CATALOG_DISK_BYTES`: report via `reportError('runtime: read model-catalog.json', new LgsvrError('failed_precondition', ...))` and return (fail-open to `[]`).
    4. Read `catalogPath` with a 3-retry `EPERM`/`EACCES`/`EBUSY` backoff loop (`10 * (retry + 1)` ms via `sleepSyncBrief`, matching `#writeJsonFileAtomicSync`) around `readFileSync(catalogPath, 'utf8')` so concurrent sibling-slot atomic renames on Windows succeed cleanly without spurious fail-open.
    5. `const parsed = parsePersistedModelCatalog(raw)`.
    6. If `parsed === null`: report via `reportError('runtime: read model-catalog.json', new SyntaxError('Invalid model-catalog.json schema'))` and return (fail-open to `[]`).
    7. If `parsed.length > 0`: call `this.#catalogCache.seedFromDisk(parsed)`.
  - Any unexpected I/O error is caught, logged via `reportError('runtime: read model-catalog.json', err)`, and fails open to `[]`.
- **Call sites**:
  - `peekCachedModels()` calls `this.#ensureCatalogHydratedFromDisk()` before returning `this.#catalogCache.peek()`. This automatically hydrates both `index.ts` cold provider registration (`models: toProviderModelConfigs(initialState.runtime.peekCachedModels())`) and `createRefreshModels` when `context.allowNetwork === false` — with zero server spawn and zero network.
  - `getStatus()` remains zero-I/O (does not trigger disk hydration).
- **Live refresh & atomic persistence (`#fetchCatalog`, `#resolveModel`)**:
  - In `#resolveModel(client, modelId, signal)` (`src/runtime.ts:4512-4536`): change `if (this.#catalogCache.peek() === null)` (`src/runtime.ts:4517`) to `if (!this.#catalogCache.hasLiveSnapshot())`.
    - Because a disk-seeded cache has `hasLiveSnapshot() === false`, the first `runTurn()` always refreshes live models + quotas from `language_server.exe`.
    - Once a live snapshot exists (`hasLiveSnapshot() === true`), subsequent turns for known models stay fast even after TTL expiry without an extra blocking RPC, while the existing fallback `if (!this.#catalogCache.isFresh())` block (`src/runtime.ts:4526-4532`) remains live and reachable to refresh on unknown model IDs after TTL expiry.
  - In `#fetchCatalog(client, options)` (`src/runtime.ts:4492-4510`): when `!wasFreshHit && models.length > 0`, persist best-effort to disk via `#persistCatalogSync(models)`:
    - Resolve `homeDir = this.#resolveCatalogHomeDir()`; if `undefined`, return.
    - Build payload via `serializeModelCatalogForDisk(models)`.
    - Call existing `this.#writeJsonFileAtomicSync(homeDir, 'model-catalog.json', payload, 'model-catalog.json')` (enforces symlink rejection, `0o600` temp file, and 3-retry `EPERM`/`EACCES`/`EBUSY` atomic rename).
    - Wrap in `try/catch` calling `reportError('runtime: write model-catalog.json', err)` so disk write failures never abort `listModels()` or `runTurn()`.
    - Never overwrite `model-catalog.json` when `models.length === 0` (protects a good disk cache against a transient empty server response).
  - Because `quota` is stripped from disk-seeded models, `getQuotaStatusPill(modelId)` returns `null` until the first live fetch completes — never displaying stale quota percentages.

---

### 3.2 Verdict 2 — Mid-Loop Token & Context Usage on `tool_use`

#### A. L0 Event Contract (`src/types.ts`)
Update `TurnEvent` (`src/types.ts:588-600`) so `tool_use` always carries `usage: TurnUsage`:

```ts
export type TurnEvent =
  | { type: 'thinking_delta'; delta: string }
  | { type: 'text_delta'; delta: string }
  | { type: 'tool_use'; toolCalls: TurnToolCall[]; usage: TurnUsage }
  | {
      type: 'done';
      stopReason: 'stop' | 'length';
      usage: TurnUsage;
      finalStepCount: number;
      finalMetaCount: number;
    }
  | { type: 'error'; error: LgsvrError };
```

#### B. Per-Phase Watermark & Shared Usage Collector (`src/turn-coordinator.ts`)
Add five internal state fields to `TurnCoordinator`:
- `#phaseMetaWatermark: number` — initialized to `this.#baselineMetaCount` in the constructor; tracks the exclusive index in `generatorMetadata` already emitted by prior phases of this turn.
- `#consumedThroughStepIndex: number` — initialized to `this.#baselineStepCount - 1`; monotonic upper bound of step indices already accounted for by an emitted phase (primary OR fallback).
- `readonly #stepUsageByIndex = new Map<number, CortexStepUsage>()` — updated in `#handleStreamFrame` whenever `stepIndex >= this.#baselineStepCount && step.metadata?.usage !== undefined`.
- `readonly #emittedUsageStepIndices = new Set<number>()` — tracks step indices whose usage has already been accounted for in an emitted `tool_use` or `done` phase.
- `#yieldingToolBatch = false` — re-entrancy guard while `#triggerToolBatchYield()` awaits `getCascadeTrajectoryGeneratorMetadata`.

Add shared helper `#collectPhaseUsage(options: { allMeta?: readonly GeneratorMetadataEntry[]; stepsWithIndices?: ReadonlyArray<{ stepIndex: number; step: CortexStep }> }): TurnUsage`:
1. If `options.stepsWithIndices !== undefined`, merge any `step.metadata?.usage` (for `stepIndex >= this.#baselineStepCount`) into `this.#stepUsageByIndex`.
2. Record `const prevWatermark = this.#phaseMetaWatermark`.
3. **Primary path (`generatorMetadata`)**:
   - If `options.allMeta !== undefined`:
     - Slice `const phaseMeta = options.allMeta.slice(prevWatermark)`.
     - Extract `generatorUsages`: all `entry.chatModel?.usage` in `phaseMeta`.
     - Advance `this.#phaseMetaWatermark = Math.max(prevWatermark, options.allMeta.length)`.
     - If `generatorUsages.length > 0`:
       - Compute `maxKnownStepIndex` across keys in `this.#stepUsageByIndex` (default `-1`), mark every key currently in `this.#stepUsageByIndex` in `this.#emittedUsageStepIndices`, and advance `this.#consumedThroughStepIndex = Math.max(this.#consumedThroughStepIndex, this.#activePlannerStepIndex, maxKnownStepIndex)`.
       - This prevents a subsequent phase that falls back to `step.metadata.usage` from double-counting any step (including steps whose `metadata.usage` only appears later in `#settleIdle()`'s `fetchTrajectoryStepsFrom`) that was already covered by `generatorMetadata`.
       - Return `computeTurnUsage(generatorUsages)`.
4. **Fallback path (`step.metadata.usage`)**:
   - Collect `[stepIndex, usage]` entries from `this.#stepUsageByIndex` where `stepIndex > this.#consumedThroughStepIndex && !this.#emittedUsageStepIndices.has(stepIndex)`, sorted by `stepIndex` ascending.
   - If `k = unemitted.length > 0`:
     - Mark each collected `stepIndex` in `this.#emittedUsageStepIndices`.
     - Advance `this.#consumedThroughStepIndex = Math.max(this.#consumedThroughStepIndex, this.#activePlannerStepIndex, maxConsumedStepIndex)`.
     - Advance `this.#phaseMetaWatermark = Math.max(this.#phaseMetaWatermark, prevWatermark + k)` so a subsequent `generatorMetadata` response that catches up skips those `k` already-emitted generations (preventing fallback -> primary double-counting).
     - Return `computeTurnUsage(unemittedUsages)`.
   - Otherwise return zero `TurnUsage` (`computeTurnUsage([])`).

#### C. Async `#triggerToolBatchYield()` Re-Entrancy & Abort Safety (`src/turn-coordinator.ts:1530-1595`)
1. Guard `#evaluateYield`, `#scheduleMicroSettle`, and `#maybeSettlePendingIdle` with `!this.#yieldingToolBatch`.
2. In `#triggerToolBatchYield()` (invoked via `void this.#triggerToolBatchYield()`):
   - **Synchronously before any `await`**:
     - Set `this.#yieldingToolBatch = true`, clear `#microSettleTimer` and `#inactivityTimer`.
     - Splice `this.#arrivedCalls`, correlate each call ID, re-bind abort listeners, and insert into `this.#parkedCalls` (building `yieldedCalls: TurnToolCall[]`). If `yieldedCalls.length === 0`, clear `this.#yieldingToolBatch = false` and return.
     - Parking synchronously before `await` ensures `this.parkedCallCount > 0` (preventing premature `#settleIdle()`), ensures `cancel()` rejects all parked calls immediately, and allows late-arriving MCP calls to queue safely in `#arrivedCalls` for the next batch.
   - **Fetch metadata (fail-open on non-abort RPC error)**:
     - Call `this.#client.getCascadeTrajectoryGeneratorMetadata({ cascadeId: this.cascadeId }, { signal: this.#settleAbortController.signal })`.
     - On error: if `this.#terminated || this.#canceled || this.#settleAbortController.signal.aborted`, return immediately; otherwise log via `reportError('turn: fetch tool_use usage metadata', err)` and pass `allMeta: undefined` to `#collectPhaseUsage()` so it falls back to unemitted `#stepUsageByIndex` (or zero usage) without aborting a ready tool batch.
   - **After `await` (inside `try ... finally { this.#yieldingToolBatch = false; }`)**:
     - If `this.#terminated || this.#canceled`, return.
     - **Filter aborted parked calls BEFORE advancing watermarks**: compute `stillParked = yieldedCalls.filter((tc) => this.#parkedCalls.has(tc.id))`.
     - If `stillParked.length === 0`:
       - Clear `this.#yieldingToolBatch = false` **first** (so `!this.#yieldingToolBatch` guards do not suppress the recovery calls), then call `this.#resetInactivityTimer()`, `this.#maybeSettlePendingIdle()`, and `this.#evaluateYield('tool_call')`, and return **without** calling `this.#collectPhaseUsage(...)` (so unemitted usage remains available for `#settleIdle()` or the next batch).
     - Otherwise compute `usage = this.#collectPhaseUsage({ allMeta: metaRes?.generatorMetadata })`, set `this.#phaseSubstantiveOutput = true`, push `{ type: 'tool_use', toolCalls: stillParked, usage }`, set `this.#phaseDone = true`, and call `this.#wakeEventWaiter()`.

#### D. Exact Semantics Across All Five Edge Cases
- **(a) Sequential tool-calling rounds**:
  - Round 1 (`PLANNER_RESPONSE` + `tool_use`): slices `allMeta[baselineMetaCount .. k1)`, advances `#phaseMetaWatermark = k1`, emits Round 1's exact occupancy (`input`, `cacheRead`, `cacheWrite`) and `output`/`thinkingOutput`.
  - Round 2 (`PLANNER_RESPONSE` + `done` or next `tool_use`): slices `allMeta[k1 .. k2)`, advances `#phaseMetaWatermark = k2`, emits Round 2's exact occupancy and `output`/`thinkingOutput`.
  - Eliminates both zero-usage tool turns and cumulative multi-round `output`/`thinkingOutput` double-counting on `done`.
- **(b) Multiple serialized tool batches from a single `PLANNER_RESPONSE` step**:
  - Batch 1 consumes the `PLANNER_RESPONSE` step's `generatorMetadata` entry (and marks its step index emitted), reporting that LLM generation's exact usage.
  - Batch 2 (same `PLANNER_RESPONSE`, zero new LLM calls) sees an empty `allMeta.slice(#phaseMetaWatermark)` and no unemitted `#stepUsageByIndex`, emitting zero `TurnUsage` (`{ input: 0, output: 0, cacheRead: 0, cacheWrite: 0, totalTokens: 0 }`) so Pi never double-counts `output` tokens or fabricates a second LLM generation.
- **(c) `max_tokens` auto-continuation folding into `tool_use` (`src/runtime.ts`)**:
  - In `#drainTurnWithContinuations()` (`src/runtime.ts:4607-4630`), when `rawEvent.type === 'tool_use'`, fold accumulated `max_tokens` segment output/thinking into `rawEvent.usage` using `#mergeContinuationUsage`:
    ```ts
    const foldedUsage =
      continuationCount > 0
        ? this.#mergeContinuationUsage(
            summedOutput,
            summedThinking,
            hasThinkingOutput,
            rawEvent.usage,
          )
        : rawEvent.usage;
    ```
    Yield `{ type: 'tool_use', toolCalls: unwrappedCalls, usage: foldedUsage }` on both persistent and ephemeral paths so prior `length`-truncated segments' `output` and `thinkingOutput` tokens are never dropped when a continuation segment ends in a tool call.
- **(d) Pi Adapter `tool_use` usage assignment (`src/pi-adapter.ts`)**:
  - In `createStreamSimple()` `case 'tool_use':` (`src/pi-adapter.ts:1287-1330`), assign `partial.usage = toPiUsage(event.usage);` immediately after `closeActiveThinking(); closeActiveText();` and **before** emitting `toolcall_start`/`toolcall_delta`/`toolcall_end` and `done` (`reason: 'toolUse'`), so both streaming `partial` snapshots and the final `AssistantMessage` carry accurate token usage.
- **(e) `TurnAnchor.metaCount` (`finalMetaCount`) preservation**:
  - In `#settleIdle()`, `finalMetaCount` remains `allMeta.length` (absolute generator metadata count for the cascade), completely unaffected by `#phaseMetaWatermark`. `TurnAnchor.metaCount` and `session.lastMetaCount` stay exact for subsequent turns, Step 4 reverts, and Step 5 forks.

---

### 3.3 Pre-Existing Bug Fixes & Preserved Invariants

1. **Stale `#lastStopReason` across `PLANNER_RESPONSE` steps (`src/turn-coordinator.ts:1231-1250` & `#settleIdle()` `src/turn-coordinator.ts:1679-1691`)**:
   - **Defect**: When a strictly newer `PLANNER_RESPONSE` step arrives (`stepIndex > this.#activePlannerStepIndex`), `#lastStopReason` was not reset. If an earlier planner step carried `stopReason: 'MAX_TOKENS'` (`'length'`) and a subsequent planner step omitted `stopReason` (`undefined`), `#settleIdle()` erroneously reported `stopReason: 'length'`. Similarly, `#settleIdle()`'s `newSteps` sweep iterated every planner step in order and could re-apply an earlier step's `MAX_TOKENS` when a newer step had `stopReason: undefined`.
   - **Fix**:
     - In `#processPlannerResponseStep` (`src/turn-coordinator.ts:1231-1244`), set `this.#lastStopReason = 'stop'` inside `if (stepIndex > this.#activePlannerStepIndex)`.
     - In `#settleIdle()` (`src/turn-coordinator.ts:1679-1691`), advance `this.#activePlannerStepIndex = absStepIndex` and reset `this.#lastStopReason = 'stop'` whenever `absStepIndex > this.#activePlannerStepIndex`, and update `this.#lastStopReason = mapStopReason(step.plannerResponse.stopReason)` only when `absStepIndex === this.#activePlannerStepIndex && step.plannerResponse?.stopReason !== undefined`.

2. **Preserved Invariant — `getQuotaDisplayMode()` Cold-Start Zero-I/O**:
   - `getQuotaDisplayMode()` (`src/runtime.ts:1515-1551`) resolves via `#resolveQuotaHomeDir()`, which intentionally returns `undefined` while `this.#serverHandle === null`. This behavior is **intentionally preserved** unchanged to honor `docs/specs/cross-slot-session-continuity.md` §3.4 Bug #2 and keep existing cold-start zero-I/O tests (`tests/runtime.test.mjs:4908-4935`) green. `model-catalog.json` uses its own `#resolveCatalogHomeDir()` helper.

---

## 4. Failure Modes & Trust-Boundary Controls

| Failure Mode / Boundary | Handling |
|---|---|
| Missing `model-catalog.json` (`ENOENT`) | Silent no-op; `peekCachedModels()` returns `[]` with zero errors logged. |
| Symlinked `<rootHomeDir>`, ancestor, or `model-catalog.json` | Rejected via `assertSafePersistencePath` + `lstatSync`; read fails open to `[]` with `reportError`; write aborts without modifying target and logs via `reportError`. |
| Oversized (`> 2 MiB`), non-regular, or corrupt `model-catalog.json` | Checked via `lstatSync.size` before reading; fails open to `[]` with `reportError`. |
| Hand-edited `quota` in `model-catalog.json` | Stripped unconditionally by `parsePersistedModelCatalog` and `ModelCatalogCache.seedFromDisk`; `getQuotaStatusPill` returns `null` until live refresh. |
| Transient empty live `GetAvailableModels({})` response | `#persistCatalogSync` skips writing when `models.length === 0`, preserving any existing disk cache. |
| Windows `EPERM`/`EACCES`/`EBUSY` on `model-catalog.json` read or rename | Both `readFileSync` (in `#ensureCatalogHydratedFromDisk`) and `renameSync` (in shared `#writeJsonFileAtomicSync`) retry up to 3 times with 10/20/30 ms backoff; leftover `.tmp` unlinked in `finally`. |
| Unit tests omitting `isolatedHome` with `testHost.startServer` | `#resolveCatalogHomeDir()` uses only `config.isolatedHome` and returns `undefined` when omitted (ignoring ambient `PI_AGY_LGSVR_HOME`); zero reads/writes against `~/.cache/antigravity-lgsvr`. |
| `getCascadeTrajectoryGeneratorMetadata` fails during `#triggerToolBatchYield()` | Non-abort errors log via `reportError` and fall back to unemitted `#stepUsageByIndex` (or zero usage) without aborting the tool batch; abort errors exit cleanly. |
| Turn canceled or parked MCP call aborted while awaiting `tool_use` metadata | `#parkedCalls` is populated before `await`, so `cancel()` rejects parked calls and aborts `#settleAbortController` immediately; aborted individual calls are filtered before pushing `tool_use`. |
| Late MCP call arriving during `tool_use` metadata `await` | `#yieldingToolBatch === true` holds it in `#arrivedCalls` until the next `resumeWithToolResults()` phase. |

---

## 5. Non-Goals & Explicit Shortcuts (Ponytail `full`)

- **No streaming `toolcall_delta` arguments**: Blocked by `call_tool` unwrapping, short-circuited tools lacking Pi retraction, serialized multi-tool execution, and out-of-order MCP arrival (`shortcut: keep atomic toolcall_start/delta/end on tool_use`).
- **No disk-cached quota display**: Stale quota fractions mislead users; `quota` is stripped on disk and populated only from live `GetAvailableModels({})`.
- **No `getQuotaDisplayMode()` cold-start disk read**: Intentionally preserved as zero-I/O per `cross-slot-session-continuity.md` Bug #2.
- **No legacy migration or compat shims**: `TurnEvent['tool_use']` requires `usage: TurnUsage` directly; zero optional fallback shims.

---

## 6. 100% Offline Verification & Test Plan

All tests run offline via `npm run check`, `npm run test:doorstop`, and `npm test` using temporary directories under `os.tmpdir()` and fake Connect-RPC servers via `@internal TestHostOverrides.startServer`.

### Existing Test Hygiene & Alignment
- **`tests/pi-extension.test.mjs`**: Add suite-level `before`/`after` hooks isolating `process.env.PI_AGY_LGSVR_HOME` to a clean temporary directory under `os.tmpdir()` (restoring the previous env value and removing the temp dir in `after`) so production-singleton calls without `testHost` never read from or write to the developer's `~/.cache/antigravity-lgsvr`.
- **`tests/runtime.test.mjs:278` & `tests/pi-adapter.test.mjs:845`**: Confirm mock-host runtimes without `isolatedHome` remain completely isolated (`peekCachedModels() === []` and `allowNetwork: false` returns `[]`) even when ambient `process.env.PI_AGY_LGSVR_HOME` points to a populated directory.
- **`tests/turn-coordinator.test.mjs`**: Update all 5 existing `assert.deepEqual` `tool_use` event assertions (`:923`, `:1084` [Batch 2 expects zero `TurnUsage`], `:1195`, `:1299`, `:1541`) to assert the required `usage: TurnUsage` field.
- **JSDoc alignment**: Tighten JSDoc wording in `index.ts:9` and `src/pi-adapter.ts:976` from `"zero I/O"` to `"zero network / server-spawn I/O"`.

### `tests/types.test.mjs`
1. Verify `TurnEvent` `tool_use` shape includes `usage: TurnUsage` (type-checked under `npm run check` and runtime object shape assertions).

### `tests/catalog.test.mjs`
2. **`serializeModelCatalogForDisk` & `stripModelQuota`**: Strips `quota` from every model (including effort-grouped families), preserves `effortVariants`/`defaultEffort`/`rawVariantsById`/`contextWindow`/`maxOutputTokens`/`supportsImages`/`supportsThinking`, includes `version: 1` and `savedAt`, and caps at `MAX_PERSISTED_CATALOG_MODELS` (256).
3. **`parsePersistedModelCatalog`**:
   - Round-trips valid v1 JSON (including UTF-8 BOM).
   - Strips hand-injected `quota` fields from disk JSON.
   - Returns `null` on invalid JSON, wrong `version`, missing/non-array `models`, or invalid `savedAt` (non-number, `NaN`, `Infinity`, negative).
   - Sanitizes malformed entries (drops `MODEL_UNSPECIFIED`/missing `id`, clamps `contextWindow`/`maxOutputTokens`, filters invalid `effortVariants`/`rawVariantsById`, deduplicates by `id`).
4. **`ModelCatalogCache.seedFromDisk` & `hasLiveSnapshot`**:
   - `seedFromDisk` seeds `#models` (with `quota` stripped) while keeping `isFresh() === false` and `hasLiveSnapshot() === false` (even when `now()` returns `0`).
   - Does not overwrite an already-populated live cache; ignores empty arrays.
   - Subsequent `cache.get(client)` (`force: false`) still invokes `getAvailableModels` and transitions both `isFresh()` and `hasLiveSnapshot()` to `true`; after TTL expiry, `isFresh()` becomes `false` while `hasLiveSnapshot()` remains `true`.

### `tests/turn-coordinator.test.mjs`
5. **Mid-loop `tool_use` usage & sequential rounds (no double-counting)**:
   - Two-round tool turn (`PLANNER_RESPONSE` #1 -> `tool_use` -> resume -> `PLANNER_RESPONSE` #2 -> `done`) verifies `tool_use.usage` equals Round 1's `generatorMetadata` entry, `done.usage` equals Round 2's entry only (zero `output`/`thinkingOutput` double-counting), and `done.finalMetaCount` equals total `generatorMetadata.length`.
6. **Serialized multi-tool batches from one `PLANNER_RESPONSE`**:
   - Single `PLANNER_RESPONSE` declaring 2 sequential tools (`toolA`, `toolB`) yields Batch 1 with real usage and Batch 2 with zero `TurnUsage` (`totalTokens: 0`), followed by `done` with the post-tool `PLANNER_RESPONSE` usage.
7. **Bidirectional fallback <-> primary watermark consistency**:
   - **Fallback -> Primary**: Round 1 `tool_use` sees empty/failing `getCascadeTrajectoryGeneratorMetadata` and falls back to `step.metadata.usage` (advancing `#phaseMetaWatermark` by `k = 1` and `#consumedThroughStepIndex`); Round 2 `done` receives full `generatorMetadata` containing both Round 1 and Round 2 entries and emits only Round 2's usage with zero double-counting.
   - **Primary -> Fallback**: Round 1 `tool_use` consumes `generatorMetadata` (advancing `#consumedThroughStepIndex` through `#activePlannerStepIndex`); Round 2 `done` falls back to `step.metadata.usage` (including Round 1's `step.metadata.usage` returned by `fetchTrajectoryStepsFrom`) and emits only Round 2's step usage with zero double-counting.
8. **Cancel / abort during `tool_use` metadata fetch**:
   - Slow `getCascadeTrajectoryGeneratorMetadata` canceled mid-flight rejects parked calls cleanly, emits `canceled`, and never pushes a stray `tool_use`.
   - Individual parked MCP call aborted during `getCascadeTrajectoryGeneratorMetadata` (leaving `stillParked.length === 0`) clears `#yieldingToolBatch` before recovery without consuming `#phaseMetaWatermark`, allowing `#settleIdle()` to collect the unemitted usage cleanly.
9. **Stale `#lastStopReason` reset across `PLANNER_RESPONSE` steps**:
   - Step N has `stopReason: 'MAX_TOKENS'` + tool call; Step N+2 has `stopReason: undefined` + final text -> `done.stopReason === 'stop'` (both when streamed live and when flushed in `#settleIdle()`).

### `tests/runtime.test.mjs`
10. **Cold-start disk catalog hydration, `hasLiveSnapshot()` refresh, & persistence**:
    - Runtime A with temp `isolatedHome` runs `listModels()` -> writes `<isolatedHome>/model-catalog.json` with `version: 1`, `savedAt`, and zero `quota` fields.
    - Fresh Runtime B with the same `isolatedHome`: `peekCachedModels()` returns hydrated models with zero server spawn (`startCount === 0`) and `quota === undefined`; `getQuotaStatusPill()` returns `null`; first `runTurn()` refreshes live `GetAvailableModels` once (`!hasLiveSnapshot()`), populates live `quota`, and updates `model-catalog.json`; subsequent turns for known models after TTL expiry stay fast without redundant refresh, while unknown model IDs after TTL expiry still trigger the `!isFresh()` refresh.
    - Disposed runtime (`#disposed === true`) and `#handleServerExit()` do not trigger unexpected disk re-hydration.
11. **Disk cache trust boundaries & fail-open**:
    - Symlinked `model-catalog.json`, symlinked `isolatedHome`, corrupt JSON, wrong `version`, invalid `savedAt`, and oversize (`> 2 MiB`) file all fail open to `[]` without throwing.
    - Transient empty `GetAvailableModels({})` does not overwrite an existing non-empty `model-catalog.json`.
12. **Unit test isolation under ambient `PI_AGY_LGSVR_HOME`**:
    - Runtime created with `testHost.startServer` and no `isolatedHome` ignores ambient `process.env.PI_AGY_LGSVR_HOME`, performs zero reads/writes to `~/.cache/antigravity-lgsvr`, and returns `[]` on cold `peekCachedModels()`.
13. **`max_tokens` continuation folding into `tool_use`**:
    - Segment 0 stops with `length` (`output: 400, thinkingOutput: 50`), continuation Segment 1 yields `tool_use` (`input: 1000, output: 120, thinkingOutput: 20`) -> emitted `tool_use.usage` has `input: 1000, output: 520, thinkingOutput: 70, totalTokens: 1520`.
14. **Preserved `getQuotaDisplayMode()` cold-start zero-I/O**:
    - Existing Bug #2 tests continue passing unchanged alongside cold-start `model-catalog.json` hydration.

### `tests/pi-adapter.test.mjs`
15. **`tool_use` populates `AssistantMessage.usage`**:
    - `createStreamSimple` on a `tool_use` event assigns `toPiUsage(event.usage)` to `partial.usage` before `toolcall_start`/`toolcall_delta`/`toolcall_end` and `done` (`reason: 'toolUse'`), verifying `input`, `output`, `cacheRead`, `cacheWrite`, `reasoning`, and `totalTokens` are non-zero and accurate.
16. **Cold-start `refreshModels({ allowNetwork: false })` with disk-seeded runtime**:
    - Returns provider model configs mapped from disk-seeded `peekCachedModels()` with zero server spawn (`startCount === 0`), while `refreshModels({ allowNetwork: true })` refreshes live models.

### Verification Gate

```bash
npm run check
npm run test:doorstop
npm test
```
