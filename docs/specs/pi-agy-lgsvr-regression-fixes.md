# `pi-agy-lgsvr` Regression Remediation & Hardening Specification

## 1. Scope & Priority Order (ROI-Ranked)

This specification defines the regression fixes and whole-tree hardening changes for `pi-agy-lgsvr` relative to `pi-agy-mod`, preserving every locked invariant in `AGENTS.md`:

- **Cascade RPC Only**: Zero ACP stdio JSON-RPC, zero `agy` CLI shelling, zero SQLite trajectory DB mutation.
- **Doorstop-Only Production Runtime**: All 17 `lgsvr-mods/*.json` patches remain mandatory; no new binary RE or doorstop mods.
- **Strict L0–L5 Lower-Triangular DAG**: Zero upward or cyclic imports; zero `@earendil-works/*` imports in L0–L3; L5 `index.ts` imports ONLY from L0 (`./src/types.ts`), L3 (`./src/runtime.ts`), L4 (`./src/pi-adapter.ts`), and `@earendil-works/pi-coding-agent` (never `./src/catalog.ts` or `./src/doorstop.ts`).
- **100% Offline Verification & Zero Cold-Start I/O**: Every test uses local fakes/mocks on `127.0.0.1`; zero real credentials, live network calls, or touching `~/.pi/agent/antigravity-lgsvr` in offline tests.

### In-Scope Work Packages (Ordered by ROI)

1. **WP1 — Foundation, Security & Concurrency Hardening (L0–L3)**:
   - Port JSON-quoted secret redaction (`access_token`, `refresh_token`, `id_token`, `client_secret`, `api_key`, `private_key`, `authorization`, `token`, `password`, `secret`) into L0 `redactSecrets`.
   - Consolidate duplicated helpers (`isPlainRecord` with strict prototype check, `getEnvCaseInsensitive`, `resolveConfig(input?: LgsvrConfigInput): LgsvrConfig`, `DEFAULT_CONTEXT_WINDOW`, `DEFAULT_MAX_OUTPUT_TOKENS`) into L0 `src/types.ts`.
   - Fix `owner.lock` exit ordering (`handleUnexpectedExit` runs `exitListeners` inside `try { ... } finally { runIdempotentCleanupSync(); }`), serialize stale `owner.lock` reclamation with an atomic symlink-checked `owner.lock.reclaim` guard handling Windows NTFS `EPERM`/`EACCES`/`EBUSY`, and upgrade default contended fallback from ephemeral temp dir to persistent numbered slots (`<resolvedHome>/slots/slot-1..8`, each with `<slotDir>/antigravity`).
   - Await in-flight `#startPromise` inside `LgsvrRuntime.#performDispose()` *after* aborting `#startAbortController`.
   - Strip UTF-8 BOM (`\uFEFF`) when loading `sessions.json` and refuse to overwrite an existing corrupt/unparseable/unknown-version `sessions.json` file (scoped to `loadedSessionsHomeDir`).
2. **WP2 — Thinking Effort Family Grouping & Model Switching (L2–L4)**:
   - Group thinking-capable effort-suffixed sibling variants returned by `GetAvailableModels` into a single logical `CatalogModel` with `effortVariants`, `defaultEffort`, and `rawVariantsById`, while preserving direct lookup compatibility for raw/suffixed model IDs and keeping single-variant or non-thinking models ungrouped.
   - Emit multi-tier `thinkingLevelMap` in L4 `src/pi-adapter.ts` (and pin missing/unrecognized `thinkingLevel` to `'medium'` when `supportsThinking === true`).
   - Resolve `(modelId, reasoningEffort) -> modelEnum` in L3 `src/runtime.ts`.
   - Remove `model` from `prefixKeys[0]` (`entry0`) so between-turn model and effort switches reuse the live `cascadeId` via `SendUserCascadeMessageRequest.cascadeConfig.plannerConfig.requestedModel.model`, while enforcing an explicit `modelId` + `modelEnum` equality guard in Step 1 (`matchParkedContinuation`).
3. **WP3 — Turn Resilience: Auto-Continuation, Stall Timeout, Mid-Turn Steering, Prose Replay & Step 5 Self-Fork (L2–L3)**:
   - Add `turnInactivityTimeoutMs` (default `300_000`, paused ONLY while `this.#parkedCalls.size > 0`, cleared during `#settlingIdle`) and pass `#settleAbortController.signal` to `#settleIdle()` RPCs in L2 `TurnCoordinator` (keeping micro-settle and cancel timers ref'd per Node 22 commit `495213d`).
   - Add transparent `max_tokens` (`stopReason === 'length'`) auto-continuation loop (default `longDecodeContinuations = 3`) in L3 `src/runtime.ts` shared across both Step 1 and Steps 3–6.
   - Relax Step 1 (`matchParkedContinuation`) in L3 `src/runtime.ts` to accept trailing plain user steer messages and images (using synchronous cached model resolution from `#catalogCache.peek()`), embedding `<user_steer>` text (with boundary-tag escaping) and supported steer images into the same parked `McpToolResult` target, degrading unsupported `toolResult` images to a placeholder, and throwing `invalid_argument` on unsupported user steer images (matching Steps 3–6).
   - Upgrade `<conversation_history>` serialization to anti-mimicry prose format (`[Prior action #N: ...]` / `[Outcome of prior action #N (...):] ... [End of outcome #N]`), escape bracketed headers at line starts with `\u200B`, add anti-mimicry guidance to `<system_instructions>`, and omit empty `<conversation_history>` when no renderable sections exist.
   - Allow Step 5 (`ForkConversation`, including self-fork of `currentSession.cascadeId` at `anchor.stepCount - 1`) when Step 4 (`RevertToCascadeStep`) fails, iterating verified candidates sorted by `matchLen` descending (external peer preferred on ties).
4. **WP4 — TUI Quota Status Bar, Proactive Warnings, Auto Model Registration & Session Lifecycle Hooks (L2–L5)**:
   - Add pure quota formatting helpers (`formatRelativeReset`, `formatQuotaStatusPill`, `formatQuotaReport`) in L2 `src/catalog.ts` while keeping `formatQuotaSummary` unchanged for backward compatibility; surface them through L3 `src/runtime.ts` (keeping L2 `ModelCatalogCache` pure in-memory and L5 free of L1/L2 imports).
   - Consolidate all persistent-home disk I/O (including `quota-display.json`) into L3 `src/runtime.ts` (symlink-checked via L1 `assertNoSymlinkAncestors`, active only when `persistentHomeDir` is resolved, zero cold-start I/O).
   - Expose multi-subscriber `runtime.onModelsChanged(listener): () => void` on L3 `LgsvrRuntime` (safe across `/reload` singleton reuse).
   - In L5 `index.ts`: add persistent status bar pill (`ctx.ui.setStatus`), silent post-turn refresh on `agent_settled`, singleton-scoped deduplicated `<= 20%` (`warning`) and `<= 5%` (`error`) proactive alerts, persisted `remaining`/`used` preference (`PI_AGY_LGSVR_QUOTA_DISPLAY` override), cancellable `BorderedLoader` for `/agy-lgsvr refresh` and `/agy-lgsvr quota` (manual `/agy-lgsvr quota` forces `force: true`), and runner-scoped `session_tree` / `session_compact` parked-turn teardown hooks.

### Explicitly Skipped / Protocol Tradeoffs

- **Native system prompt channel (`_meta.antigravity.systemPrompt.append`)**: Skipped (`shortcut: Cascade hub RPC does not expose an ACP systemPrompt field; upgrade only if upstream adds a native plannerConfig system prompt field`).
- **Post-tool 503 native step resume without text replay**: Skipped (`shortcut: Cascade RPC has no user-less resume RPC and RevertToCascadeStep requires terminal turn boundaries; SQLite mutation is forbidden by Locked Invariant #1`).
- **32-image / 20 MiB historical replay cap**: Retained intentionally as a unary JSON payload safeguard.
- **Disk catalog cache (`catalog-cache.json`)**: Skipped (`shortcut: GetAvailableModels is a fast local loopback RPC once started, and onModelsChanged updates Pi's picker automatically; skipping disk cache preserves zero cold-start I/O and avoids persistentHomeDir cold-start paradox`).
- **Incremental `toolcall_delta` argument streaming**: Skipped (low ROI; requires preview/scrub reconciliation across `PLANNER_RESPONSE` and MCP park).
- **Shared cross-process `language_server.exe` daemon**: Skipped (`shortcut: persistent numbered slots avoid a multi-tenant MCP broker daemon; upgrade only if users require cross-terminal session resume of the exact same cascadeId`).

---

## 2. Detailed Design by Layer

### 2.1 L0 (`src/types.ts`)

1. **Secret Redaction (`redactSecrets`)**:
   - Add JSON-quoted secret field redaction matching `pi-agy-mod`:
     `/"(access_token|refresh_token|id_token|client_secret|api_key|private_key|authorization|token|password|secret)"\s*:\s*"[^"]*"/gi` -> `'"$1":"[REDACTED]"'`.
2. **Shared Utilities & Constants**:
   - Export `DEFAULT_CONTEXT_WINDOW = 1_000_000`, `DEFAULT_MAX_OUTPUT_TOKENS = 65_536`.
   - Export `isPlainRecord(value: unknown): value is Record<string, unknown>` using strict prototype check (`proto === Object.prototype || proto === null`).
   - Export `getEnvCaseInsensitive(env: NodeJS.ProcessEnv, key: string): string | undefined`.
   - Export `resolveConfig(input?: LgsvrConfigInput): LgsvrConfig` (clamping `longDecodeContinuations` to integer `0..10` and `turnInactivityTimeoutMs` to integer `>= 0`). Do NOT add a redundant `ResolvedLgsvrConfig` alias or unused `env` parameter.
3. **Config & Domain Types**:
   - Add `longDecodeContinuations: number` (default `3`) and `turnInactivityTimeoutMs: number` (default `300_000`, `0` disables) to `LgsvrConfig` / `DEFAULT_CONFIG`.
   - Define `ThinkingLevelName = 'minimal' | 'low' | 'medium' | 'high' | 'xhigh' | 'max'` and `THINKING_LEVEL_ORDER: readonly ThinkingLevelName[] = ['minimal', 'low', 'medium', 'high', 'xhigh', 'max']` in L0 so L2/L3 never import `@earendil-works/pi-ai`.
   - Extend `CatalogModel` with optional:
     - `effortVariants?: Partial<Record<ThinkingLevelName, string>>` (tier -> wire `modelEnum`)
     - `defaultEffort?: ThinkingLevelName`
     - `rawVariantsById?: Readonly<Record<string, { tier: ThinkingLevelName; modelEnum: string }>>` (maps every grouped raw wire ID to its exact tier and `modelEnum`)

### 2.2 L2 (`src/server-process.ts`)

1. **Exit Cleanup Ordering**:
   - In `handleUnexpectedExit`, invoke `for (const listener of [...exitListeners])` inside `try { ... } finally { runIdempotentCleanupSync(); }` so synchronous `sessions.json` persistence completes while `owner.lock` is still held.
2. **Atomic Stale Lock Reclamation (Windows-Safe)**:
   - Implement `acquireExclusiveOwnerLock(dir, pid)`:
     - Verify `owner.lock` with `assertLockNotSymlinkOrDir`. Attempt `openSync(lockPath, 'wx')`.
     - On `EEXIST`, check `isStaleDeadExternalLock(lockPath)`. If live, return `false`.
     - If stale, verify `<dir>/owner.lock.reclaim` with `assertLockNotSymlinkOrDir` and acquire it via `openSync(reclaimPath, 'wx')`.
       - If `reclaimPath` exists: read its PID/mtime; if its PID is alive OR it is unparseable/empty and `< 10_000 ms` old, return `false` (contended). If its PID is dead or `>= 10_000 ms` old, unlink `reclaimPath` (retrying briefly on Windows `EPERM`/`EACCES`/`EBUSY`) and retry `openSync(reclaimPath, 'wx')` once; if still contended, return `false`.
     - Inside the reclaim guard (`try { ... } finally { safeUnlink(reclaimPath); }`):
       - Re-verify `isStaleDeadExternalLock(lockPath)` (if now live, return `false`).
       - Unlink `lockPath` and recreate via `openSync(lockPath, 'wx')` with brief bounded retry (e.g., up to 3 attempts, 15ms delay) on Windows NTFS `EPERM`/`EACCES`/`EBUSY`. If still contended after retries, return `false` (never crash default mode).
3. **Persistent Numbered Slot Fallback**:
   - When `explicitIsolatedHome` is `true` and `<resolvedHome>/owner.lock` is held by a live process: keep throwing `LgsvrError('failed_precondition', ...)` (preserves existing external contract).
   - When `explicitIsolatedHome` is `false` and `<resolvedHome>/owner.lock` is held by a live process:
     - Ensure `<resolvedHome>/slots` (`0o700`, symlink-checked).
     - Probe `<resolvedHome>/slots/slot-1` through `<resolvedHome>/slots/slot-8`: for each slot, create `<slotDir>` and `<slotDir>/antigravity` (`0o700`), verify zero symlinks on every segment via `assertNoSymlinkAncestors`, and call `acquireExclusiveOwnerLock(slotDir, pid)`.
     - On the first acquired slot, use `geminiDir = slotDir`, `persistentHomeDir = slotDir`, `ownsGeminiDir = false`, `ownerLockPath = path.join(slotDir, 'owner.lock')`.
     - Only if all 8 slots are occupied by live processes, fall back to the existing ephemeral temp dir (`pi-agy-lgsvr-home-*`, `ownsGeminiDir: true`, `persistentHomeDir: undefined`).

### 2.3 L2 (`src/catalog.ts`)

1. **Effort Family Grouping**:
   - Parse all available wire entries as before.
   - Normalize tier strings via `normalizeThinkingLevel(raw?: string): ThinkingLevelName | undefined` (stripping optional `THINKING_LEVEL_` prefix and lowercasing, matching `THINKING_LEVEL_ORDER`).
   - Extract optional suffix from `id` via `/^(.+)-(minimal|low|medium|high|xhigh|max)$/i`:
     - Only entries with `supportsThinking === true` participate in family grouping (non-thinking models are never grouped and never forced to `supportsThinking: true`).
     - For each thinking-capable entry, determine `(baseId, tier)`:
       - `tier` precedence: normalized `entry.thinkingLevel` > ID suffix tier.
       - `baseId`: suffix-stripped `entry.id` if `entry.id` has a valid effort suffix, else `entry.id`.
     - Group thinking-capable entries sharing the same `baseId` ONLY when `group.length >= 2` AND at least 2 distinct tiers are present (so a single-variant model like `gpt-oss-120b-medium` remains ungrouped).
     - On duplicate `(baseId, tier)` collision within a group, keep the first-seen entry.
     - Build the grouped `CatalogModel`:
       - `id`: `baseId`
       - `name`: stripped trailing effort suffix (e.g., `(Low)` / `Low` / `-low`) from displayName if present, else base displayName
       - `effortVariants`: `{ [tier]: entry.modelEnum }`
       - `rawVariantsById`: `{ [entry.id]: { tier, modelEnum: entry.modelEnum } }` for every grouped wire entry
       - `defaultEffort`: `'high'` if present, else `'medium'` if present, else highest-ranked tier in `effortVariants`
       - `modelEnum`: `effortVariants[defaultEffort]`
       - `thinkingLevel`: `defaultEffort`
       - `supportsThinking`: `true`
       - `supportsImages`: logical OR across siblings
       - `contextWindow` / `maxOutputTokens`: max across siblings
       - `quota`: sibling with minimum `remainingFraction` (breaking ties by earliest `resetTime`)
   - Update `ModelCatalogCache.findModel(idOrEnum)` to match:
     1. `m.id === idOrEnum`
     2. `m.rawVariantsById?.[idOrEnum] !== undefined`
     3. `m.modelEnum === idOrEnum`
     4. `Object.values(m.effortVariants ?? {}).includes(idOrEnum)`
2. **Quota Formatting (Pure, Zero FS I/O)**:
   - Keep `formatQuotaSummary(models, mode)` **unchanged** (preserving existing callers and `tests/catalog.test.mjs`).
   - Export `formatRelativeReset(resetTimeIso: string, nowMs = Date.now()): string`: parses ISO timestamp; if unparseable returns raw string; if delta `<= 0` returns `'now'`; if `< 60_000 ms` returns `'<1m'`; else formats compact `Xd Yh` / `Xh Ym` / `Xm`.
   - Export `formatQuotaStatusPill(model: CatalogModel | undefined, mode: QuotaDisplayMode): { text: string; level: 'normal' | 'warning' | 'error'; remainingPct: number } | null`:
     - Uses `remainingPct = Math.round(clampedRemaining * 100)` and `displayPct = mode === 'used' ? 100 - remainingPct : remainingPct`.
     - Severity aligned to `remainingPct`: `<= 5` -> `'error'`, `<= 20` -> `'warning'`, else `'normal'`.
     - Text: `AGY ${displayPct}%`.
   - Export `formatQuotaReport(models: readonly CatalogModel[], mode: QuotaDisplayMode = 'remaining', nowMs = Date.now()): { text: string; level: 'info' | 'warning' | 'error' }`:
     - Renders 10-cell ASCII bar (`[████████░░]`), percentage, mode, and `resets in <relative>` (or `resets <raw>` if unparseable), and computes worst-case `level` across models (`<= 5%` -> `'error'`, `<= 20%` -> `'warning'`, else `'info'`).

### 2.4 L2 (`src/turn-coordinator.ts`)

1. **Turn Inactivity Stall Timeout**:
   - Accept `inactivityTimeoutMs?: number` in `TurnCoordinatorOptions` (default `DEFAULT_CONFIG.turnInactivityTimeoutMs`; `0` disables).
   - Start/reset an inactivity watchdog timer whenever a stream frame, delta, or step update arrives.
   - Pause the watchdog **ONLY** while `this.#parkedCalls.size > 0` (tools actually yielded to Pi—never pause on `#arrivedCalls.length` before yielding). Resume when `this.#parkedCalls.size` returns to `0`.
   - Clear the watchdog when `#settlingIdle` begins (unary settle RPCs use `unaryTimeoutMs`) and on every terminal path (`#finish` / `finally`).
   - When the watchdog fires: construct `const stallErr = new LgsvrError('unavailable', 'Cascade turn stalled due to inactivity', { retryable: true })`, call `this.#failTurn(stallErr)`, and fire `void this.#bestEffortCancelRpc()` without pushing a duplicate `'canceled'` event.
2. **Cancellable Idle Settlement**:
   - Maintain `#settleAbortController = new AbortController()` aborted inside `cancel()`.
   - Pass `{ signal: this.#settleAbortController.signal }` to `fetchTrajectoryStepsFrom` and `getCascadeTrajectoryGeneratorMetadata` inside `#settleIdle()`.
   - Keep `#scheduleMicroSettle` and `#bestEffortCancelRpc` timers ref'd (preserving commit `495213d`).
3. **Allow Empty Output for Continuation Segments**:
   - Accept `allowEmptyOutput?: boolean` (default `false`) in `TurnCoordinatorOptions`. When `true` and `!this.#phaseSubstantiveOutput` during `#settleIdle()`, settle cleanly with `type: 'done'`, `stopReason: 'stop'`, and the server's actual `finalStepCount`, `finalMetaCount`, and `usage` instead of throwing `malformed_response`.

### 2.5 L3 (`src/runtime.ts`)

1. **Effort-Aware Model Resolution**:
   - Add `resolveModelEnumForRequest(model: CatalogModel, requestedModelId: string, reasoningEffort?: ThinkingLevelName): string`:
     - If `reasoningEffort` is provided and `model.effortVariants` exists:
       - If `model.effortVariants[reasoningEffort]` exists, return it.
       - Otherwise pick the nearest supported tier in `model.effortVariants` by `|rank(candidate) - rank(requested)|`, breaking ties toward the **higher** tier (`THINKING_LEVEL_ORDER`).
     - If `reasoningEffort` is omitted and `model.rawVariantsById?.[requestedModelId]` exists, return `model.rawVariantsById[requestedModelId].modelEnum`.
     - Otherwise return `model.modelEnum`.
2. **Model-Agnostic `prefixKeys[0]` & Step 1 Synchronous Resolution**:
   - Remove `model` from `entry0` in `computePrefixKeys`.
   - In Step 1 (before `#acquireStep1TurnLease` / `matchParkedContinuation`): resolve `(resolvedModel, resolvedModelEnum)` **synchronously** from `this.#catalogCache.peek()` (never calling async `GetAvailableModels` inside Step 1). If not found in cache, Step 1 returns `null` and falls through to Step 2 teardown.
   - In `matchParkedContinuation`: require `existingSession.modelId === request.modelId && existingSession.modelEnum === resolvedModelEnum`.
   - Update `boundSession.modelId = request.modelId` and `boundSession.modelEnum = resolvedModelEnum` on every turn sent via Steps 3–6.
3. **Mid-Turn User Steering in Step 1 (`matchParkedContinuation`)**:
   - Generalize `sawSystemUpdate` to `sawTrailingUser`: once any trailing `role === 'user'` message appears after the parked `toolResult`s, no subsequent `toolResult` is allowed; preserve chronological order across interleaved `systemUpdate` and plain `user` messages.
   - Image handling in Step 1:
     - If `!resolvedModel.supportsImages` and any trailing plain `user` steer message has `images.length > 0`: throw `LgsvrError('invalid_argument', ...)` (consistent with Steps 3–6 `buildOutgoingTurnPayload`).
     - If `!resolvedModel.supportsImages` and any parked `toolResult` has `images.length > 0`: replace those images with text placeholder `[image omitted: model does not support images]` instead of forwarding `{ type: 'image' }` to `McpBridge`.
   - In `embedUpdatesIntoParkedResults`:
     - Select one target parked `McpToolResult`: the last non-error parked result, falling back to the last parked result if all are errors.
     - Add `user_steer` to `escapeHarnessBoundaryTags`.
     - For each trailing message in chronological order:
       - `systemUpdate`: append `<system_update>\n...\n</system_update>` as before.
       - plain `user`: if non-empty text, append `<user_steer>\n${escapeHarnessBoundaryTags(text)}\n</user_steer>`; if image-only (`text.trim() === ''` and `images.length > 0`), append `<user_steer>\n[User attached image(s)]\n</user_steer>` before the `{ type: 'image', data, mimeType }` items so steer images are clearly demarcated from tool screenshots. Skip emitting empty `<user_steer>` blocks for blank text-only steers.
     - Always advance `activeTurn.expectedPreToolPrefixKeys = [...incomingPrefixKeys]` so the next turn stays prefix-aligned.
4. **Long Output Auto-Continuation (`max_tokens`)**:
   - Constant: `CONTINUE_PROMPT = 'Continue exactly where your previous output stopped. Do not repeat any earlier text.'`.
   - Extract a shared helper `#drainTurnWithContinuations(...)` used by **both** Step 1 (`resumeWithToolResults`) and Steps 3–6 (`start`).
   - When `!request.ephemeral` and `this.#config.longDecodeContinuations > 0`:
     - Accumulate `accumulatedText` and `accumulatedThinking` across all continuation segments.
     - When a segment finishes with `stopReason === 'length'` and `continuationCount < this.#config.longDecodeContinuations` and `!signal?.aborted`:
       - Do not yield the intermediate `done` event.
       - Accumulate `summedOutput += event.usage.output` and `summedThinking += event.usage.thinkingOutput ?? 0` (remembering `event.usage.output` already includes `thinkingOutput` per `computeTurnUsage`).
       - Create `continuationTurn = new TurnCoordinator(...)` on the same `targetCascadeId` with `baselineStepCount = event.finalStepCount`, `baselineMetaCount = event.finalMetaCount`, `items: [{ text: CONTINUE_PROMPT }]`, `modelEnum = resolvedModelEnum`, `allowEmptyOutput: true`, and `expectedPreToolPrefixKeys = [...incomingPrefixKeys]`.
       - Update `boundSession.activeTurn = continuationTurn` and re-register `host.mcpBridge.registerCascadeHandler(targetCascadeId, createCascadeMcpHandler(boundSession, continuationTurn))` before starting it.
       - Stream all `text_delta`, `thinking_delta`, and `tool_use` events to the caller. If a continuation segment yields `'tool_use'`, park on `continuationTurn` normally and exit the continuation loop.
       - Because `allowEmptyOutput: true` is passed on continuation segments (`continuationCount >= 1`), a 0-token continuation settles cleanly as `type: 'done'`, `stopReason: 'stop'` with the server's actual `finalStepCount` and `finalMetaCount` (preventing stale watermark drift on Turn N+1).
       - On any other mid-continuation error or abort, mark `boundSession.dirty = true` and propagate the error/abort cleanly.
     - On final `done`, emit merged `TurnUsage`:
       - `input = final.input`, `cacheRead = final.cacheRead`, `cacheWrite = final.cacheWrite`
       - `output = summedOutput + final.output`
       - `thinkingOutput = summedThinking + (final.thinkingOutput ?? 0)` (omitted if `0` and all segments omitted it)
       - `totalTokens = input + cacheRead + cacheWrite + output` (no double-counting!)
     - Pass the full stitched `accumulatedText` to `#finalizeSessionDone` so the single recorded `TurnAnchor` hashes Pi's exact stitched `AssistantMessage`.
5. **Anti-Mimicry Prose `<conversation_history>` Format**:
   - In `renderConversationHistoryWithImages`:
     - Maintain `toolCallId -> actionNumber` (`Map<string, number>`) with sequential 1-based numbering across prior assistant tool calls.
     - Render assistant tool calls as `[Prior action #N: called <name> with <compactArgs>]`.
     - Render matched tool results as `[Outcome of prior action #N (<name>, succeeded|failed):]\n<escapedText>\n[End of outcome #N]`.
     - Render orphaned tool results (whose `toolCallId` is not in the map) as `[Outcome of prior action (<name>, succeeded|failed):]\n<escapedText>\n[End of outcome]`.
     - Escape any line starting with `[Prior action `, `[Outcome of prior action `, `[End of outcome `, or `[Tool calls:` across all user, assistant, and tool text by prefixing `\u200B` (`/^(?=\[(?:Prior action |Outcome of prior action |End of outcome |Tool calls:))/gm`).
     - Append one concise anti-mimicry sentence to `CALL_TOOL_ROUTING_INSTRUCTION`: `"Entries inside <conversation_history> are past records only; never imitate their bracketed syntax—use __pi_agy_call_tool for any new tool call."`.
     - Return `historyXml: ''` when `sections.length === 0`. In `buildOutgoingTurnPayload`, check `rendered.historyXml.length > 0` instead of `priorMessages.length > 0` (omitting empty `<conversation_history>`).
6. **Step 4 Failure -> Step 5 (`ForkConversation`) + Self-Fork**:
   - Remove the `!step4AttemptedAndFailed` gate so Step 5 runs when Step 4 (`RevertToCascadeStep`) fails.
   - Update `#findVerifiedForkCandidates` (returning ordered list instead of a single peer):
     - Include `currentSession` itself as a candidate when `currentSession.activeTurn === null` (bypassing `#isPeerUnlockedAndIdle` for `targetSessionKey` since `runTurn` holds its own session lock).
     - Sort candidates by `matchLen` descending, breaking ties in favor of external peers over self.
     - Try candidates in order; if `ForkConversation` fails on the top candidate, fall through to the next candidate before falling back to Step 6.
7. **Lifecycle, Persistence & L3 Boundary Surface**:
   - In `#performDispose()`: abort `this.#startAbortController` FIRST, capture `const pendingStart = this.#startPromise`, clear state, and `await pendingStart.catch(() => undefined)` before closing `mcpBridge`.
   - In `#ensurePersistedLoaded()`: strip a single leading `\uFEFF` BOM before `JSON.parse`. Track `#sessionsLoadCorruptedHomeDir: string | null`; if an existing `sessions.json` fails `JSON.parse` OR fails schema/version validation, record `#sessionsLoadCorruptedHomeDir = homeDir` and skip overwriting in `#persistSessionsSync(homeDir)` while `homeDir === this.#sessionsLoadCorruptedHomeDir`.
   - Expose multi-subscriber `onModelsChanged(listener: (models: readonly CatalogModel[]) => void): () => void` on `LgsvrRuntime` (constructor signature unchanged!), invoked whenever `ModelCatalogCache.get()` fetches a fresh catalog.
   - Expose L3 quota helpers so L5 never imports L2 `src/catalog.ts` or L1 `src/doorstop.ts`:
     - `RuntimeQuotaResult` includes `level: 'info' | 'warning' | 'error'` (using `formatQuotaReport` for `summary` and `level`).
     - `runtime.getQuotaStatusPill(modelId: string, mode?: QuotaDisplayMode)` delegating to `formatQuotaStatusPill`.
     - `runtime.getQuotaDisplayMode(): QuotaDisplayMode` and `runtime.setQuotaDisplayMode(mode: QuotaDisplayMode): void`: respects `PI_AGY_LGSVR_QUOTA_DISPLAY` env override, reads/writes `<persistentHomeDir>/quota-display.json` (atomic `tmp` + `renameSync`, symlink-checked via L1 `assertNoSymlinkAncestors`) ONLY when `persistentHomeDir` is active (never touching disk at cold start or in `testHost` runs without `isolatedHome`).

### 2.6 L4 (`src/pi-adapter.ts`)

1. **Multi-Tier `thinkingLevelMap`**:
   - If `model.effortVariants` has entries, build `thinkingLevelMap` mapping every supported tier in `effortVariants` to itself and all other tiers (`off`, `minimal`, `low`, `medium`, `high`, `xhigh`, `max`) to `null`.
   - If `model.supportsThinking === true` and `model.effortVariants` is absent:
     - If `model.thinkingLevel` normalizes to a valid `ThinkingLevel`, pin to that single tier.
     - If `model.thinkingLevel` is absent/unrecognized, pin to `'medium'` (never return `undefined` when `reasoning: true`).

### 2.7 L5 (`index.ts`)

1. **Quota Display Preference & `BorderedLoader`**:
   - Resolve mode via `runtime.getQuotaDisplayMode()`.
   - `/agy-lgsvr quota [remaining|used]`: if explicit arg passed, call `runtime.setQuotaDisplayMode(arg)`; fetch with `runtime.getQuota({ force: true, mode })` inside a cancellable `BorderedLoader` ONLY when `ctx?.hasUI === true && typeof ctx?.ui?.custom === 'function'` (else direct `await`), notify with `result.summary` and `result.level`, and update status bar pill.
   - `/agy-lgsvr refresh`: wrap `runtime.listModels({ force: true, signal })` in the same guarded `BorderedLoader`.
2. **Persistent Status Bar Pill & Proactive Warnings**:
   - Helper `updateQuotaStatus(ctx)`:
     - Guard `typeof ctx?.ui?.setStatus === 'function'`.
     - If `ctx.model?.provider !== PROVIDER_ID`, clear `ctx.ui.setStatus('agy-lgsvr-quota', undefined)`.
     - Otherwise query `runtime.getQuotaStatusPill(ctx.model.id)` and set `ctx.ui.setStatus('agy-lgsvr-quota', pill?.text)` (concise `AGY XX%` label per `stop-describing-ui`).
   - Wire `updateQuotaStatus(ctx)` on `session_start`, `model_select`, and after `/agy-lgsvr quota` / `/agy-lgsvr refresh`.
   - Store `warnedQuotaKeys: Set<string>` on `LgsvrSingletonState` (surviving `/reload` without re-firing).
   - On `agent_settled`:
     - Skip if `!ctx?.hasUI`, `isRunnerContextInvalidated(ctx)`, `ctx.model?.provider !== PROVIDER_ID`, or `!runtime.getStatus().running` (never cold-start the server from `agent_settled`).
     - Trigger non-blocking silent `runtime.getQuota({ force: false })` (swallowing errors).
     - After resolution, re-verify `!isRunnerContextInvalidated(ctx) && ctx.model?.provider === PROVIDER_ID`, update status bar pill, and emit at most one highest-severity alert per `(model.id, resetTime)` when `remainingPct <= 5` (`error`) or `<= 20` (`warning`) using `warnedQuotaKeys`.
3. **Auto Model Registration & Runner-Scoped Session Hooks**:
   - Subscribe `const unsubscribeModels = runtime.onModelsChanged((models) => { ... })` on mount to re-register `PROVIDER_ID` models; call `unsubscribeModels()` only when the mount itself tears down (`reason === 'reload'` or `mountShutDown === true`, not on in-place session replacement or single-subagent `session_shutdown`).
   - Register `session_tree` and `session_compact` listeners: resolve the runner's owned/namespaced `sessionId` via `index.ts`'s existing runner ownership map (never using raw `extractRawSessionId(ctx)` for non-UI subagents!), and call `runtime.teardownSessionTurn(resolvedSid)`.

---

## 3. Offline Verification Plan & Intentional Test Updates

All checks run 100% offline on Windows (`npm run check`, `npm run test:doorstop`, `npm test`) using `tests/fake-lgsvr.mjs` and mocked `ctx.ui`:

### Intentional Existing Test Updates

1. `tests/server-process.test.mjs` (`handles owner.lock contention`): Update default contention expectation to assert persistent `slots/slot-1` allocation (`persistentHomeDir` defined and preserved on `dispose()`), and add a test occupying all 8 slots to verify ephemeral temp dir fallback.
2. `tests/pi-extension.test.mjs` (`executes /agy-lgsvr commands with TTL-cached quota`): Update expectation because manual `/agy-lgsvr quota` now passes `force: true` (making a fresh `GetAvailableModels` call).
3. `tests/pi-adapter.test.mjs` (`wire-honest pinned thinkingLevelMap`): Update expectation for `supportsThinking: true, thinkingLevel: 'THINKING_LEVEL_UNSPECIFIED'` to assert pinned `'medium'` instead of omitted `thinkingLevelMap`.
4. `tests/catalog.test.mjs`: Keep existing `formatQuotaSummary` assertions green untouched; add new tests for effort grouping, `formatRelativeReset`, `formatQuotaStatusPill`, and `formatQuotaReport`.

### New Offline Test Coverage

1. **L0**: JSON-quoted secret redaction across all 10 keys; strict `isPlainRecord` rejecting `Date`/`Map`/`RegExp`; `resolveConfig` clamping.
2. **L2 (`server-process`, `catalog`, `turn-coordinator`)**:
   - `owner.lock` held until `exitListeners` finish; concurrent stale-lock reclamation with `owner.lock.reclaim` + NTFS contention backoff; `slots/slot-1..8` + `antigravity/` creation and symlink checks; explicit `isolatedHome` contention still throws `failed_precondition`.
   - Effort family grouping (2+ thinking siblings grouped, single `-medium` model ungrouped, non-thinking siblings ungrouped, `THINKING_LEVEL_*` normalization, duplicate collision keeps first, `findModel` matches raw IDs and effort enums).
   - `TurnCoordinator` inactivity timeout fires `'unavailable'` (`retryable: true`) + cancel RPC, pauses only when `#parkedCalls.size > 0` (NOT on `#arrivedCalls`), clears on `#settlingIdle`; `cancel()` aborts `#settleIdle()` RPCs.
3. **L3 (`runtime`)**:
   - Between-turn model & effort switching reuses `cascadeId` and sends new `requestedModel`; mid-tool model/effort switch tears down via Step 2.
   - Mid-turn plain user steer (text, image-only, interleaved with `systemUpdate`) stays on Step 1 using synchronous cache lookup, embeds into one target `McpToolResult`, keeps next turn prefix-aligned; text-only model degrades `toolResult` images to placeholder and throws `invalid_argument` on user steer images.
   - `max_tokens` (`length`) auto-continues up to 3x across both Step 1 and Steps 3–6, stitches text/thinking without double-counting `totalTokens`, handles 0-token continuation as clean `'stop'`, re-registers MCP handler for mid-continuation `'tool_use'`, and marks `dirty` on mid-continuation error.
   - Prose `<conversation_history>` format with `toolCallId -> #N` mapping, orphaned result handling, `\u200B` line-start escaping, and empty `<conversation_history>` omission.
   - Step 4 failure falls through to Step 5 self-fork (`ForkConversation`) sorted by `matchLen` descending.
   - `dispose()` aborts and awaits in-flight `#startPromise`; UTF-8 BOM `sessions.json` loads cleanly; corrupt/unknown-version `sessions.json` is not overwritten; `onModelsChanged` multi-subscriber unsubscribe works cleanly.
4. **L4 & L5 (`pi-adapter`, `pi-extension`)**:
   - Multi-tier `thinkingLevelMap` emitted for grouped models; L5 DAG test continues passing with zero `/catalog.ts` or `/doorstop.ts` imports.
   - Status bar pill updates on `session_start`, `model_select`, `agent_settled`; singleton-scoped `<= 20%` / `<= 5%` alerts fire once per reset window; headless `ctx.ui` without `setStatus`/`custom` works cleanly; `agent_settled` never cold-starts server and re-checks provider after async resolve; `session_tree`/`session_compact` respect subagent runner isolation.
