# Fork-Only Recovery & Native `no-fork-notice` Doorstop Mod Specification

## 1. Goal & Core Principle

Eliminate in-place trajectory rollback (`RevertToCascadeStep`) across the entire `pi-agy-lgsvr` codebase and unify persistent session recovery into a single monotonic, append-only / fork-only state machine:

> **Invariant**: Server-side cascades are strictly **append-only** and **fork-only**. No code path ever mutates or truncates an existing cascade in place.

Every persistent turn resolves through at most four monotonic stages:

```
Adopt (owned branch tip) → Continue (current tip, incl. dirty-zero-trailing fast path) → Fork (verified candidate + fail-closed calibration) → Replay (StartCascade)
```

In addition, suppress `language_server.exe`'s automatic `<fork_notice>` system-message injection natively via a new 1-byte required doorstop mod (`no-fork-notice`, mod #22), so `ForkConversation` produces an exact 1:1 trajectory copy (`forkedStepCount === anchor.stepCount`) with zero extra prompt tokens and bit-identical prompt prefixes for upstream Prompt Cache hits.

---

## 2. Live PoC Evidence (`vendor/lgsvr/language_server.exe`, `gemini-3-flash`)

Measured against an isolated temporary `language_server.exe` (~18.6k-token prefix):

1. **Prompt Cache equivalence (Fork vs. Revert)**:
   - `T2 Continue`: `cacheRead = 16,478` (86.4%), TTFT `3,067 ms`
   - `T3 Fork`: `cacheRead = 16,518` (84.2%), TTFT `3,122 ms`, `ForkConversation` RPC `26 ms`
   - `T3 Revert`: `cacheRead = 16,519` (85.7%), TTFT `3,084 ms`, `RevertToCascadeStep` RPC `2 ms`
   - 3 consecutive chained Forks (`T4 #1–#3`): `cacheRead` stayed `16,580 → 16,623 → 18,746` (88.3%).
2. **Native `<fork_notice>` suppression verified**:
   - Without suppression, every `ForkConversation` (both normal `DONE` and interrupted/canceled steps) calls `google3/third_party/jetski/cortex/cortex.(*CascadeManager).appendForkNotice`, appending a `CORTEX_STEP_TYPE_SYSTEM_MESSAGE` (`DONE`, `eventType: "fork_notice"`, ~300–350 tokens).
   - `appendForkNotice` is a void function (`leave; ret`, zero return registers). Patching offset `0` (`49 3b 66 10 0f 86 2b 01 00 00`) with `c3` (`ret`) — identical in pattern to `no-restart-notice.json` — verified live: `[OK] no-fork-notice (1 patch applied)`, `origStepCount === forkedStepCount === 2`, zero `SYSTEM_MESSAGE` appended, and full context recall on subsequent turns. Because `pi-agy-lgsvr` runs an isolated `language_server.exe` with `no-builtin-tools`, IDE side-questions, built-in subagents, and IDE artifacts do not execute on this daemon.
3. **Disk growth & GC reclaim (100 consecutive Forks on a 19k-token cascade)**:
   - 100 Forks: `3,191 ms` (`31.9 ms/fork`), `conversations/` grew by `+136.5 MB` (`~1.37 MB/fork`).
   - 100 `DeleteCascadeTrajectory` calls: `1,499 ms` (`15.0 ms/del`), `conversations/` and `brain/` 100% reclaimed back to baseline. This confirms why failed-tail cascades with no unique valid anchors must be deleted immediately rather than archived.

---

## 3. Axiomatic Design Matrix (FR → DP, Lower-Triangular)

| Functional Requirement (FR) | Design Parameter (DP) | Layer(s) |
|---|---|---|
| **FR1**: Suppress `<fork_notice>` natively on all forks so prompt prefix & step counts stay invariant | **DP1**: Add required doorstop mod #22 `lgsvr-mods/no-fork-notice.json` (`appendForkNotice` offset 0 → `c3`), register in `REQUIRED_MOD_NAMES` (22 mods) and C11/TS preflight & pin tests | Doorstop + L0 (`types.ts`) + L1 (`doorstop.ts`) |
| **FR2**: Remove all in-place rollback RPCs, types, runtime paths, and test fakes | **DP2**: Delete `RevertToCascadeStep` from `ConnectClient`, `types.ts`, `runtime.ts` (`tryInPlaceRevert`, `revertFallback`, `#hasStrictlyLongerOwnedBranchCandidate`), `tests/fake-lgsvr.mjs`, tests, and docs | L0 + L1 (`connect-client.ts`) + L3 (`runtime.ts`) |
| **FR3**: Avoid unnecessary Forks when pre-marked `dirty` cascades have zero trailing server steps without regressing longest-prefix branch forks | **DP3**: Fold `dirty`-zero-trailing probe (`fetchTrajectoryStepsFrom`) into Step 3 (`Continue`) gated on `isUserOnlyTail` and post-`await` epoch/host/disposed checks; clear stale `dirty` during `#computeTrajectoryVerification` when `serverSteps.length === latestValidAnchor.stepCount` | L3 (`runtime.ts`) |
| **FR4**: Guarantee exact post-fork `stepCount` alignment with zero cascade leaks | **DP4**: Ensure session capacity before entering the Step 4 Fork loop; make post-fork `fetchTrajectoryStepsFrom` calibration fail-closed, deleting `createdCascadeId` (with `.catch(reportDeleteFailure)`) on any non-commit error and tracking `orphanedResetCascadeId` on cancel/epoch change | L3 (`runtime.ts`) |
| **FR5**: Prevent unbounded disk/branch buildup on repeated failed retries without losing unique anchors or cross-toolset branches | **DP5**: Tighten `#retireSupersededSession` to archive `currentSession` only when it is verified, has anchors, and is not covered by `nextSession` (same `toolsetDigest` + every anchor in `currentSession` matched in `nextSession` via `areStringArraysEqual`); otherwise delete immediately and prune `#verifiedPersistedCascades` | L3 (`runtime.ts`) |

---

## 4. Detailed Design

### 4.1 Doorstop Mod #22: `no-fork-notice`

- **File**: `lgsvr-mods/no-fork-notice.json`:
  ```json
  {
    "name": "no-fork-notice",
    "enabled": true,
    "symbol": "google3/third_party/jetski/cortex/cortex.(*CascadeManager).appendForkNotice",
    "match_mode": "offset",
    "offset": 0,
    "expected": "49 3b 66 10 0f 86 2b 01 00 00",
    "patch": "c3"
  }
  ```
- **Registry & Preflight**:
  - Add `'no-fork-notice'` to `REQUIRED_MOD_NAMES` in `src/types.ts` in lexicographical order (between `'no-dynamic-reminders'` and `'no-lazy-mcp'`; total **22** required mods).
  - Update mod-count references (`21` → `22`) and `no-fork-notice` assertions in `src/doorstop.ts` (lines 561, 624, 736), `src/server-process.ts`, `doorstop/scripts/test.mjs`, `doorstop/tests/test_doorstop.c`, `tests/types.test.mjs`, `tests/doorstop.test.mjs`, `tests/server-process.test.mjs`, `tests/pin-lgsvr.test.mjs`, `README.md`, and `AGENTS.md`.
- **Local Staging & Daemon Auto-Restart**:
  - `vendor/` is gitignored and absent on CI runners (CI verifies 22 mods via synthetic PEs in `tests/pin-lgsvr.test.mjs` and `npm pack` checks). On local Windows hosts with an existing `vendor/lgsvr/`, run `npm run pin:lgsvr` after adding `lgsvr-mods/no-fork-notice.json` so `vendor/lgsvr/lgsvr-mods/no-fork-notice.json` is staged.
  - Because `src/daemon.ts` hashes all deployed `lgsvr-mods/*.json` files into `buildHash`, staging `no-fork-notice.json` automatically drains and restarts any stale daemon.

### 4.2 Monotonic Recovery State Machine (`src/runtime.ts`)

For persistent sessions (`isPersistent && sessionKey !== undefined`), `runTurn` resolves the target cascade in strict order:

1. **Step 3a — Adopt (Zero-Copy Owned Branch Tip)**:
   - Keeps existing selection: owned archived branches (`ownerSessionId === sessionKey`, matching `toolsetDigest`) whose tip anchor strictly beats `currentSession`'s best match, sorting clean branches ahead of dirty branches (dirty owned tips remain eligible and subsequently flow into Step 3's dirty-zero-trailing probe or Step 4 Fork + GC).
   - Retire `currentSession` via `#retireSupersededSession(currentSession, sessionKey, adoptedSnapshot)`.

2. **Step 3 — Continue (Current Tip + Dirty-Zero-Trailing Fast Path)**:
   - Preconditions: `targetCascadeId === null`, `isPersistent`, `currentSession !== undefined`, `currentSession.verified`, `currentSession.cascadeId.length > 0`, `currentSession.toolsetDigest === nextDigest`, `currentSession.turnAnchors.length > 0`.
   - Let `latestAnchor = currentSession.turnAnchors[currentSession.turnAnchors.length - 1]!`.
   - Require **both**:
     1. `isStrictPrefix(latestAnchor.prefixKeys, incomingPrefixKeys)`, AND
     2. `isUserOnlyTail(request.messages, latestAnchor.prefixKeys.length - 1)` — retained because valid `TurnAnchor`s never end on a `user` message; a user-only tail guarantees no owned branch or peer can hold a strictly longer matching anchor, cleanly decoupling Step 3 from Step 4 and making deletion of `#hasStrictlyLongerOwnedBranchCandidate()` safe.
   - Branch on `currentSession.lastStepCount` and `currentSession.dirty`:
     - **Out-of-invariant (`currentSession.lastStepCount < latestAnchor.stepCount`)**: skip Step 3 and fall through to Step 4 (`Fork`).
     - **Clean fast path (`!currentSession.dirty && currentSession.lastStepCount === latestAnchor.stepCount`)**: build `deltaMessages = request.messages.slice(latestAnchor.prefixKeys.length - 1)` via `buildOutgoingTurnPayload` and continue directly on `currentSession.cascadeId` (0 extra RPCs).
     - **Dirty / extra-step fast path (`currentSession.dirty || currentSession.lastStepCount > latestAnchor.stepCount`)**:
       - Call `trailingSteps = await fetchTrajectoryStepsFrom(host.client, currentSession.cascadeId, latestAnchor.stepCount, { signal: request.signal })`.
       - On `request.signal?.aborted` or `LgsvrError('canceled')`, rethrow `canceled`.
       - Immediately after `await`, check `if (this.#disposed || !isEpochCurrent() || this.#hostGeneration !== runHostGeneration)`: if true, do **not** mutate `currentSession` and leave `targetCascadeId = null`.
       - If `trailingSteps.length === 0`: clear `currentSession.dirty = false`, set `currentSession.lastStepCount = latestAnchor.stepCount`, `currentSession.lastMetaCount = latestAnchor.metaCount`, persist via `saveResidentIfCurrent(currentSession)`, and continue on `currentSession.cascadeId` (0 Fork).
       - If `trailingSteps.length > 0` or `fetchTrajectoryStepsFrom` throws a non-abort error (reported via `reportRecoveryFailure`): leave `targetCascadeId = null` so control falls through cleanly to Step 4 (`Fork`).
   - **Cold-reload verification alignment (`#computeTrajectoryVerification`)**:
     - Update `working.dirty = serverSteps.length > latestValidAnchor.stepCount` (replacing `working.dirty || ...`) so a session reloaded from disk with `dirty: true` whose server trajectory actually has zero trailing steps is marked clean during verification without triggering a redundant Step 3 probe.

3. **Step 4 — Fork (Unified Branch, Error-Retry, Interrupt, and Peer Fork)**:
   - Run when `targetCascadeId === null && isPersistent && isEpochCurrent() && !this.#disposed && this.#hostGeneration === runHostGeneration`.
   - Call `#findVerifiedForkCandidates(host, sessionKey!, incomingPrefixKeys, nextDigest, runHostGeneration, request.signal, turnResetEpoch)` (unchanged candidate discovery & ranking across self, owned branches, and peers).
   - If `forkCandidates.length > 0` and `!this.#sessions.has(sessionKey!)`, call `await this.#ensureSessionCapacity(sessionKey!)` **before** entering the candidate loop (re-checking `isEpochCurrent()`, `!this.#disposed`, `this.#hostGeneration === runHostGeneration`, and `request.signal?.aborted` after `await`). This fails fast on `resource_exhausted` instead of forking and leaking a cascade per candidate.
   - Inside `tryForkFromVerifiedCandidate(candidate)`:
     - Track `let createdCascadeId: string | null = null`.
     - Helper `cleanupCreatedCascade()`: if `createdCascadeId !== null`, call `void host.client.deleteCascadeTrajectory({ cascadeId: createdCascadeId }).catch(reportDeleteFailure)` and reset `createdCascadeId = null`.
     - Call `forkRes = await host.client.forkConversation({ sourceCascadeId, forkAtStepIndex: candidate.anchor.stepCount - 1 }, { signal: request.signal })`.
     - Validate non-empty `forkRes.newCascadeId`, then set `createdCascadeId = forkRes.newCascadeId`.
     - **Fail-closed post-fork calibration**:
       - Call `extraForkSteps = await fetchTrajectoryStepsFrom(host.client, createdCascadeId, candidate.anchor.stepCount, { signal: request.signal })`.
       - If aborted/canceled: assign `orphanedResetCascadeId = createdCascadeId`, clear `createdCascadeId = null`, and rethrow `canceled`.
       - If `fetchTrajectoryStepsFrom` throws a non-abort error: call `cleanupCreatedCascade()`, call `reportRecoveryFailure`, and return `false`.
       - If `extraForkSteps.length === 0` (standard with `no-fork-notice` mod #22): `forkedStepCount = candidate.anchor.stepCount`.
       - If `extraForkSteps.length > 0`:
         - Verify every extra step satisfies `step.type === 'CORTEX_STEP_TYPE_SYSTEM_MESSAGE' && step.status === 'CORTEX_STEP_STATUS_DONE'`.
         - If all match (defensive guard for non-`fork_notice` server system messages or opt-in test fakes): set `forkedStepCount = candidate.anchor.stepCount + extraForkSteps.length` and update `copiedAnchors[copiedAnchors.length - 1]!.stepCount = forkedStepCount`.
         - Otherwise (unexpected step type/status): fail-closed — call `cleanupCreatedCascade()`, call `reportRecoveryFailure`, and return `false`.
     - Post-calibration guard: if `!isEpochCurrent() || this.#disposed || this.#hostGeneration !== runHostGeneration`: assign `orphanedResetCascadeId = createdCascadeId`, clear `createdCascadeId = null`, and return `false`.
     - Construct `forkedSession`, retire `currentSession` via `#retireSupersededSession(currentSession, sessionKey!, forkedSession)`, commit `forkedSession` to `#sessions`, clear `createdCascadeId = null`, persist via `#syncResidentToPersistedAndSave(forkedSession)`, and if `supersededCascadeId !== null && !this.#isCascadeTrackedLocally(supersededCascadeId)`, delete asynchronously with `.catch(reportDeleteFailure)`.
     - In `catch (err)`: if aborted/canceled, assign `orphanedResetCascadeId = createdCascadeId` (if non-null) and rethrow `canceled`; otherwise call `cleanupCreatedCascade()`, call `reportRecoveryFailure`, and return `false`.

4. **Step 5 — Replay (`StartCascade`)**:
   - Unchanged fallback when no candidate exists or all Fork candidates fail.
   - Retire `currentSession` via `#retireSupersededSession(currentSession, sessionKey, freshSession)` (since `freshSession.turnAnchors.length === 0`, a verified `currentSession` with anchors is still archived as before).

### 4.3 Failed-Tail GC vs. Branch Archiving (`#retireSupersededSession`)

Replace `#retireSupersededSession(currentSession, sessionKey, newCascadeId)` with `#retireSupersededSession(currentSession, sessionKey, nextSession)`:

- Return `null` if `currentSession === undefined || currentSession.cascadeId.length === 0 || currentSession.cascadeId === nextSession.cascadeId`.
- Determine whether `currentSession` should be **deleted immediately (not archived)**:
  - If `!currentSession.verified || currentSession.turnAnchors.length === 0`, OR
  - `coveredByNext` is `true`, where `coveredByNext` requires:
    1. `currentSession.toolsetDigest === nextSession.toolsetDigest`, AND
    2. Every anchor `ca` in `currentSession.turnAnchors` has an anchor `na` in `nextSession.turnAnchors` with `areStringArraysEqual(ca.prefixKeys, na.prefixKeys)` (reusing the existing `areStringArraysEqual` helper at `src/runtime.ts:460`).
  - When deleting instead of archiving: also remove `verifiedCascadeKey(sessionKey, currentSession.cascadeId)` from `this.#verifiedPersistedCascades` so stale verification keys do not accumulate across retries, and return `currentSession.cascadeId`.
- Otherwise (rewind Fork to an earlier anchor, sibling branch switch, toolset change, or root-jump Replay where `nextSession.turnAnchors.length === 0`): **archive** via `#archiveSessionToBranch(currentSession, sessionKey)` and return `null`.

### 4.4 Clean Deletion & Test Update List (Zero Legacy / Compat Shims)

- **`src/types.ts`**: Remove `RevertToCascadeStepRequest` and `RevertToCascadeStepResponse`; update `12` → `11` RPC count comment; add `'no-fork-notice'` to `REQUIRED_MOD_NAMES` (22 mods).
- **`src/connect-client.ts`**: Remove `revertToCascadeStep()` method and `RevertToCascadeStep*` imports; update `12` → `11` RPC count comment.
- **`src/doorstop.ts`**: Update `21` → `22` mod-count docstrings (lines 561, 624, 736).
- **`src/server-process.ts`**: Update `21` → `22` mod-count comment.
- **`src/runtime.ts`**: Remove `tryInPlaceRevert()`, `revertFallback`, `#hasStrictlyLongerOwnedBranchCandidate()`, and all `RevertToCascadeStep` references/comments; keep `isUserOnlyTail()`.
- **`tests/fake-lgsvr.mjs`**: Remove `/RevertToCascadeStep` route handler, `failRevert` option, and `setFailRevert()` setter. Add `appendForkNotice` option (default `false` to match `no-fork-notice` mod #22; opt-in `true` for defensive `SYSTEM_MESSAGE (DONE)` calibration tests).
- **Tests**:
  - `tests/connect-client.test.mjs`: Remove `revertToCascadeStep` test case.
  - `tests/catalog.test.mjs`: Remove `client1.revertToCascadeStep(...)` wire-contract calls and Revert assertions (lines 812, 874–935).
  - `tests/runtime.test.mjs`:
    - Update former Step 4 Revert tests to assert Fork-only recovery and dirty-zero-trailing Continue (0 Fork).
    - Update existing `CANCELED`-anchor fork and mid-turn tool-batch fork assertions (lines 5894–6001, 6339–6367) for `appendForkNotice: false` default (`lastStepCount` exact, no `+1` extra step), plus add opt-in `appendForkNotice: true` test covering defensive `SYSTEM_MESSAGE (DONE)` calibration.
    - Add tests for: (a) fail-closed post-fork calibration on query error and on unexpected non-`DONE`/`SYSTEM_MESSAGE` extra step (both delete `newCascadeId` and fall back), (b) failed-tail retry GC deleting superseded failed cascades without archiving while preserving `/tree` non-tip rewind archival and cross-toolset archival, (c) non-user-only tail falling through Step 3 to Step 4 longest-prefix Fork, and (d) `#ensureSessionCapacity` failing fast before `forkConversation` with zero leaked cascades.
  - `tests/doorstop.test.mjs`, `tests/types.test.mjs`, `tests/server-process.test.mjs`, `tests/pin-lgsvr.test.mjs`, `doorstop/scripts/test.mjs`, `doorstop/tests/test_doorstop.c`: Update to 22 required mods including `no-fork-notice`.
- **Docs**: Sync `AGENTS.md` and `README.md`.

---

## 5. Intentionally Skipped (Ponytail `full` Minimalism)

- No config flag to re-enable `RevertToCascadeStep` or toggle `no-fork-notice`.
- No separate background SQLite `VACUUM` / WAL checkpoint scheduler (SQLite WAL reclaims naturally on checkpoint/restart; `conversations/*.pb` is 100% reclaimed by `DeleteCascadeTrajectory`).
- No new persisted fields in `sessions.json` (failed-tail coverage is computed purely from existing `turnAnchors[].prefixKeys` + `toolsetDigest`).
- `shortcut`: Defensive handling of trailing `CORTEX_STEP_TYPE_SYSTEM_MESSAGE (DONE)` on fork calibration is kept (~10 lines) so an unexpected non-`fork_notice` server system step still aligns safely instead of spuriously failing; remove if upstream ever eliminates all post-fork system steps permanently.

---

## 6. Verification Plan

1. `npm run check` (TypeScript 7 zero errors).
2. `npm run test:doorstop` (C11 unit tests + all 22 curated mods schema/hex validation + `dbghelp.dll` build).
3. `npm run pin:lgsvr` + `node scripts/pin-lgsvr.mjs --check` locally on Windows to stage and verify all 22 mods against `vendor/lgsvr/language_server.exe` Go pclntab & bytecode patterns.
4. `npm test` (all offline unit & integration suites pass, including Fork-only, dirty-zero-trailing, fail-closed calibration, failed-tail GC, and 22-mod doorstop/pin tests).
5. Full GitHub Actions CI green across all 3 jobs (Linux Node 22.19.0, Linux Node 24, Windows Node 22.19.0 + MinGW-w64).
