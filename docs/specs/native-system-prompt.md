# Native System Prompt Channel (`appendPromptSections`) Specification

## 0. Scope & Native Evidence

`pi-agy-lgsvr` currently injects Pi's `systemPrompt` and `CALL_TOOL_ROUTING_INSTRUCTION` into the opening user message (`items[0].text`) wrapped in `<system_instructions>...</system_instructions>` on Step 6 (`StartCascade`). This specification moves system prompt delivery to `language_server.exe`'s native LLM system prompt channel — matching `pi-agy-mod` (`agy.exe` ACP `_meta.antigravity.systemPrompt.append`) — without adding any new RPC or doorstop mod.

### Native Binary Verification (`agy.exe` & `language_server.exe`)

1. **`agy.exe` reference path (`pi-agy-mod`)**:
   - `server.extractAntigravitySystemPrompt` extracts `_meta.antigravity.systemPrompt.append`.
   - `server.mcpAndProjectConfig` constructs `PromptSection{ Title: "acp_system_prompt", Content: append }` and sets `CascadeConfig.planner_config.prompt_section_customization_config.append_prompt_sections` (protobuf field 3 of `exa.cortex_pb.PromptSectionCustomizationConfig`).
2. **`language_server.exe` RPC & config merge**:
   - Existing unary RPC `exa.language_server_pb.LanguageServerService/SendUserCascadeMessage` carries `cascade_config` (`exa.cortex_pb.CascadeConfig`, field 5).
   - `(*Backend).SendUserCascadeMessage` calls `(*CascadeManager).ResolveRequestAgentConfig`, which resolves the base agent config and unconditionally merges `req.CascadeConfig` onto it via `config.MergeConfigsDedup`.
   - **`CustomAgentSpec` is intentionally NOT used**: `ResolveRequestAgentConfig` rejects non-builtin `CustomAgentSpec` on `StartCascadeRequest` (field 11) and `SendUserCascadeMessageRequest` (field 19) with `"CustomAgentSpec is only allowed to specify builtin_agent unless specified by or forwarded to an SDK executable"`. `req.CascadeConfig` has no such restriction.
3. **Compatibility with `lgsvr-mods/no-default-prompt.json` & template safety**:
   - `no-default-prompt.json` patches `providers.ResolvePromptSections` (invoked only by `(*DeclarativeConfigLoader).Load`) to return `nil`, clearing built-in default sections.
   - `(*PromptBuilder).Build` still calls `(*PromptBuilder).applyPromptSectionCustomizations` when the base section slice is empty.
   - `append_prompt_sections` appends unconditionally (unlike `add_prompt_sections` and `replace_prompt_sections`, which error when target sections are absent). `core.RenderSystemPrompt` joins section `Content` strings with `'\n'` into the LLM `system` prompt without wrapping `Title`.
   - `(*PromptBuilder).resolveInlineTemplates` only executes Go `text/template` parsing when `metadata.source_type == 3` and `templated_content` is non-empty. A `PromptSection` setting only `title` and `content` (with no `metadata` and no `templated_content`) bypasses template parsing completely, so literal `{{...}}` / `${{ ... }}` in Pi's `systemPrompt` is emitted verbatim.
4. **Per-turn dynamic resolution**:
   - `ResolveRequestAgentConfig` and `PromptBuilder.Build` execute on every `SendUserCascadeMessage` invocation. Omitting `promptSectionCustomizationConfig` on follow-up turns drops the system prompt and invalidates prompt-cache prefixes. Therefore, every `SendUserCascadeMessage` call in a cascade (Steps 3, 4, 5, 6, and `max_tokens` auto-continuation) must carry the identical `appendPromptSections` entry.

### Intentionally Skipped / Deferred

- **No new RPC, no `customAgentSpec`, no new doorstop mod**: Existing `SendUserCascadeMessage.cascadeConfig` already exposes the exact native channel.
- **No mid-cascade `systemPrompt` hot-swap**: `prefixKeys[0]` continues hashing the composed native system prompt so a system prompt change starts a fresh cascade (`StartCascade`) rather than mutating system instructions mid-trajectory (`shortcut: keep prefixKeys[0] systemPrompt hash so mid-session systemPrompt changes start a fresh cascade, upgrade only if upstream supports mid-trajectory system prompt mutation without invalidating prior turn semantics`).

---

## 1. Mandatory Repo Invariants & DAG Compliance

All changes preserve `AGENTS.md` locked invariants:

1. **Strict L0–L5 Lower-Triangular DAG**:
   - **L0 (`src/types.ts`)**: Zero internal or external imports.
   - **L1 (`src/connect-client.ts`, `src/doorstop.ts`, `src/mcp-bridge.ts`)**: Unchanged (`connect-client.ts` already passes `SendUserCascadeMessageRequest` verbatim).
   - **L2 (`src/turn-coordinator.ts`)**: Depends only on L0, L1, and Node built-ins.
   - **L3 (`src/runtime.ts`)**: Depends only on L0–L2 and Node built-ins (zero `@earendil-works/*` imports).
   - **L4 (`src/pi-adapter.ts`) & L5 (`index.ts`)**: Zero code changes (`pi-adapter.ts` already forwards `systemPrompt` into `RuntimeTurnRequest.systemPrompt`).
2. **TypeScript 7 Strictness & Zero New Dependencies**: `erasableSyntaxOnly`, `verbatimModuleSyntax`, `strict`, `noUncheckedIndexedAccess`, `noImplicitOverride`, `noFallthroughCasesInSwitch`, `noUnusedLocals`, `noUnusedParameters`; zero new npm dependencies; zero legacy/compat shims.
3. **100% Offline Verification**: `npm run check`, `npm run test:doorstop`, and `npm test` run offline against local fakes without real credentials or touching `~/.cache/antigravity-lgsvr`.

---

## 2. Axiomatic Design Matrix (FR -> DP)

| Functional Requirement (FR) | Design Parameter (DP) | Layer / File | Depends On |
|---|---|---|---|
| FR1: Type native system prompt customization on `SendUserCascadeMessageRequest` | DP1: Add `CascadePromptSection`, `PromptSectionCustomizationConfig`, and optional `promptSectionCustomizationConfig?: PromptSectionCustomizationConfig` on `SendUserCascadeMessageRequest['cascadeConfig']['plannerConfig']` | L0 `src/types.ts` | — |
| FR2: Attach `appendPromptSections` in `SendUserCascadeMessage` when supplied | DP2: Add optional `systemPrompt?: string` to `StartTurnParams`; when `params.systemPrompt !== undefined && params.systemPrompt.trim().length > 0`, include `promptSectionCustomizationConfig: { appendPromptSections: [{ title: 'acp_system_prompt', content: params.systemPrompt }] }` in `SendUserCascadeMessageRequest.cascadeConfig.plannerConfig` | L2 `src/turn-coordinator.ts` | DP1 |
| FR3: Compose native system prompt, stop injecting `<system_instructions>` into user messages, domain-separate `prefixKeys[0]`, and pass on every `SendUserCascadeMessage` turn | DP3: Add `composeNativeSystemPrompt(systemPrompt)` (verbatim trimmed `systemPrompt` + `CALL_TOOL_ROUTING_INSTRUCTION`, unescaped); hash `{ promptChannel: 'append_prompt_sections', systemPrompt: composeNativeSystemPrompt(params.systemPrompt) }` in `computePrefixKeys` `entry0` (preventing pre-upgrade `sessions.json` duplication and aligning whitespace semantics); remove `includeSystemInstructions` / `systemPrompt` from `buildOutgoingTurnPayload` and remove `system_instructions` from `BOUNDARY_TAG_RE`; thread `nativeSystemPrompt` into `initialTurn.start(...)` (Steps 3–6) and `#drainTurnWithContinuations(...)` (Step 1 & Steps 3–6 `max_tokens` continuations) | L3 `src/runtime.ts` | DP1, DP2 |
| FR4: Offline test coverage & doc sync | DP4: Update existing tests asserting `<system_instructions>` or `escapeHarnessBoundaryTags('</system_instructions>...')`, add unit/integration tests covering Steps 3/4/5/6, `max_tokens` continuations (including after Step 1 parked-tool resume), empty `systemPrompt`, unescaped boundary tags & `{{...}}` in `systemPrompt`, legacy `sessions.json` Step 6 fallback, and `systemPrompt`-change Step 6 fallback; update `AGENTS.md` L3 framing summary | `tests/*`, `AGENTS.md` | DP1–DP3 |

The matrix is strictly lower-triangular (`L0 -> L2 -> L3`).

---

## 3. Detailed Design

### 3.1 L0 Wire DTOs (`src/types.ts`)

Add minimal protobuf-JSON DTOs matching `exa.cortex_pb.PromptSection` and `exa.cortex_pb.PromptSectionCustomizationConfig`:

```ts
export interface CascadePromptSection {
  title: string;
  content: string;
}

export interface PromptSectionCustomizationConfig {
  appendPromptSections: CascadePromptSection[];
}
```

Extend `SendUserCascadeMessageRequest.cascadeConfig.plannerConfig`:

```ts
export interface SendUserCascadeMessageRequest {
  cascadeId: string;
  items: Array<{ text: string }>;
  media?: CascadeMediaItem[];
  cascadeConfig: {
    plannerConfig: {
      requestedModel: {
        model: string;
      };
      promptSectionCustomizationConfig?: PromptSectionCustomizationConfig;
    };
  };
  blocking: false;
}
```

### 3.2 L2 Turn Coordinator (`src/turn-coordinator.ts`)

1. Define `const NATIVE_SYSTEM_PROMPT_SECTION_TITLE = 'acp_system_prompt';`.
2. Extend `StartTurnParams`:
   ```ts
   export interface StartTurnParams {
     items: Array<{ text: string }>;
     media?: CascadeMediaItem[];
     modelEnum: string;
     systemPrompt?: string;
     signal?: AbortSignal;
   }
   ```
3. In `TurnCoordinator.start(params)`:
   - When `params.systemPrompt !== undefined && params.systemPrompt.trim().length > 0`, include:
     ```ts
     promptSectionCustomizationConfig: {
       appendPromptSections: [
         {
           title: NATIVE_SYSTEM_PROMPT_SECTION_TITLE,
           content: params.systemPrompt,
         },
       ],
     },
     ```
     inside `cascadeConfig.plannerConfig`.
   - When `params.systemPrompt` is `undefined`, `''`, or whitespace-only, omit `promptSectionCustomizationConfig` from `plannerConfig`.

### 3.3 L3 Runtime (`src/runtime.ts`)

1. **System prompt composition**:
   ```ts
   function composeNativeSystemPrompt(systemPrompt: string): string {
     const trimmed = systemPrompt.trim();
     return trimmed.length > 0
       ? `${trimmed}\n\n${CALL_TOOL_ROUTING_INSTRUCTION}`
       : CALL_TOOL_ROUTING_INSTRUCTION;
   }
   ```
   - `systemPrompt` is NOT passed through `escapeHarnessBoundaryTags` because it travels in the native system prompt channel rather than an XML-framed user message (matching `pi-agy-mod/src/history.ts` `bridgeSystemPrompt`).
   - Because `CALL_TOOL_ROUTING_INSTRUCTION` is always non-empty, `composeNativeSystemPrompt(...)` always returns a non-empty string.
2. **Remove `<system_instructions>` user-message framing**:
   - Remove `includeSystemInstructions` and `systemPrompt` parameters from `buildOutgoingTurnPayload` and delete the `<system_instructions>` chunk emission.
   - Narrow `BOUNDARY_TAG_RE` (`src/runtime.ts:124`) to the 4 remaining harness boundary tags (`conversation_history|system_update|harness_tool_update|user_steer`) and update the JSDoc comment on exported `escapeHarnessBoundaryTags` accordingly.
3. **Every `SendUserCascadeMessage` carries `nativeSystemPrompt`**:
   - Compute `const nativeSystemPrompt = composeNativeSystemPrompt(request.systemPrompt);` once in `runTurn()` before Step 1.
   - Pass `systemPrompt: nativeSystemPrompt` to `initialTurn.start({ ... })` (used by Steps 3, 4, 5, 6, ephemeral turns, and post-migration turns).
   - Add `nativeSystemPrompt: string` to `#drainTurnWithContinuations(params)` and pass `systemPrompt: nativeSystemPrompt` to `continuationTurn.start({ ... })`.
   - Supply `nativeSystemPrompt` at **both** `#drainTurnWithContinuations` call sites:
     - Step 1 parked-tool resumption (`expectedTurn.resumeWithToolResults(...)`), so any subsequent `max_tokens` auto-continuation turn preserves the native system prompt.
     - Steps 3–6 turn execution (`initialTurn.start(...)`).
4. **Domain-separated `prefixKeys[0]` for upgrade safety & whitespace consistency**:
   - In `computePrefixKeys`, compute `entry0` as:
     ```ts
     const entry0 = sha256Hex(
       stableCanonicalJson({
         promptChannel: 'append_prompt_sections',
         systemPrompt: composeNativeSystemPrompt(params.systemPrompt),
       }),
     );
     ```
   - Keeps `PersistedSessionsFile.version: 1` unchanged.
   - Any pre-upgrade persisted `sessions.json` anchor (local or cross-slot) whose `prefixKeys[0]` used the legacy `{ systemPrompt }` hash (and whose server-side Step 0 already embedded `<system_instructions>` in `items[0].text`) cleanly misses Steps 3/4/5 and falls through to Step 6 (`StartCascade`) once, preventing system prompt duplication.
   - Leading/trailing whitespace changes in `request.systemPrompt` produce the same `composeNativeSystemPrompt(...)` wire content and the same `entry0`, avoiding spurious Step 6 resets.
   - Changing `systemPrompt` content between turns still fails Step 1/3/4/5 prefix matching and falls through to Step 6 (`StartCascade`) with the new `nativeSystemPrompt`.

### 3.4 Documentation Sync

- Update `AGENTS.md` L3 (`src/runtime.ts`) summary: remove `<system_instructions>` from Cascade XML framing and note native `promptSectionCustomizationConfig.appendPromptSections` system prompt delivery.

---

## 4. Verification Plan

1. **Type check & doorstop**: `npm run check` (`tsc --noEmit`) and `npm run test:doorstop`.
2. **Unit & integration tests (`npm test`)**:
   - `tests/turn-coordinator.test.mjs`:
     - Omits `promptSectionCustomizationConfig` when `StartTurnParams.systemPrompt` is omitted, `''`, or whitespace-only.
     - Emits `cascadeConfig.plannerConfig.promptSectionCustomizationConfig.appendPromptSections: [{ title: 'acp_system_prompt', content }]` when `systemPrompt` is non-blank.
   - `tests/runtime.test.mjs`:
     - Update direct `escapeHarnessBoundaryTags` unit test (`tests/runtime.test.mjs:991–996`) to verify `<system_instructions>` is no longer escaped while `<conversation_history>`, `<system_update>`, `<harness_tool_update>`, and `<user_steer>` remain escaped.
     - Update boundary-tag integration test (`tests/runtime.test.mjs:1034–1059`) and rewind test (`tests/runtime.test.mjs:1205`) to assert `systemPrompt` + `CALL_TOOL_ROUTING_INSTRUCTION` (`call_tool`) travel in `cascadeConfig.plannerConfig.promptSectionCustomizationConfig.appendPromptSections[0].content` (unescaped, even when containing `</system_instructions>`, `<conversation_history>`, or `{{...}}`) and `<system_instructions>` is never emitted in `items[0].text`.
     - Verify Step 6 (`StartCascade`), Step 3 (live continuation), Step 4 (`RevertToCascadeStep`), Step 5 (self-fork), and `max_tokens` continuation (both direct and after Step 1 parked-tool resume) all send identical `appendPromptSections: [{ title: 'acp_system_prompt', content }]`.
     - Verify empty/whitespace `systemPrompt` delivers `CALL_TOOL_ROUTING_INSTRUCTION` via `appendPromptSections[0].content`.
     - Verify a pre-upgrade `sessions.json` anchor whose `prefixKeys[0]` used the legacy `{ systemPrompt }` hash cleanly falls through to Step 6 (`StartCascade`) rather than resuming via Step 3/4/5.
     - Verify changing `systemPrompt` between turns still triggers Step 6 fresh cascade with the updated `appendPromptSections`, while leading/trailing whitespace-only differences reuse the live cascade (Step 3).
   - `tests/pi-adapter.test.mjs`:
     - Update `tests/pi-adapter.test.mjs:777` to assert Pi's `systemPrompt` lands in `cascadeConfig.plannerConfig.promptSectionCustomizationConfig.appendPromptSections[0].content` and never injects `<system_instructions>` into `items[0].text`.
