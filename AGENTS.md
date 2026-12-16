# Repository Guide (`pi-agy-lgsvr`)

## Architecture & Module DAG

`pi-agy-lgsvr` drives Google Antigravity's official `language_server.exe` directly over local Connect-RPC HTTP (`exa.language_server_pb.LanguageServerService`) using the Cascade RPC path. Authoritative specifications: `docs/specs/pi-agy-lgsvr-mva.md` and `docs/specs/native-tree-and-midturn-anchors.md`.

Modules obey a strict lower-triangular dependency DAG (no upward or cyclic imports):

- **L0**: `src/types.ts` — pure domain types, wire DTOs, `LgsvrError`, canonical `redactSecrets`, `DEFAULT_CONFIG`, `REQUIRED_MOD_NAMES` (21 mods), `ServerHandle`, `@internal TestHostOverrides`. Zero internal or external package imports.
- **L1**: `src/connect-client.ts`, `src/doorstop.ts`, `src/mcp-bridge.ts` — depend only on L0 (`src/types.ts`) and Node built-ins. `McpBridge` is a pure Streamable HTTP/SSE transport (default server name `host`) dispatching `tools/call` per cascade via `_meta["antigravity.google/conversation_id"]`.
- **L2**: `src/server-process.ts` (L0, `doorstop`, `connect-client`), `src/catalog.ts` (L0, `connect-client`; live `GetAvailableModels` catalog with effort-family grouping, quota formatting, 120s TTL quota cache, and pure quota-free `model-catalog.json` disk codec with zero `@earendil-works/*` imports), `src/turn-coordinator.ts` (L0, `connect-client`; dual-watermark trajectory/metadata streaming with per-phase `tool_use`/`done` usage accounting, `executorConfig.maxParallelTools` batch dispatch, declaration-ordered batch parking, inactivity stall timeout, cancellable idle settlement, `cancelAndSettle()` post-interrupt `IDLE` capture and `CANCELING` overlap guard, `<SYSTEM_MESSAGE>` regurgitation stripping, short-circuited tool tracking, and Cascade error classification).
- **L3**: `src/runtime.ts` — depends only on L0–L2 and Node built-ins (zero `@earendil-works/*` imports). Owns per-`sessionId` FIFO locks across up to 16 concurrent live sessions, `#toolRefreshMutex` turn leases, reserved `call_tool` routing and `<harness_tool_update>` deltas, native system prompt delivery via `promptSectionCustomizationConfig.appendPromptSections`, native mid-turn user steering via `SendUserCascadeMessage` (`MESSAGE_DELIVERY_STRATEGY_NEXT_INVOCATION`), Cascade XML framing (anti-mimicry prose `<conversation_history>`, `<system_update>`, `<harness_tool_update>`) with boundary-tag escaping, `max_tokens` auto-continuation (folding continuation usage into both `tool_use` and `done`), durable per-slot `sessions.json` (256-entry LRU) and root-anchored `model-catalog.json` (cold-start disk cache) & `quota-display.json`, post-interrupt `CORTEX_STEP_STATUS_CANCELED` `TurnAnchor` and mid-turn tool-batch sub-anchor capture, 6-step native recovery (including Step 3a zero-copy owned-branch tip adoption, tip-only Step 4 revert, Step 5 fork-on-branch with trailing `SYSTEM_MESSAGE` step-count alignment and target-first cross-slot migration from idle sibling slots), and multimodal historical image replay (32-image / 20 MiB cap).
- **L4**: `src/pi-adapter.ts` — depends only on L0 (`src/types.ts`), L3 (`src/runtime.ts`), `@earendil-works/pi-ai`, and Node built-ins (zero `@earendil-works/pi-coding-agent` and zero `./catalog.ts` imports). Owns `LgsvrProviderModelConfig`, wire-honest multi-tier effort-family `thinkingLevelMap` (with single-tier or `'medium'` fallback for non-grouped thinking models), transcript normalization, `streamSimple` callbacks, and regex-verified `formatPiErrorMessage`.
- **L5**: `index.ts` — depends only on L0 (`src/types.ts`), L3 (`src/runtime.ts`), L4 (`src/pi-adapter.ts`), and `@earendil-works/pi-coding-agent`. Manages the shared `globalThis[Symbol.for('pi-agy-lgsvr.singleton')]` lifecycle across `/reload` and in-process subagents, stops redundant prompt cache warming (`cache_warming_decision`), and registers `/agy-lgsvr`.

## Locked Invariants

1. **Cascade RPC Only**: Zero ACP stdio JSON-RPC, zero `agy -p` / `agy usage` CLI shelling, zero SQLite trajectory DB truncation, and zero log scraping.
2. **Doorstop-Only Production Runtime**: Production execution requires `dbghelp.dll` and all 21 enabled `lgsvr-mods/*.json` (including `allow-midturn-fork`, `context-1m`, `no-builtin-tools`, `no-default-prompt`, `no-sonar-monitoring`, and `parallel-mcp-tools`) alongside `language_server.exe`, validated with full C11 `mod_loader.c` schema/hex/bounds parity (`assertDoorstopModsDir`) and incremental per-PID `doorstop.log` checks. `LgsvrConfig` exposes no disable toggle; missing/disabled mods, symlinks, or `AGY_DOORSTOP_DISABLE=1` fail closed. Offline tests inject a fake server starter exclusively via `@internal TestHostOverrides.startServer` (never via env vars or public config).
3. **Durable State & Process Isolation**: Production defaults `--gemini_dir` to `~/.cache/antigravity-lgsvr` (`PI_AGY_LGSVR_HOME`) coordinated by `<isolatedHome>/owner.lock` (reclaiming dead PIDs, falling back to persistent numbered slots `<isolatedHome>/slots/slot-1..8` and then an ephemeral `--gemini_dir` when contended by live processes, and isolating `mcp_config.json` in a per-spawn temporary `--config_dir`) with durable trajectory metadata persisted in `<isolatedHome>/sessions.json`.
4. **100% Offline Verification**: All automated checks (`npm run check`, `npm run test:doorstop`, `npm test`) execute offline against local fakes and ephemeral `127.0.0.1` sockets without real credentials, live network calls, account quota usage, or touching `~/.cache/antigravity-lgsvr`.
5. **Secret Redaction & Loopback Hygiene**: Redact `--csrf_token` flags, CSRF headers/fields, MCP bearer tokens, `ya29.*` tokens, OAuth/API query parameters, and JSON-quoted credential fields via L0 `redactSecrets`. Bind local HTTP/MCP servers strictly to `127.0.0.1` and reject ancestor and leaf symlinks along managed paths.

## TypeScript 7 Coding Standards

- ESM (`"type": "module"`) on Node `>=22.19.0` with direct `.ts` execution (`allowImportingTsExtensions: true`).
- `erasableSyntaxOnly: true`: Do not use TypeScript `enum`, runtime `namespace`, or constructor parameter properties (`constructor(public x: number)`).
- `verbatimModuleSyntax: true`: Use `import type` / `export type` for all type-only imports and exports.
- `strict: true`, `noUncheckedIndexedAccess: true`, `noImplicitOverride: true`, `noFallthroughCasesInSwitch: true`, `noUnusedLocals: true`, `noUnusedParameters: true`.
- `.npmrc` sets `package-lock=false` and `peerDependencies` use `"*"` per host package conventions.

## Verification Commands

- `npm run check`: TypeScript 7 type check (`tsc --noEmit`).
- `npm test`: Offline Connect-RPC + MCP unit & integration suite (`node --test tests/*.test.mjs`).
- `npm run build:doorstop`: Build Windows x86_64 `dbghelp.dll` via MinGW-w64.
- `npm run test:doorstop`: Run C11 doorstop unit tests and 21-mod validation.
- `npm run pin:lgsvr`: Stage `language_server.exe`, `dbghelp.dll`, and all 21 `lgsvr-mods/*.json` into `vendor/lgsvr/` (manual deployment only; never run in automated tests).
