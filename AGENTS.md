# Repository Guide (`pi-agy-lgsvr`)

## Architecture & Module DAG

`pi-agy-lgsvr` drives Google Antigravity's official `language_server.exe` directly over local Connect-RPC HTTP (`exa.language_server_pb.LanguageServerService`) using the Cascade RPC path. Authoritative specification: `docs/specs/pi-agy-lgsvr-mva.md`.

Modules MUST obey a strict lower-triangular dependency DAG (no upward or cyclic imports):

- **L0**: `src/types.ts` — pure domain types, wire DTOs, `LgsvrError`, `DEFAULT_CONFIG`, `REQUIRED_MOD_NAMES`, `ServerHandle`, `@internal TestHostOverrides`. Zero internal dependencies.
- **L1**: `src/connect-client.ts`, `src/doorstop.ts`, `src/mcp-bridge.ts` — depend only on L0 (`src/types.ts`).
- **L2**: `src/server-process.ts` (L0, `doorstop`, `connect-client`), `src/catalog.ts` (L0, `connect-client`), `src/turn-coordinator.ts` (L0, `connect-client`).
- **L3**: `src/runtime.ts` — depends only on L0–L2.
- **L4**: `src/pi-adapter.ts` — depends only on L0, L3 (`runtime.ts`), and `@earendil-works/pi-ai`.
- **L5**: `index.ts` — depends only on L0, L3, L4, and `@earendil-works/pi-coding-agent`.

## Locked Invariants

1. **No ACP or CLI Legacy**: Zero ACP stdio JSON-RPC, zero `agy -p` / `agy usage` CLI shelling, zero SQLite trajectory DB truncation, and zero log scraping.
2. **Doorstop-Only Production Runtime**: Production execution strictly requires `dbghelp.dll` and all 16 enabled `lgsvr-mods/*.json` alongside `language_server.exe`. `LgsvrConfig` MUST NOT expose any disable toggle (no `requireDoorstop`). Missing/disabled mods, symlinked files, or `AGY_DOORSTOP_DISABLE=1` fail closed. Offline tests inject a fake server starter exclusively via `@internal TestHostOverrides.startServer` (never via env vars or public config).
3. **100% Offline Verification**: All automated tests (`npm run check`, `npm run test:doorstop`, `npm test`) run offline against local fakes and ephemeral `127.0.0.1` sockets. Never touch real credentials, make live network/API calls, or consume account quota in tests.
4. **Secret Redaction & Loopback Hygiene**: Redact CSRF tokens, MCP bearer tokens, `ya29.*`, and OAuth query parameters from errors and logs. Bind local HTTP/MCP servers strictly to `127.0.0.1`. Reject symlinks along managed paths.

## TypeScript 7 Coding Standards

- ESM (`"type": "module"`) on Node `>=22.19.0` with direct `.ts` execution (`allowImportingTsExtensions: true`).
- `erasableSyntaxOnly: true`: **Never** use TypeScript `enum`, runtime `namespace`, or constructor parameter properties (`constructor(public x: number)`).
- `verbatimModuleSyntax: true`: Always use `import type` / `export type` for type-only imports and exports.
- `strict: true`, `noUncheckedIndexedAccess: true`, `noImplicitOverride: true`, `noFallthroughCasesInSwitch: true`, `noUnusedLocals: true`, `noUnusedParameters: true`.
- `.npmrc` sets `package-lock=false` and `peerDependencies` use `"*"` per Pi package conventions.

## Verification Commands

- `npm run check`: TypeScript 7 type check (`tsc --noEmit`).
- `npm test`: Offline Connect-RPC + MCP unit & integration suite (`node --test tests/*.test.mjs`).
- `npm run build:doorstop`: Build Windows x86_64 `dbghelp.dll` via MinGW-w64.
- `npm run test:doorstop`: Run C11 doorstop unit tests.
- `npm run pin:lgsvr`: Stage `language_server.exe`, `dbghelp.dll`, and `lgsvr-mods/*.json` into `vendor/lgsvr/` (manual deployment only; never run in automated tests).
