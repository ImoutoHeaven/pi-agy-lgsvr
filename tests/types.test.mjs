import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import {
  DEFAULT_CONFIG,
  DEFAULT_CONTEXT_WINDOW,
  DEFAULT_MAX_OUTPUT_TOKENS,
  REQUIRED_MOD_NAMES,
  THINKING_LEVEL_ORDER,
  getEnvCaseInsensitive,
  isPlainRecord,
  LgsvrError,
  MAX_TIMEOUT_MS,
  normalizeMaxParallelTools,
  redactSecrets,
  reportError,
  resolveConfig,
} from '../src/types.ts';

describe('L0 types & shared helpers', () => {
  it('reports only safe error metadata and ignores normal cancellation', (t) => {
    const log = t.mock.method(console, 'error', () => {});
    reportError('test', new LgsvrError('canceled', 'stop'));
    reportError('test', new DOMException('stop', 'AbortError'));
    reportError('test', Object.assign(new Error('private prompt'), { code: 'EACCES', syscall: 'open' }));
    reportError('test', new LgsvrError('unavailable', 'private response', { httpStatus: 503 }));
    reportError('test', { code: 'private', message: 'private' });
    const lines = log.mock.calls.map(({ arguments: args }) => args.join(' '));
    assert.equal(lines.length, 3);
    assert.match(lines[0], /test.*EACCES.*open/);
    assert.match(lines[1], /unavailable.*503/);
    assert.doesNotMatch(lines.join(' '), /private/);
  });

  it('exports default model limits, thinking level order, required mod names, and config defaults', () => {
    assert.equal(DEFAULT_CONTEXT_WINDOW, 1_000_000);
    assert.equal(DEFAULT_MAX_OUTPUT_TOKENS, 65_536);
    assert.deepEqual(THINKING_LEVEL_ORDER, ['minimal', 'low', 'medium', 'high', 'xhigh', 'max']);
    assert.equal(REQUIRED_MOD_NAMES.length, 22);
    assert.equal(REQUIRED_MOD_NAMES[0], 'allow-midturn-fork');
    assert.ok(REQUIRED_MOD_NAMES.includes('no-default-prompt'));
    assert.ok(REQUIRED_MOD_NAMES.includes('no-fork-notice'));
    assert.ok(REQUIRED_MOD_NAMES.includes('no-sonar-monitoring'));
    assert.ok(REQUIRED_MOD_NAMES.includes('parallel-mcp-tools'));
    assert.deepEqual([...REQUIRED_MOD_NAMES], [...REQUIRED_MOD_NAMES].sort());
    assert.equal(DEFAULT_CONFIG.maxLiveSessions, 64);
    assert.equal(DEFAULT_CONFIG.maxParallelTools, 16);
    assert.equal(DEFAULT_CONFIG.longDecodeContinuations, 3);
    assert.equal(DEFAULT_CONFIG.turnInactivityTimeoutMs, 300_000);
  });

  it('redacts all 10 JSON-quoted secret fields case-insensitively without altering non-secret fields', () => {
    const secretKeys = [
      'access_token',
      'refresh_token',
      'id_token',
      'client_secret',
      'api_key',
      'private_key',
      'authorization',
      'token',
      'password',
      'secret',
    ];

    for (const key of secretKeys) {
      const payload = `{"${key}": "fake-${key}-value-123", "model": "gemini-2.5-pro"}`;
      const redacted = redactSecrets(payload);
      assert.equal(redacted, `{"${key}":"[REDACTED]", "model": "gemini-2.5-pro"}`);

      const upperKey = key.toUpperCase();
      const upperPayload = `{"${upperKey}" : "upper-fake-value"}`;
      assert.equal(redactSecrets(upperPayload), `{"${upperKey}":"[REDACTED]"}`);
    }
  });

  it('strictly validates plain records via prototype check', () => {
    assert.equal(isPlainRecord({}), true);
    assert.equal(isPlainRecord({ a: 1 }), true);
    assert.equal(isPlainRecord(Object.create(null)), true);

    class CustomBox {}
    const rejected = [
      null,
      undefined,
      'str',
      42,
      true,
      [],
      [1, 2],
      new Date(),
      new Map(),
      new Set(),
      /abc/,
      new CustomBox(),
      () => {},
    ];
    for (const value of rejected) {
      assert.equal(isPlainRecord(value), false);
    }
  });

  it('looks up environment variables case-insensitively', () => {
    const env = {
      Pi_Agy_Lgsvr_Home: 'C:/fake/home',
      EMPTY_VAL: '',
    };
    assert.equal(getEnvCaseInsensitive(env, 'PI_AGY_LGSVR_HOME'), 'C:/fake/home');
    assert.equal(getEnvCaseInsensitive(env, 'pi_agy_lgsvr_home'), 'C:/fake/home');
    assert.equal(getEnvCaseInsensitive(env, 'empty_val'), '');
    assert.equal(getEnvCaseInsensitive(env, 'MISSING_KEY'), undefined);
  });

  it('resolves config and clamps maxLiveSessions, maxParallelTools, longDecodeContinuations, and turnInactivityTimeoutMs', () => {
    assert.equal(resolveConfig(), DEFAULT_CONFIG);

    const custom = resolveConfig({
      startupTimeoutMs: 25_000,
      maxLiveSessions: 128,
      maxParallelTools: 32,
      longDecodeContinuations: 5,
      turnInactivityTimeoutMs: 60_000,
    });
    assert.equal(custom.startupTimeoutMs, 25_000);
    assert.equal(custom.maxLiveSessions, 128);
    assert.equal(custom.maxParallelTools, 32);
    assert.equal(custom.longDecodeContinuations, 5);
    assert.equal(custom.turnInactivityTimeoutMs, 60_000);

    // maxLiveSessions clamping bounds (1..256) and integer truncation
    assert.equal(resolveConfig({ maxLiveSessions: undefined }).maxLiveSessions, 64);
    assert.equal(resolveConfig({ maxLiveSessions: -5 }).maxLiveSessions, 1);
    assert.equal(resolveConfig({ maxLiveSessions: 0 }).maxLiveSessions, 1);
    assert.equal(resolveConfig({ maxLiveSessions: 1 }).maxLiveSessions, 1);
    assert.equal(resolveConfig({ maxLiveSessions: 32.9 }).maxLiveSessions, 32);
    assert.equal(resolveConfig({ maxLiveSessions: 256 }).maxLiveSessions, 256);
    assert.equal(resolveConfig({ maxLiveSessions: 999 }).maxLiveSessions, 256);
    assert.equal(resolveConfig({ maxLiveSessions: Number.NaN }).maxLiveSessions, 64);
    assert.equal(
      resolveConfig({ maxLiveSessions: Number.POSITIVE_INFINITY }).maxLiveSessions,
      64,
    );

    // maxParallelTools clamping bounds (1..64) and integer truncation
    assert.equal(normalizeMaxParallelTools(undefined), 16);
    assert.equal(resolveConfig({ maxParallelTools: -5 }).maxParallelTools, 1);
    assert.equal(resolveConfig({ maxParallelTools: 0 }).maxParallelTools, 1);
    assert.equal(resolveConfig({ maxParallelTools: 1 }).maxParallelTools, 1);
    assert.equal(resolveConfig({ maxParallelTools: 8.9 }).maxParallelTools, 8);
    assert.equal(resolveConfig({ maxParallelTools: 200 }).maxParallelTools, 64);
    assert.equal(resolveConfig({ maxParallelTools: Number.NaN }).maxParallelTools, 16);
    assert.equal(
      resolveConfig({ maxParallelTools: Number.POSITIVE_INFINITY }).maxParallelTools,
      16,
    );

    // Clamping bounds and integer truncation
    assert.equal(resolveConfig({ longDecodeContinuations: -3 }).longDecodeContinuations, 0);
    assert.equal(resolveConfig({ longDecodeContinuations: 0 }).longDecodeContinuations, 0);
    assert.equal(resolveConfig({ longDecodeContinuations: 4.9 }).longDecodeContinuations, 4);
    assert.equal(resolveConfig({ longDecodeContinuations: 99 }).longDecodeContinuations, 10);
    assert.equal(resolveConfig({ longDecodeContinuations: Number.NaN }).longDecodeContinuations, 3);
    assert.equal(
      resolveConfig({ longDecodeContinuations: Number.POSITIVE_INFINITY }).longDecodeContinuations,
      3,
    );

    assert.equal(resolveConfig({ turnInactivityTimeoutMs: -500 }).turnInactivityTimeoutMs, 0);
    assert.equal(resolveConfig({ turnInactivityTimeoutMs: 0 }).turnInactivityTimeoutMs, 0);
    assert.equal(resolveConfig({ turnInactivityTimeoutMs: 1234.7 }).turnInactivityTimeoutMs, 1234);
    assert.equal(
      resolveConfig({ turnInactivityTimeoutMs: Number.NaN }).turnInactivityTimeoutMs,
      300_000,
    );
    assert.equal(
      resolveConfig({ turnInactivityTimeoutMs: Number.POSITIVE_INFINITY }).turnInactivityTimeoutMs,
      300_000,
    );
    assert.equal(
      resolveConfig({ turnInactivityTimeoutMs: 1e12 }).turnInactivityTimeoutMs,
      MAX_TIMEOUT_MS,
    );

    const hardened = resolveConfig({
      command: '/x',
      turnInactivityTimeoutMs: 1e12,
      startupTimeoutMs: Number.NaN,
      maxFrameBytes: Number.NaN,
    });
    assert.equal(hardened.turnInactivityTimeoutMs, MAX_TIMEOUT_MS);
    assert.equal(hardened.startupTimeoutMs, DEFAULT_CONFIG.startupTimeoutMs);
    assert.equal(hardened.maxFrameBytes, DEFAULT_CONFIG.maxFrameBytes);

    const zeroAllowed = resolveConfig({
      sseKeepaliveMs: 0,
      microSettleMs: 0,
      quotaTtlMs: 0,
      idleSessionTtlMs: 0,
    });
    assert.equal(zeroAllowed.sseKeepaliveMs, 0);
    assert.equal(zeroAllowed.microSettleMs, 0);
    assert.equal(zeroAllowed.quotaTtlMs, 0);
    assert.equal(zeroAllowed.idleSessionTtlMs, 0);

    const overflowAndInvalid = resolveConfig({
      startupTimeoutMs: 1e12,
      unaryTimeoutMs: 0,
      cancelTimeoutMs: -10,
      quotaTtlMs: -1,
      idleSessionTtlMs: Number.NaN,
      microSettleMs: 1e12,
      sseKeepaliveMs: 1e12,
      maxFrameBytes: 0,
      maxMcpBodyBytes: -5,
    });
    assert.equal(overflowAndInvalid.startupTimeoutMs, MAX_TIMEOUT_MS);
    assert.equal(overflowAndInvalid.unaryTimeoutMs, DEFAULT_CONFIG.unaryTimeoutMs);
    assert.equal(overflowAndInvalid.cancelTimeoutMs, DEFAULT_CONFIG.cancelTimeoutMs);
    assert.equal(overflowAndInvalid.quotaTtlMs, DEFAULT_CONFIG.quotaTtlMs);
    assert.equal(overflowAndInvalid.idleSessionTtlMs, DEFAULT_CONFIG.idleSessionTtlMs);
    assert.equal(overflowAndInvalid.microSettleMs, MAX_TIMEOUT_MS);
    assert.equal(overflowAndInvalid.sseKeepaliveMs, MAX_TIMEOUT_MS);
    assert.equal(overflowAndInvalid.maxFrameBytes, DEFAULT_CONFIG.maxFrameBytes);
    assert.equal(overflowAndInvalid.maxMcpBodyBytes, DEFAULT_CONFIG.maxMcpBodyBytes);
  });

  it('retains persistentHomeDir on ServerHandle and omits rootHomeDir and geminiDir', () => {
    const source = readFileSync(new URL('../src/types.ts', import.meta.url), 'utf8');
    const match = source.match(/export interface ServerHandle \{[\s\S]*?\r?\n\}/);
    assert.ok(match, 'ServerHandle interface must exist in src/types.ts');
    assert.match(match[0], /\breadonly persistentHomeDir\?:\s*string;/);
    assert.doesNotMatch(match[0], /\brootHomeDir\b/);
    assert.doesNotMatch(match[0], /\bgeminiDir\b/);
  });

  it('replaces dynamic-tool fields with toolsetDigest and defines shared L0 runtime/daemon contracts with zero imports', () => {
    const source = readFileSync(new URL('../src/types.ts', import.meta.url), 'utf8');
    assert.doesNotMatch(source, /^\s*import\b/m);

    const anchorMatch = source.match(/export interface TurnAnchor \{[\s\S]*?\r?\n\}/);
    assert.ok(anchorMatch, 'TurnAnchor interface must exist in src/types.ts');
    assert.doesNotMatch(anchorMatch[0], /\bknownTools\b/);
    assert.doesNotMatch(anchorMatch[0], /\broutedViaCallTool\b/);

    const sessionMatch = source.match(/export interface CascadeSession \{[\s\S]*?\r?\n\}/);
    assert.ok(sessionMatch, 'CascadeSession interface must exist in src/types.ts');
    assert.match(sessionMatch[0], /\btoolsetDigest:\s*string;/);
    assert.doesNotMatch(sessionMatch[0], /\badvertisedToolDigests\b/);
    assert.doesNotMatch(sessionMatch[0], /\badvertisedToolSchemaDigests\b/);
    assert.doesNotMatch(sessionMatch[0], /\bknownTools\b/);
    assert.doesNotMatch(sessionMatch[0], /\broutedViaCallTool\b/);

    assert.match(source, /export type QuotaDisplayMode = 'remaining' \| 'used';/);
    assert.match(source, /export interface QuotaStatusPill \{/);
    assert.match(source, /export interface RuntimeQuotaResult \{/);
    assert.match(source, /export interface RuntimeSessionStatus \{/);
    assert.match(source, /export interface RuntimeStatus \{[\s\S]*?\breadonly daemon\?:\s*\{/);
    assert.match(source, /export interface SerializedLgsvrError \{/);
    assert.match(source, /export interface DaemonDiscoveryRecord \{/);
    assert.match(source, /export interface RuntimeLike \{[\s\S]*?\brefreshStatus\?\(\):\s*Promise<RuntimeStatus>;/);
  });

  it('requires usage: TurnUsage on TurnEvent tool_use variant', () => {
    const source = readFileSync(new URL('../src/types.ts', import.meta.url), 'utf8');
    const match = source.match(/export type TurnEvent =[\s\S]*?\r?\n\r?\n/);
    assert.ok(match, 'TurnEvent union must exist in src/types.ts');
    assert.match(
      match[0],
      /\{\s*type:\s*'tool_use';\s*toolCalls:\s*TurnToolCall\[\];\s*usage:\s*TurnUsage\s*\}/,
    );

    const sampleEvent = {
      type: 'tool_use',
      toolCalls: [{ id: 'tc-1', name: 'read_file', arguments: { path: 'README.md' } }],
      usage: {
        input: 120,
        output: 30,
        cacheRead: 40,
        cacheWrite: 10,
        thinkingOutput: 12,
        totalTokens: 200,
      },
    };
    assert.equal(sampleEvent.type, 'tool_use');
    assert.equal(sampleEvent.usage.totalTokens, 200);
  });

  it('strips explicit undefined entries in resolveConfig so DEFAULT_CONFIG defaults are preserved', () => {
    const resolved = resolveConfig({
      command: '/path',
      startupTimeoutMs: undefined,
      maxFrameBytes: undefined,
      ideVersion: undefined,
    });
    assert.equal(resolved.command, '/path');
    assert.equal(resolved.startupTimeoutMs, DEFAULT_CONFIG.startupTimeoutMs);
    assert.equal(resolved.maxFrameBytes, DEFAULT_CONFIG.maxFrameBytes);
    assert.equal(resolved.ideVersion, DEFAULT_CONFIG.ideVersion);
    assert.equal('isolatedHome' in resolved, false);
  });

  it('redacts JSON secret string values containing escaped quotes without leaking trailing characters', () => {
    const redacted = redactSecrets('{"secret":"foo\\"bar-LEAKED","ok":1}');
    assert.equal(redacted, '{"secret":"[REDACTED]","ok":1}');
    assert.equal(redacted.includes('LEAKED'), false);

    const escapedBackslash = redactSecrets('{"token":"abc\\\\","ok":1}');
    assert.equal(escapedBackslash, '{"token":"[REDACTED]","ok":1}');
  });

  it('recognizes cross-reload and pre-brand LgsvrError instances via instanceof without accepting invalid, plain, hostile, or subclass mismatches', async (t) => {
    const { LgsvrError: ReloadedLgsvrError } = await import('../src/types.ts?reload-check=1');
    assert.notEqual(ReloadedLgsvrError, LgsvrError);

    const reloadedErr = new ReloadedLgsvrError(
      'unavailable',
      'provider stopped with: malformed_response: upstream detail',
      { httpStatus: 503, retryable: true },
    );
    const localErr = new LgsvrError('unavailable', 'local detail', { retryable: true });
    assert.equal(reloadedErr instanceof LgsvrError, true);
    assert.equal(localErr instanceof ReloadedLgsvrError, true);

    // Real ReloadedLgsvrError with prototype stripped to Error.prototype uniquely verifies constructor branding + brand check.
    const brandOnlyErr = new ReloadedLgsvrError('unavailable', 'branded only', { retryable: true });
    Object.setPrototypeOf(brandOnlyErr, Error.prototype);
    assert.equal(brandOnlyErr instanceof LgsvrError, true);

    // Pre-brand legacy LgsvrError and named subclass (mirrors DaemonTransportResetError across a live /reload upgrade).
    const makePreBrandClasses = () => {
      class PreBrandBase extends Error {
        constructor(code, message, retryable) {
          super(message);
          this.name = 'LgsvrError';
          this.code = code;
          this.httpStatus = undefined;
          this.retryable = retryable;
        }
      }
      Object.defineProperty(PreBrandBase, 'name', { value: 'LgsvrError' });
      class PreBrandTransportResetError extends PreBrandBase {
        constructor(message) {
          super('unavailable', message, true);
          this.name = 'DaemonTransportResetError';
        }
      }
      return { PreBrandBase, PreBrandTransportResetError };
    };
    const { PreBrandBase, PreBrandTransportResetError } = makePreBrandClasses();
    assert.equal(new PreBrandBase('unavailable', 'legacy base', true) instanceof LgsvrError, true);
    assert.equal(
      new PreBrandTransportResetError('legacy transport reset') instanceof LgsvrError,
      true,
    );

    class SubLgsvrError extends LgsvrError {}
    const subErr = new SubLgsvrError('internal', 'sub detail', { retryable: false });
    assert.equal(subErr instanceof LgsvrError, true);
    assert.equal(subErr instanceof SubLgsvrError, true);
    assert.equal(localErr instanceof SubLgsvrError, false);
    assert.equal(reloadedErr instanceof SubLgsvrError, false);

    // Reject primitives, null, plain/null-proto objects (even carrying real constructor brand), unbranded plain Error, invalid fields, and hostile getters/proxies.
    const brandedPlain = Object.setPrototypeOf(
      new ReloadedLgsvrError('unavailable', 'spoofed plain', { retryable: true }),
      Object.prototype,
    );
    const brandedNullProto = Object.setPrototypeOf(
      new ReloadedLgsvrError('unavailable', 'spoofed null proto', { retryable: true }),
      null,
    );
    const spoofedPlainError = Object.assign(new Error('spoofed error'), {
      name: 'LgsvrError',
      code: 'unavailable',
      httpStatus: undefined,
      retryable: true,
    });
    const throwingGetterErr = new ReloadedLgsvrError('unavailable', 'boom', { retryable: true });
    Object.defineProperty(throwingGetterErr, 'code', {
      get() {
        throw new Error('hostile getter');
      },
    });
    const throwingProxy = new Proxy(
      {},
      {
        getPrototypeOf() {
          throw new Error('hostile proxy');
        },
      },
    );

    assert.equal(undefined instanceof LgsvrError, false);
    assert.equal('x' instanceof LgsvrError, false);
    assert.equal(42 instanceof LgsvrError, false);
    assert.equal(null instanceof LgsvrError, false);
    assert.equal(new Error('plain') instanceof LgsvrError, false);
    assert.equal(spoofedPlainError instanceof LgsvrError, false);
    assert.equal(brandedPlain instanceof LgsvrError, false);
    assert.equal(brandedNullProto instanceof LgsvrError, false);
    assert.equal(throwingGetterErr instanceof LgsvrError, false);
    assert.equal(throwingProxy instanceof LgsvrError, false);
    assert.equal(
      Object.assign(new ReloadedLgsvrError('unavailable', 'bad code', { retryable: true }), {
        code: 'bogus',
      }) instanceof LgsvrError,
      false,
    );
    assert.equal(
      Object.assign(new ReloadedLgsvrError('unavailable', 'bad retryable', { retryable: true }), {
        retryable: 'yes',
      }) instanceof LgsvrError,
      false,
    );
    assert.equal(
      Object.assign(new ReloadedLgsvrError('unavailable', 'bad status', { retryable: true }), {
        httpStatus: 503.5,
      }) instanceof LgsvrError,
      false,
    );

    const log = t.mock.method(console, 'error', () => {});
    reportError('reload', reloadedErr);
    const logged = log.mock.calls.map(({ arguments: args }) => args.join(' ')).join('\n');
    assert.match(logged, /reload: LgsvrError unavailable HTTP 503/);
    assert.doesNotMatch(logged, /upstream detail/);
  });
});
