/// <reference types="node" />

/**
 * L0 shared domain types, Connect-RPC wire DTOs, error taxonomy, configuration,
 * canonical secret redaction, and cross-layer contracts for pi-agy-lgsvr.
 *
 * Zero internal or external package dependencies; compatible with TypeScript 7
 * `erasableSyntaxOnly` and `verbatimModuleSyntax`.
 */

// ---------------------------------------------------------------------------
// Error Taxonomy
// ---------------------------------------------------------------------------

const LGSVR_ERROR_CODES = [
  'unauthenticated',
  'invalid_argument',
  'failed_precondition',
  'resource_exhausted',
  'unavailable',
  'canceled',
  'internal',
  'doorstop_misconfigured',
  'protocol_error',
  'unknown',
] as const;
export type LgsvrErrorCode = (typeof LGSVR_ERROR_CODES)[number];
const LGSVR_ERROR_CODE_SET: ReadonlySet<string> = new Set(LGSVR_ERROR_CODES);
const LGSVR_ERROR_BRAND = Symbol.for('pi-agy-lgsvr.LgsvrError');
const MAX_ERROR_PROTO_DEPTH = 8;

function hasLgsvrErrorPrototype(value: Error): boolean {
  let proto: unknown = Object.getPrototypeOf(value);
  for (let depth = 0; depth < MAX_ERROR_PROTO_DEPTH && proto !== null && proto !== Error.prototype; depth += 1) {
    const ctor = (proto as { constructor?: unknown }).constructor;
    if (typeof ctor === 'function' && ctor.name === 'LgsvrError') {
      return true;
    }
    proto = Object.getPrototypeOf(proto);
  }
  return false;
}

export interface LgsvrErrorOptions {
  httpStatus?: number;
  retryable?: boolean;
  cause?: unknown;
}

export class LgsvrError extends Error {
  readonly code: LgsvrErrorCode;
  readonly httpStatus: number | undefined;
  readonly retryable: boolean;

  constructor(code: LgsvrErrorCode, message: string, options?: LgsvrErrorOptions) {
    super(message, options?.cause !== undefined ? { cause: options.cause } : undefined);
    this.name = 'LgsvrError';
    this.code = code;
    this.httpStatus = options?.httpStatus;
    this.retryable =
      options?.retryable ?? (code === 'unavailable' || code === 'resource_exhausted');
    Object.defineProperty(this, LGSVR_ERROR_BRAND, {
      value: true,
      enumerable: false,
    });
  }

  static override [Symbol.hasInstance](value: unknown): boolean {
    if (typeof value !== 'object' || value === null) {
      return false;
    }
    try {
      if (Function.prototype[Symbol.hasInstance].call(this, value)) {
        return true;
      }
      if (this !== LgsvrError || !(value instanceof Error)) {
        return false;
      }
      const record = value as unknown as Record<PropertyKey, unknown>;
      const code = record['code'];
      const retryable = record['retryable'];
      const httpStatus = record['httpStatus'];
      const validShape =
        typeof record['message'] === 'string' &&
        typeof code === 'string' &&
        LGSVR_ERROR_CODE_SET.has(code) &&
        typeof retryable === 'boolean' &&
        (httpStatus === undefined ||
          (typeof httpStatus === 'number' && Number.isInteger(httpStatus)));
      if (!validShape) {
        return false;
      }
      // Retain compatibility with pre-brand LgsvrError/subclass instances across a live /reload upgrade.
      return record[LGSVR_ERROR_BRAND] === true || hasLgsvrErrorPrototype(value);
    } catch {
      return false;
    }
  }
}

// ---------------------------------------------------------------------------
// Canonical Secret Redaction (Spec §3.1)
// ---------------------------------------------------------------------------

/**
 * Redacts literal secret values, `--csrf_token` CLI flags, CSRF headers/fields,
 * `Bearer` tokens, Google `ya29.*` tokens, and OAuth/API query parameters.
 */
export function redactSecrets(input: string, extraSecrets?: readonly string[]): string {
  let out = input;
  if (extraSecrets !== undefined && extraSecrets.length > 0) {
    const literals = [...extraSecrets]
      .filter((secret) => typeof secret === 'string' && secret.length > 0)
      .sort((a, b) => b.length - a.length);
    for (const secret of literals) {
      out = out.split(secret).join('[REDACTED]');
    }
  }
  out = out.replace(/(--csrf_token(?:=|\s+)["']?)([^\s"'&]+)/gi, '$1[REDACTED]');
  out = out.replace(
    /((?:x-codeium-csrf-token|csrf[_-]?token)["']?\s*[:=]\s*["']?)([^\s,;'"&}]+)/gi,
    '$1[REDACTED]',
  );
  out = out.replace(/(\bBearer\s+)[A-Za-z0-9._~+/=-]+/gi, '$1[REDACTED]');
  out = out.replace(/\bya29\.[A-Za-z0-9._~+/=-]+/gi, '[REDACTED]');
  out = out.replace(
    /([?&](?:access_token|refresh_token|id_token|client_secret|code|token|csrf_token|api_key|key)=)([^&\s'"#<>]+)/gi,
    '$1[REDACTED]',
  );
  out = out.replace(
    /"(access_token|refresh_token|id_token|client_secret|api_key|private_key|authorization|token|password|secret)"\s*:\s*"(?:\\.|[^"\\])*"/gi,
    '"$1":"[REDACTED]"',
  );
  return out;
}

const SYSTEM_ERROR_CODES = new Set([
  'EACCES', 'EPERM', 'EBUSY', 'EEXIST', 'ENOENT', 'EISDIR', 'ENOTDIR', 'ENOTEMPTY', 'ELOOP',
  'ENOSPC', 'EMFILE', 'EIO', 'EROFS', 'EPIPE', 'ECONNRESET', 'ECONNREFUSED', 'ETIMEDOUT',
]);
const SYSTEM_CALLS = new Set([
  'open', 'read', 'write', 'rename', 'unlink', 'chmod', 'mkdir', 'rmdir', 'stat', 'lstat',
  'close', 'connect', 'spawn', 'kill',
]);

/** Use a static operation label. Even Error.message can contain entire RPC or JSON payloads. */
export function reportError(scope: string, error: unknown): void {
  try {
    let detail = 'unknown error';
    if (error instanceof LgsvrError) {
      const { code, httpStatus } = error;
      if (code === 'canceled') return;
      detail = LGSVR_ERROR_CODE_SET.has(code) ? 'LgsvrError ' + code : 'LgsvrError';
      if (httpStatus !== undefined && Number.isInteger(httpStatus) && httpStatus >= 100 && httpStatus <= 599) {
        detail += ' HTTP ' + httpStatus;
      }
    } else if (error instanceof Error) {
      const { name, code, syscall } = error as NodeJS.ErrnoException;
      if (name === 'AbortError' || code === 'ABORT_ERR') return;
      detail = ['TypeError', 'SyntaxError', 'RangeError', 'ReferenceError'].includes(name) ? name : 'Error';
      if (code && SYSTEM_ERROR_CODES.has(code)) detail += ' ' + code;
      if (syscall && SYSTEM_CALLS.has(syscall)) detail += ' ' + syscall;
    }
    console.error(`[pi-agy-lgsvr] ${redactSecrets(scope)}: ${detail}`);
  } catch {
    // A hostile thrown value or broken stderr must not interrupt recovery.
  }
}

// ---------------------------------------------------------------------------
// Shared Utilities & Defaults
// ---------------------------------------------------------------------------

export const DEFAULT_CONTEXT_WINDOW = 1_000_000;
export const DEFAULT_MAX_OUTPUT_TOKENS = 65_536;

export function isPlainRecord(value: unknown): value is Record<string, unknown> {
  if (typeof value !== 'object' || value === null) {
    return false;
  }
  const proto: unknown = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}

export function getEnvCaseInsensitive(env: NodeJS.ProcessEnv, key: string): string | undefined {
  const upper = key.toUpperCase();
  for (const [entryKey, value] of Object.entries(env)) {
    if (entryKey.toUpperCase() === upper) {
      return value;
    }
  }
  return undefined;
}

// ---------------------------------------------------------------------------
// Required Doorstop Mods (22 Cascade-Engine Mods, Spec §3.3)
// ---------------------------------------------------------------------------

export const REQUIRED_MOD_NAMES = [
  'allow-midturn-fork',
  'context-1m',
  'no-builtin-tools',
  'no-checkpoint',
  'no-customization-truncation',
  'no-default-prompt',
  'no-dynamic-reminders',
  'no-fork-notice',
  'no-lazy-mcp',
  'no-mcp-desc-prefix',
  'no-mcp-prefix',
  'no-mcp-timeout',
  'no-restart-notice',
  'no-retry-notices',
  'no-settings-change',
  'no-sonar-monitoring',
  'no-step-truncation',
  'no-tool-output-truncation',
  'no-tool-summary',
  'no-tool-timestamp',
  'parallel-mcp-tools',
  'pre-stream-api-retry',
] as const;

export type RequiredModName = (typeof REQUIRED_MOD_NAMES)[number];

export interface DoorstopPreflightResult {
  commandPath: string;
  binDir: string;
  dbghelpPath: string;
  modsDir: string;
  modFiles: Record<RequiredModName, string>;
}

// ---------------------------------------------------------------------------
// Configuration & Process Lifecycle Contracts
// ---------------------------------------------------------------------------

/**
 * Production runtime configuration.
 * Intentionally contains NO `requireDoorstop` disable toggle (Spec §1, §2.2).
 */
export interface LgsvrConfig {
  readonly command?: string;
  readonly isolatedHome?: string;
  readonly startupTimeoutMs: number;
  readonly unaryTimeoutMs: number;
  readonly cancelTimeoutMs: number;
  readonly quotaTtlMs: number;
  readonly idleSessionTtlMs: number;
  readonly maxLiveSessions: number;
  readonly maxParallelTools: number;
  readonly microSettleMs: number;
  readonly sseKeepaliveMs: number;
  readonly maxFrameBytes: number;
  readonly maxMcpBodyBytes: number;
  readonly longDecodeContinuations: number;
  readonly turnInactivityTimeoutMs: number;
  readonly cloudCodeEndpoint: string;
  readonly apiServerUrl: string;
  readonly ideVersion: string;
}

export type LgsvrConfigInput = Partial<LgsvrConfig>;

export const DEFAULT_CONFIG: LgsvrConfig = {
  startupTimeoutMs: 15_000,
  unaryTimeoutMs: 30_000,
  cancelTimeoutMs: 5_000,
  quotaTtlMs: 120_000,
  idleSessionTtlMs: 1_800_000,
  maxLiveSessions: 64,
  maxParallelTools: 16,
  microSettleMs: 40,
  sseKeepaliveMs: 15_000,
  maxFrameBytes: 16 * 1024 * 1024,
  maxMcpBodyBytes: 8 * 1024 * 1024,
  longDecodeContinuations: 3,
  turnInactivityTimeoutMs: 300_000,
  cloudCodeEndpoint: 'https://daily-cloudcode-pa.googleapis.com',
  apiServerUrl: 'https://generativelanguage.googleapis.com',
  ideVersion: '2.40.0',
};

export const MAX_TIMEOUT_MS = 2_147_483_647;

export function normalizeMaxParallelTools(raw: number | undefined): number {
  return typeof raw === 'number' && Number.isFinite(raw)
    ? Math.min(64, Math.max(1, Math.trunc(raw)))
    : DEFAULT_CONFIG.maxParallelTools;
}

function normalizePositiveInt(
  raw: number | undefined,
  fallback: number,
  max?: number,
): number {
  if (typeof raw !== 'number' || !Number.isFinite(raw)) {
    return fallback;
  }
  const truncated = Math.trunc(raw);
  if (truncated <= 0) {
    return fallback;
  }
  return max !== undefined ? Math.min(max, truncated) : truncated;
}

function normalizeNonNegativeInt(
  raw: number | undefined,
  fallback: number,
  max?: number,
): number {
  if (typeof raw !== 'number' || !Number.isFinite(raw) || raw < 0) {
    return fallback;
  }
  const truncated = Math.trunc(raw);
  const normalized = truncated === 0 ? 0 : truncated;
  return max !== undefined ? Math.min(max, normalized) : normalized;
}

export function resolveConfig(input?: LgsvrConfigInput): LgsvrConfig {
  if (!input) {
    return DEFAULT_CONFIG;
  }
  const startupTimeoutMs = normalizePositiveInt(
    input.startupTimeoutMs,
    DEFAULT_CONFIG.startupTimeoutMs,
    MAX_TIMEOUT_MS,
  );
  const unaryTimeoutMs = normalizePositiveInt(
    input.unaryTimeoutMs,
    DEFAULT_CONFIG.unaryTimeoutMs,
    MAX_TIMEOUT_MS,
  );
  const cancelTimeoutMs = normalizePositiveInt(
    input.cancelTimeoutMs,
    DEFAULT_CONFIG.cancelTimeoutMs,
    MAX_TIMEOUT_MS,
  );
  const quotaTtlMs = normalizeNonNegativeInt(input.quotaTtlMs, DEFAULT_CONFIG.quotaTtlMs);
  const idleSessionTtlMs = normalizeNonNegativeInt(
    input.idleSessionTtlMs,
    DEFAULT_CONFIG.idleSessionTtlMs,
  );
  const rawMaxLiveSessions = input.maxLiveSessions;
  const maxLiveSessions =
    typeof rawMaxLiveSessions === 'number' && Number.isFinite(rawMaxLiveSessions)
      ? Math.min(256, Math.max(1, Math.trunc(rawMaxLiveSessions)))
      : DEFAULT_CONFIG.maxLiveSessions;
  const maxParallelTools = normalizeMaxParallelTools(input.maxParallelTools);
  const microSettleMs = normalizeNonNegativeInt(
    input.microSettleMs,
    DEFAULT_CONFIG.microSettleMs,
    MAX_TIMEOUT_MS,
  );
  const sseKeepaliveMs = normalizeNonNegativeInt(
    input.sseKeepaliveMs,
    DEFAULT_CONFIG.sseKeepaliveMs,
    MAX_TIMEOUT_MS,
  );
  const maxFrameBytes = normalizePositiveInt(input.maxFrameBytes, DEFAULT_CONFIG.maxFrameBytes);
  const maxMcpBodyBytes = normalizePositiveInt(
    input.maxMcpBodyBytes,
    DEFAULT_CONFIG.maxMcpBodyBytes,
  );
  const rawContinuations = input.longDecodeContinuations;
  const longDecodeContinuations =
    typeof rawContinuations === 'number' && Number.isFinite(rawContinuations)
      ? Math.min(10, Math.max(0, Math.trunc(rawContinuations)))
      : DEFAULT_CONFIG.longDecodeContinuations;
  const rawInactivity = input.turnInactivityTimeoutMs;
  const turnInactivityTimeoutMs =
    typeof rawInactivity === 'number' && Number.isFinite(rawInactivity)
      ? Math.min(MAX_TIMEOUT_MS, Math.max(0, Math.trunc(rawInactivity)))
      : DEFAULT_CONFIG.turnInactivityTimeoutMs;
  const definedInput: LgsvrConfigInput = Object.fromEntries(
    Object.entries(input).filter(([, value]) => value !== undefined),
  ) as LgsvrConfigInput;
  return {
    ...DEFAULT_CONFIG,
    ...definedInput,
    startupTimeoutMs,
    unaryTimeoutMs,
    cancelTimeoutMs,
    quotaTtlMs,
    idleSessionTtlMs,
    maxLiveSessions,
    maxParallelTools,
    microSettleMs,
    sseKeepaliveMs,
    maxFrameBytes,
    maxMcpBodyBytes,
    longDecodeContinuations,
    turnInactivityTimeoutMs,
  };
}

export interface ServerHandle {
  baseUrl: string;
  csrfToken: string;
  /** Resolved --gemini_dir when backed by a persistent locked isolatedHome; undefined for minimal test fakes. */
  readonly persistentHomeDir?: string;
  onExit(cb: (code: number | null, signal: NodeJS.Signals | null) => void): void;
  dispose(): Promise<void>;
}

/**
 * Offline test-only host injection hook (Spec §1, §3.8).
 * Never read from environment variables or public config files.
 * @internal
 */
export interface TestHostOverrides {
  /** Optional custom server starter for offline fake-server and process-lifecycle tests; bypasses ServerProcess & doorstop. */
  startServer?: (mcpUrl: string, mcpToken: string) => Promise<ServerHandle>;
}

// ---------------------------------------------------------------------------
// Connect-RPC Wire DTOs (11 LanguageServerService RPCs, Spec §3.1)
// ---------------------------------------------------------------------------

export type EmptyObject = Record<string, never>;

// 1. GetAuthStatus
export type GetAuthStatusRequest = EmptyObject;

export interface GetAuthStatusResponse {
  authResult?: {
    hasValidAuth?: boolean;
    uiMessage?: string;
    generalError?: Record<string, unknown>;
    ineligible?: Record<string, unknown>;
    verificationRequired?: Record<string, unknown>;
    tosViolation?: Record<string, unknown>;
    projectRequired?: Record<string, unknown>;
    headlessAuthRequired?: Record<string, unknown>;
    licenseRequired?: Record<string, unknown>;
  };
}

// 2. GetAvailableModels
export type GetAvailableModelsRequest = EmptyObject;

export interface WireQuotaInfo {
  remainingFraction?: number;
  resetTime?: string;
}

export interface WireAvailableModel {
  displayName?: string;
  model?: string;
  maxTokens?: number;
  maxOutputTokens?: number;
  supportsImages?: boolean;
  supportsThinking?: boolean;
  thinkingLevel?: string;
  quotaInfo?: WireQuotaInfo;
}

export interface GetAvailableModelsResponse {
  response?: {
    models?: Record<string, WireAvailableModel>;
  };
}

// 3. RefreshMcpServers
export interface RefreshMcpServersRequest {
  shallow?: boolean;
  serverName?: string;
}

export type RefreshMcpServersResponse = EmptyObject;

// 4. StartCascade
export interface StartCascadeRequest {
  source: 1;
  requestedModel: string;
}

export interface StartCascadeResponse {
  cascadeId: string;
}

// 5. SendUserCascadeMessage
export interface CascadeMediaItem {
  mimeType: string;
  inlineData: string;
}

export interface CascadePromptSection {
  title: string;
  content: string;
}

export interface PromptSectionCustomizationConfig {
  appendPromptSections: CascadePromptSection[];
}

export type AutoInteractionBehavior =
  | 'AUTO_INTERACTION_BEHAVIOR_UNSPECIFIED'
  | 'AUTO_INTERACTION_BEHAVIOR_ALLOW_ALL'
  | 'AUTO_INTERACTION_BEHAVIOR_DENY_ALL'
  | (string & {});

export interface CascadeToolConfig {
  autoInteractionBehavior?: AutoInteractionBehavior;
}

export interface CascadeExecutorConfig {
  maxParallelTools?: number;
}

export type MessageDeliveryStrategy =
  | 'MESSAGE_DELIVERY_STRATEGY_UNSPECIFIED'
  | 'MESSAGE_DELIVERY_STRATEGY_NEXT_INVOCATION'
  | 'MESSAGE_DELIVERY_STRATEGY_WHEN_IDLE'
  | (string & {});

export interface SendUserCascadeMessageRequest {
  cascadeId: string;
  items: Array<{ text: string }>;
  media?: CascadeMediaItem[];
  deliveryStrategy?: MessageDeliveryStrategy;
  cascadeConfig: {
    plannerConfig: {
      requestedModel: {
        model: string;
      };
      toolConfig?: CascadeToolConfig;
      promptSectionCustomizationConfig?: PromptSectionCustomizationConfig;
    };
    executorConfig?: CascadeExecutorConfig;
  };
  blocking: false;
}

export type SendUserCascadeMessageResponse = EmptyObject;

// 6. StreamAgentStateUpdates
export interface StreamAgentStateUpdatesRequest {
  conversationId: string;
  subscriberId: string;
}

export type CascadeRunStatus =
  | 'CASCADE_RUN_STATUS_UNSPECIFIED'
  | 'CASCADE_RUN_STATUS_IDLE'
  | 'CASCADE_RUN_STATUS_RUNNING'
  | 'CASCADE_RUN_STATUS_CANCELING'
  | 'CASCADE_RUN_STATUS_WAITING_FOR_USER'
  | (string & {});

export type CortexStepStatus =
  | 'CORTEX_STEP_STATUS_UNSPECIFIED'
  | 'CORTEX_STEP_STATUS_GENERATING'
  | 'CORTEX_STEP_STATUS_PENDING'
  | 'CORTEX_STEP_STATUS_RUNNING'
  | 'CORTEX_STEP_STATUS_WAITING'
  | 'CORTEX_STEP_STATUS_DONE'
  | 'CORTEX_STEP_STATUS_ERROR'
  | 'CORTEX_STEP_STATUS_CANCELED'
  | (string & {});

export type CortexStepType =
  | 'CORTEX_STEP_TYPE_USER_INPUT'
  | 'CORTEX_STEP_TYPE_PLANNER_RESPONSE'
  | 'CORTEX_STEP_TYPE_MCP_TOOL'
  | 'CORTEX_STEP_TYPE_GENERIC'
  | 'CORTEX_STEP_TYPE_ERROR_MESSAGE'
  | (string & {});

export interface CortexToolCall {
  id: string;
  name: string;
  argumentsJson?: string;
}

export interface CortexStepUsage {
  inputTokens?: number | string;
  outputTokens?: number | string;
  cacheReadTokens?: number | string;
  cacheCreationTokens?: number | string;
  thinkingOutputTokens?: number | string;
  responseOutputTokens?: number | string;
}

export interface CortexStep {
  type?: CortexStepType;
  status?: CortexStepStatus;
  metadata?: {
    generatorModel?: string;
    usage?: CortexStepUsage;
  };
  plannerResponse?: {
    thinking?: string;
    response?: string;
    modifiedResponse?: string;
    toolCalls?: CortexToolCall[];
    stopReason?: string;
  };
  mcpTool?: {
    toolCall?: CortexToolCall;
    serverName?: string;
    toolName?: string;
    argumentsJson?: string;
    resultString?: string;
    isError?: boolean;
  };
  errorMessage?: {
    error?: {
      userErrorMessage?: string;
      shortError?: string;
      fullError?: string;
      errorCode?: string | number;
    };
    message?: string;
  };
}

export interface StreamAgentStateUpdatesResponse {
  update?: {
    status?: CascadeRunStatus;
    mainTrajectoryUpdate?: {
      stepsUpdate?: {
        indices?: number[];
        steps?: CortexStep[];
      };
    };
  };
}

// 7. GetCascadeTrajectorySteps
export interface GetCascadeTrajectoryStepsRequest {
  cascadeId: string;
  stepOffset?: number;
}

export interface GetCascadeTrajectoryStepsResponse {
  steps?: CortexStep[];
}

// 8. GetCascadeTrajectoryGeneratorMetadata
export interface GetCascadeTrajectoryGeneratorMetadataRequest {
  cascadeId: string;
}

export type TruncationReason =
  | 'TRUNCATION_REASON_UNSPECIFIED'
  | 'TRUNCATION_REASON_PROMPT_CACHE_TTL_EXPIRED'
  | 'TRUNCATION_REASON_MAX_TOKEN_LIMIT'
  | (string & {})
  | number;

export interface ContextWindowMetadata {
  estimatedTokensUsed?: number;
  truncationReason?: TruncationReason;
  maxContextTokens?: number;
}

export interface ChatStartMetadata {
  startStepIndex?: number;
  checkpointIndex?: number;
  stepsCoveredByCheckpoint?: readonly number[];
  contextWindowMetadata?: ContextWindowMetadata;
}

export interface GeneratorMetadataEntry {
  chatModel?: {
    usage?: CortexStepUsage;
    chatStartMetadata?: ChatStartMetadata;
  };
}

export interface GetCascadeTrajectoryGeneratorMetadataResponse {
  generatorMetadata?: GeneratorMetadataEntry[];
}

// 9. CancelCascadeInvocation
export interface CancelCascadeInvocationRequest {
  cascadeId: string;
}

export type CancelCascadeInvocationResponse = EmptyObject;

// 10. ForkConversation
export interface ForkConversationRequest {
  sourceCascadeId: string;
  forkAtStepIndex: number;
}

export interface ForkConversationResponse {
  newCascadeId: string;
  forkedAtStepIndex?: number;
}

// 11. DeleteCascadeTrajectory
export interface DeleteCascadeTrajectoryRequest {
  cascadeId: string;
}

export type DeleteCascadeTrajectoryResponse = EmptyObject;

// ---------------------------------------------------------------------------
// Catalog & Quota Domain Types
// ---------------------------------------------------------------------------

export type ThinkingLevelName = 'minimal' | 'low' | 'medium' | 'high' | 'xhigh' | 'max';

export const THINKING_LEVEL_ORDER: readonly ThinkingLevelName[] = [
  'minimal',
  'low',
  'medium',
  'high',
  'xhigh',
  'max',
];

export type QuotaDisplayMode = 'remaining' | 'used';

export interface QuotaStatusPill {
  readonly text: string;
  readonly level: 'normal' | 'warning' | 'error';
  readonly remainingPct: number;
}

export interface ModelQuotaInfo {
  remainingFraction: number;
  resetTime?: string;
}

export interface CatalogModel {
  id: string;
  modelEnum: string;
  name: string;
  contextWindow: number;
  maxOutputTokens: number;
  supportsImages: boolean;
  supportsThinking: boolean;
  thinkingLevel?: string;
  effortVariants?: Partial<Record<ThinkingLevelName, string>>;
  defaultEffort?: ThinkingLevelName;
  rawVariantsById?: Readonly<Record<string, { tier: ThinkingLevelName; modelEnum: string }>>;
  quota?: ModelQuotaInfo;
}

// ---------------------------------------------------------------------------
// MCP Bridge Types (Spec §3.4)
// ---------------------------------------------------------------------------

export interface PiToolDef {
  name: string;
  description?: string;
  inputSchema: Record<string, unknown>;
}

export type McpToolContentItem =
  | { type: 'text'; text: string }
  | { type: 'image'; data: string; mimeType: string };

export interface McpToolResult {
  content: McpToolContentItem[];
  isError?: boolean;
}

export type McpToolCallHandler = (
  name: string,
  args: Record<string, unknown>,
  signal: AbortSignal,
) => Promise<McpToolResult>;

export interface McpBridge {
  readonly url: string;
  readonly token: string;
  setTools(tools: readonly PiToolDef[]): void;
  registerCascadeHandler(cascadeId: string, handler: McpToolCallHandler): void;
  unregisterCascadeHandler(cascadeId: string): void;
  close(): Promise<void>;
}

// ---------------------------------------------------------------------------
// Turn Coordinator & Session Runtime Types (Spec §3.5, §3.6)
// ---------------------------------------------------------------------------

export interface TurnUsage {
  input: number;
  output: number;
  cacheRead: number;
  cacheWrite: number;
  thinkingOutput?: number;
  totalTokens: number;
}

export interface TurnToolCall {
  id: string;
  name: string;
  arguments: Record<string, unknown>;
}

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

export interface TurnAnchor {
  prefixKeys: string[];
  /** Exclusive step count (`steps.length` after IDLE settle). */
  stepCount: number;
  /** Exclusive generatorMetadata count (`allMeta.length` after IDLE settle). */
  metaCount: number;
}

export interface QueuedCascadeUserMessage {
  text: string;
  media?: readonly CascadeMediaItem[];
}

export interface CancelTurnResult {
  readonly settledIdle: boolean;
  readonly finalStepCount?: number;
  readonly finalMetaCount?: number;
  readonly lastStepType?: CortexStepType;
  readonly lastStepStatus?: CortexStepStatus;
  readonly deltaSteps?: readonly CortexStep[];
  readonly resumePlannerStepIndex?: number;
}

export interface ActiveTurnHandle {
  readonly cascadeId: string;
  readonly parkedCallCount: number;
  readonly parkedCallIds: readonly string[];
  readonly resumedParkedCallsInCurrentPhase: boolean;
  readonly activePlannerStepIndex: number;
  readonly phaseMetaWatermark: number;
  readonly settledDeltaSteps: readonly CortexStep[] | undefined;
  readonly silentTruncationDetected: boolean;
  expectedPreToolPrefixKeys: string[];
  handleToolCall: McpToolCallHandler;
  noteShortCircuitedToolCall(rawName: string, rawArgs: Record<string, unknown>): void;
  resumeWithToolResults(
    results: ReadonlyMap<string, McpToolResult>,
    signal?: AbortSignal,
    queuedUserMessages?: readonly QueuedCascadeUserMessage[],
  ): AsyncIterable<TurnEvent>;
  cancel(options?: { skipRpc?: boolean }): Promise<void>;
  cancelAndSettle(options?: { timeoutMs?: number }): Promise<CancelTurnResult>;
}

export interface CascadeSession {
  sessionId: string;
  cascadeId: string;
  modelId: string;
  modelEnum: string;
  dirty: boolean;
  verified: boolean;
  lastStepCount: number;
  lastMetaCount: number;
  turnAnchors: TurnAnchor[];
  toolsetDigest: string;
  allowedTools: Map<string, PiToolDef>;
  activeTurn: ActiveTurnHandle | null;
  lastUsedAt: number;
}

export interface NormalizedUserMessage {
  role: 'user';
  text: string;
  images: CascadeMediaItem[];
  systemUpdate?: boolean;
}

export interface NormalizedAssistantMessage {
  role: 'assistant';
  text: string;
  thinking: string;
  toolCalls: TurnToolCall[];
}

export interface NormalizedToolResultMessage {
  role: 'toolResult';
  toolCallId: string;
  toolName: string;
  content: McpToolContentItem[];
  isError: boolean;
}

export type NormalizedMessage =
  | NormalizedUserMessage
  | NormalizedAssistantMessage
  | NormalizedToolResultMessage;

export interface RuntimeTurnRequest {
  sessionId?: string;
  ephemeral: boolean;
  modelId: string;
  reasoningEffort?: string;
  systemPrompt: string;
  tools: readonly PiToolDef[];
  messages: readonly NormalizedMessage[];
  signal?: AbortSignal;
}

// ---------------------------------------------------------------------------
// Shared Runtime & Daemon Contracts (Spec §3.1)
// ---------------------------------------------------------------------------

export interface RuntimeQuotaResult {
  readonly models: CatalogModel[];
  readonly summary: string;
  readonly level: 'info' | 'warning' | 'error';
}

export interface RuntimeSessionStatus {
  sessionId: string;
  cascadeId: string;
  modelId: string;
  dirty: boolean;
  lastStepCount: number;
  anchorCount: number;
  hasActiveTurn: boolean;
  parkedCallCount: number;
  lastUsedAt: number;
}

export interface RuntimeStatus {
  running: boolean;
  disposed: boolean;
  mcpUrl: string | null;
  serverBaseUrl: string | null;
  liveSessionCount: number;
  parkedSessionCount: number;
  activeTurnCount: number;
  cachedModelCount: number;
  sessions: RuntimeSessionStatus[];
  readonly daemon?: {
    readonly pid: number;
    readonly port: number;
    readonly buildHash: string;
    readonly leaseCount: number;
    readonly toolsetKey: string;
    readonly activeDaemonCount?: number;
  };
}

export interface SerializedLgsvrError {
  readonly code: LgsvrErrorCode;
  readonly message: string;
  readonly httpStatus?: number;
  readonly retryable: boolean;
}

export interface DaemonDiscoveryRecord {
  readonly version: 1;
  readonly pid: number;
  readonly port: number;
  readonly token: string;
  readonly buildHash: string;
  readonly commandPath: string;
  readonly toolsetKey: string;
  readonly toolsetDigest: string;
  readonly startedAt: number;
}

export interface RuntimeLike {
  getStatus(): RuntimeStatus;
  refreshStatus?(): Promise<RuntimeStatus>;
  peekCachedModels(): CatalogModel[];
  onModelsChanged(listener: (models: readonly CatalogModel[]) => void): () => void;
  listModels(options?: { force?: boolean; signal?: AbortSignal }): Promise<CatalogModel[]>;
  getQuota(options?: {
    force?: boolean;
    mode?: QuotaDisplayMode;
    signal?: AbortSignal;
  }): Promise<RuntimeQuotaResult>;
  getQuotaStatusPill(modelId: string, mode?: QuotaDisplayMode): QuotaStatusPill | null;
  getQuotaDisplayMode(): QuotaDisplayMode;
  setQuotaDisplayMode(mode: QuotaDisplayMode): void;
  teardownSessionTurn(sessionId: string): Promise<void>;
  resetSession(sessionId?: string): Promise<void>;
  runTurn(request: RuntimeTurnRequest): AsyncGenerator<TurnEvent, void, undefined>;
  dispose(): Promise<void>;
}
