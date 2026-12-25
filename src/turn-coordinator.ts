/// <reference types="node" />

/**
 * L2 single-turn state machine, batch parking coordinator, stream filter,
 * occupancy usage calculator, and error classifier (Spec §3.5).
 *
 * Owns one active Cascade turn (its live `StreamAgentStateUpdates` stream and
 * suspended `parkedCalls` across Pi's tool-execution yield/resume cycle).
 *
 * Strictly L2: depends only on `./types.ts`, `./connect-client.ts`, and Node
 * built-in modules. Zero `./mcp-bridge.ts` imports, zero `@earendil-works/*`
 * imports, and zero awareness of L3 synthetic tool routing.
 */

import { randomUUID } from 'node:crypto';
import { fetchTrajectoryStepsFrom } from './connect-client.ts';
import type {
  ConnectCallOptions,
  ConnectClient,
  ConnectStreamOptions,
} from './connect-client.ts';
import {
  DEFAULT_CONFIG,
  LgsvrError,
  MAX_TIMEOUT_MS,
  normalizeMaxParallelTools,
  redactSecrets,
  reportError,
} from './types.ts';
import type {
  ActiveTurnHandle,
  CancelTurnResult,
  CascadeMediaItem,
  CortexStep,
  CortexStepUsage,
  CortexToolCall,
  GeneratorMetadataEntry,
  LgsvrErrorCode,
  McpToolCallHandler,
  McpToolResult,
  MessageDeliveryStrategy,
  QueuedCascadeUserMessage,
  SendUserCascadeMessageRequest,
  StreamAgentStateUpdatesResponse,
  TurnEvent,
  TurnToolCall,
  TurnUsage,
} from './types.ts';

const SYSTEM_MESSAGE_MARKER = 'The following is a <SYSTEM_MESSAGE>';
const SYSTEM_MESSAGE_CLOSE = '</SYSTEM_MESSAGE>';
const MAX_SYSTEM_MESSAGE_HOLDBACK_BYTES = 8_192;
const NATIVE_SYSTEM_PROMPT_SECTION_TITLE = 'acp_system_prompt';
const DEFAULT_CANCEL_SETTLE_TIMEOUT_MS = 2_000;

export type TurnCoordinatorClient = Pick<
  ConnectClient,
  | 'sendUserCascadeMessage'
  | 'streamAgentStateUpdates'
  | 'getCascadeTrajectorySteps'
  | 'getCascadeTrajectoryGeneratorMetadata'
  | 'cancelCascadeInvocation'
>;

export interface TurnCoordinatorOptions {
  client: TurnCoordinatorClient;
  cascadeId: string;
  baselineStepCount: number;
  baselineMetaCount?: number;
  expectedPreToolPrefixKeys?: readonly string[];
  maxParallelTools?: number;
  microSettleMs?: number;
  cancelTimeoutMs?: number;
  inactivityTimeoutMs?: number;
  allowEmptyOutput?: boolean;
  settleCancelOnAbort?: boolean;
  subscriberId?: string;
}

export interface StartTurnParams {
  items: Array<{ text: string }>;
  media?: CascadeMediaItem[];
  modelEnum: string;
  systemPrompt?: string;
  signal?: AbortSignal;
}

export interface CascadeErrorInput {
  errorCode?: string | number;
  httpStatus?: number;
  userErrorMessage?: string;
  shortError?: string;
  fullError?: string;
  message?: string;
  fallbackCode?: LgsvrErrorCode;
  cause?: unknown;
}

interface EmittedLengths {
  text: number;
  thinking: number;
  releasedMarkerOffsets: Set<number>;
}

interface PendingShortCircuit {
  name: string;
  canonicalArgs: string;
}

interface ExpectedToolCall {
  readonly orderIndex: number;
  readonly call: CortexToolCall;
}

interface ResolvedToolStep {
  readonly toolCallId?: string;
  readonly orderIndex?: number;
}

interface TrackedMcpStep {
  status: string;
  toolCallId?: string;
}

interface StepRetirementContext {
  readonly contiguousLayout: boolean;
  readonly terminalIndices?: ReadonlySet<number>;
  readonly terminalToolCallIds?: ReadonlySet<string>;
  readonly allowPreRetireUnobserved?: boolean;
}

interface UncorrelatedCall {
  name: string;
  args: Record<string, unknown>;
  canonicalArgs: string;
  signal: AbortSignal;
  resolve: (result: McpToolResult) => void;
  reject: (err: unknown) => void;
  onAbort: () => void;
  settled: boolean;
}

interface ParkedCall {
  toolCallId: string;
  orderIndex: number | undefined;
  name: string;
  args: Record<string, unknown>;
  signal: AbortSignal;
  resolve: (result: McpToolResult) => void;
  reject: (err: unknown) => void;
  onAbort: () => void;
  settled: boolean;
}

/**
 * Produces deterministic canonical JSON with recursively sorted object keys
 * for out-of-order tool call correlation.
 */
export function stableCanonicalJson(value: unknown): string {
  if (value === null || typeof value !== 'object') {
    return JSON.stringify(value) ?? 'null';
  }
  if (Array.isArray(value)) {
    return `[${value.map((item) => stableCanonicalJson(item)).join(',')}]`;
  }
  const record = value as Record<string, unknown>;
  const keys = Object.keys(record)
    .filter((key) => record[key] !== undefined)
    .sort();
  const parts = keys.map(
    (key) => `${JSON.stringify(key)}:${stableCanonicalJson(record[key])}`,
  );
  return `{${parts.join(',')}}`;
}

function canonicalizeArgumentsJson(argumentsJson: string | undefined): string {
  if (!argumentsJson || argumentsJson.trim().length === 0) {
    return '{}';
  }
  try {
    const parsed: unknown = JSON.parse(argumentsJson);
    return stableCanonicalJson(parsed);
  } catch {
    return argumentsJson.trim();
  }
}

function parseTokenCount(raw: number | string | undefined): number {
  if (typeof raw === 'number') {
    return Number.isFinite(raw) && raw > 0 ? Math.floor(raw) : 0;
  }
  if (typeof raw === 'string' && raw.trim().length > 0) {
    const parsed = Number(raw);
    return Number.isFinite(parsed) && parsed > 0 ? Math.floor(parsed) : 0;
  }
  return 0;
}

/**
 * Computes per-turn usage from a turn's new usage entries (Spec §3.5 item 4):
 * - Prompt occupancy (`input`, `cacheRead`, `cacheWrite`) comes from the FINAL
 *   entry in the turn slice (preventing O(N^2) cumulative inflation).
 * - Generated tokens (`output`, `thinkingOutput`) sum across all entries in the slice.
 */
export function computeTurnUsage(usages: readonly CortexStepUsage[]): TurnUsage {
  if (usages.length === 0) {
    return {
      input: 0,
      output: 0,
      cacheRead: 0,
      cacheWrite: 0,
      totalTokens: 0,
    };
  }

  const finalEntry = usages[usages.length - 1]!;
  const input = parseTokenCount(finalEntry.inputTokens);
  const cacheRead = parseTokenCount(finalEntry.cacheReadTokens);
  const cacheWrite = parseTokenCount(finalEntry.cacheCreationTokens);

  let output = 0;
  let thinkingOutput = 0;

  for (const u of usages) {
    const directOutput = parseTokenCount(u.outputTokens);
    const thinking = parseTokenCount(u.thinkingOutputTokens);
    const responseOut = parseTokenCount(u.responseOutputTokens);
    output += directOutput > 0 ? directOutput : responseOut + thinking;
    thinkingOutput += thinking;
  }

  const totalTokens = input + output + cacheRead + cacheWrite;
  if (thinkingOutput > 0) {
    return { input, output, cacheRead, cacheWrite, thinkingOutput, totalTokens };
  }
  return { input, output, cacheRead, cacheWrite, totalTokens };
}

const SILENT_CONTEXT_TRUNCATION_PREFIX =
  'Upstream language_server silently truncated conversation history';

function parseOptionalFiniteNumber(value: unknown): number | undefined {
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

function isActiveTruncationReason(reason: unknown): boolean {
  if (typeof reason === 'number') {
    return Number.isFinite(reason) && reason > 0;
  }
  if (typeof reason === 'string') {
    const trimmed = reason.trim();
    if (trimmed.length === 0 || trimmed === 'TRUNCATION_REASON_UNSPECIFIED') {
      return false;
    }
    const parsedNum = parseOptionalFiniteNumber(trimmed);
    if (parsedNum !== undefined) {
      return parsedNum > 0;
    }
    return true;
  }
  return false;
}

export function isSilentContextTruncationError(error: unknown): boolean {
  return (
    error instanceof LgsvrError &&
    error.code === 'protocol_error' &&
    error.message.startsWith(SILENT_CONTEXT_TRUNCATION_PREFIX)
  );
}

export function detectSilentContextTruncation(
  entries: readonly GeneratorMetadataEntry[],
): LgsvrError | null {
  for (const entry of entries) {
    if (entry == null || typeof entry !== 'object') {
      continue;
    }
    const startMeta = entry.chatModel?.chatStartMetadata;
    if (startMeta == null || typeof startMeta !== 'object') {
      continue;
    }
    const rawWindowMeta = startMeta.contextWindowMetadata;
    const windowMeta =
      rawWindowMeta != null && typeof rawWindowMeta === 'object' ? rawWindowMeta : undefined;
    const startStep = parseOptionalFiniteNumber(startMeta.startStepIndex);
    const checkpointIdx = parseOptionalFiniteNumber(startMeta.checkpointIndex);
    const coveredStepsCount = Array.isArray(startMeta.stepsCoveredByCheckpoint)
      ? startMeta.stepsCoveredByCheckpoint.length
      : 0;
    const reason = windowMeta?.truncationReason;
    const hasTruncationReason = isActiveTruncationReason(reason);

    const hasStartStep = startStep !== undefined && startStep > 0;
    const hasCheckpoint = checkpointIdx !== undefined && checkpointIdx >= 0;
    const hasCoveredSteps = coveredStepsCount > 0;

    if (!hasStartStep && !hasCheckpoint && !hasCoveredSteps && !hasTruncationReason) {
      continue;
    }

    const details: string[] = [];
    if (hasStartStep) {
      details.push(`startStepIndex=${startStep}`);
    }
    if (hasCheckpoint) {
      details.push(`checkpointIndex=${checkpointIdx}`);
    }
    if (hasCoveredSteps) {
      details.push(`stepsCoveredByCheckpoint=${coveredStepsCount}`);
    }
    if (hasTruncationReason) {
      let formatted: string;
      if (typeof reason === 'string') {
        const redacted = redactSecrets(reason.trim());
        formatted = redacted.length > 128 ? `${redacted.slice(0, 128)}...` : redacted;
      } else {
        formatted = String(reason);
      }
      details.push(`truncationReason=${formatted}`);
    }
    const estimated = parseOptionalFiniteNumber(windowMeta?.estimatedTokensUsed);
    if (estimated !== undefined && estimated >= 0) {
      details.push(`estimatedTokensUsed=${estimated}`);
    }
    const maxCtx = parseOptionalFiniteNumber(windowMeta?.maxContextTokens);
    if (maxCtx !== undefined && maxCtx > 0) {
      details.push(`maxContextTokens=${maxCtx}`);
    }

    return new LgsvrError(
      'protocol_error',
      `${SILENT_CONTEXT_TRUNCATION_PREFIX} (${details.join(', ')}); verify context-1m doorstop patches and resend to replay cleanly`,
      { retryable: false },
    );
  }
  return null;
}

/**
 * Strips regurgitated `The following is a <SYSTEM_MESSAGE>...</SYSTEM_MESSAGE>[ \t]*(?:\r?\n)?`
 * blocks starting only at index `0` or immediately after `\n` (never consuming an
 * already-emitted preceding `\n`), holding back incomplete markers up to `8 KiB`
 * while `!isDone`.
 */
export function stripSystemMessageRegurgitation(
  rawText: string,
  isDone: boolean,
  releasedMarkerOffsets?: Set<number>,
): string {
  if (rawText.length === 0) {
    return '';
  }

  let out = '';
  let pos = 0;

  while (pos < rawText.length) {
    const atLineStart = pos === 0 || rawText.charCodeAt(pos - 1) === 0x0a;

    // Only strip at index 0 or immediately after '\n', and never retroactively
    // strip a marker offset that was already released verbatim after exceeding 8 KiB unclosed.
    if (atLineStart && releasedMarkerOffsets?.has(pos) !== true) {
      const remaining = rawText.length - pos;

      if (remaining < SYSTEM_MESSAGE_MARKER.length) {
        const tail = rawText.slice(pos);
        if (SYSTEM_MESSAGE_MARKER.startsWith(tail)) {
          if (!isDone) {
            break;
          }
          out += tail;
          break;
        }
      } else if (rawText.startsWith(SYSTEM_MESSAGE_MARKER, pos)) {
        const closeIdx = rawText.indexOf(
          SYSTEM_MESSAGE_CLOSE,
          pos + SYSTEM_MESSAGE_MARKER.length,
        );

        if (closeIdx === -1) {
          const unclosed = rawText.slice(pos);
          if (
            !isDone &&
            Buffer.byteLength(unclosed, 'utf8') <= MAX_SYSTEM_MESSAGE_HOLDBACK_BYTES
          ) {
            break;
          }
          // Exceeded 8 KiB holdback cap (or step reached DONE unclosed): record so
          // subsequent frames never retroactively strip already-emitted text.
          releasedMarkerOffsets?.add(pos);
        } else {
          let afterClose = closeIdx + SYSTEM_MESSAGE_CLOSE.length;
          while (afterClose < rawText.length) {
            const ch = rawText.charCodeAt(afterClose);
            if (ch === 0x20 || ch === 0x09) {
              afterClose += 1;
            } else {
              break;
            }
          }

          // Wait one frame at buffer end while !isDone in case trailing spaces or \r?\n follow.
          if (!isDone && afterClose === rawText.length) {
            break;
          }

          if (afterClose < rawText.length && rawText.charCodeAt(afterClose) === 0x0d) {
            if (!isDone && afterClose + 1 === rawText.length) {
              break;
            }
            pos =
              afterClose + 1 < rawText.length && rawText.charCodeAt(afterClose + 1) === 0x0a
                ? afterClose + 2
                : afterClose;
            continue;
          }

          if (afterClose < rawText.length && rawText.charCodeAt(afterClose) === 0x0a) {
            pos = afterClose + 1;
            continue;
          }

          pos = afterClose;
          continue;
        }
      }
    }

    const nextNewline = rawText.indexOf('\n', pos);
    if (nextNewline === -1) {
      out += rawText.slice(pos);
      break;
    }
    out += rawText.slice(pos, nextNewline + 1);
    pos = nextNewline + 1;
  }

  return out;
}

function mapStopReason(raw: string | undefined): 'stop' | 'length' {
  if (!raw) {
    return 'stop';
  }
  const upper = raw.toUpperCase();
  if (upper.includes('MAX_TOKENS') || upper.includes('LENGTH')) {
    return 'length';
  }
  return 'stop';
}

function isTerminalMcpStatus(status: string | undefined): boolean {
  return (
    status === 'CORTEX_STEP_STATUS_DONE' ||
    status === 'CORTEX_STEP_STATUS_ERROR' ||
    status === 'CORTEX_STEP_STATUS_CANCELED'
  );
}

interface ParsedErrorCodes {
  grpcCode?: number;
  httpStatus?: number;
  upperCode?: string;
}

function parseErrorCodes(
  rawCode: string | number | undefined,
  explicitHttpStatus: number | undefined,
): ParsedErrorCodes {
  let grpcCode: number | undefined;
  let httpStatus = explicitHttpStatus;
  let upperCode: string | undefined;

  if (typeof rawCode === 'number' && Number.isFinite(rawCode)) {
    const n = Math.trunc(rawCode);
    if (n >= 100 && n <= 599) {
      httpStatus = httpStatus ?? n;
    } else if (n >= 0 && n <= 16) {
      grpcCode = n;
    }
  } else if (typeof rawCode === 'string') {
    const trimmed = rawCode.trim();
    if (trimmed.length > 0) {
      if (/^\d+$/.test(trimmed)) {
        const n = Number(trimmed);
        if (n >= 100 && n <= 599) {
          httpStatus = httpStatus ?? n;
        } else if (n >= 0 && n <= 16) {
          grpcCode = n;
        }
      } else {
        upperCode = trimmed.toUpperCase();
      }
    }
  }

  return { grpcCode, httpStatus, upperCode };
}

const EXPLICIT_CONTEXT_OVERFLOW_RE =
  /context[_ ](?:window|length|size|limit)|model_context_window_exceeded|prompt (?:is )?too long|prompt exceeds max|request_too_large|decoded body exceeds \d+ bytes|input (?:is )?too long for requested model|input (?:length|token count).*?exceeds|input \(\d+ tokens\) is longer than|maximum (?:context|prompt|allowed input) length|reduce the length of the messages|exceeded model token limit|token limit exceeded|too large for model with \d+ maximum context|range of input length should be|tokens to keep from the initial prompt is greater than/i;

const THROTTLE_WORDING_RE =
  /\b(?:(?:user)?rate[ _-]?limit(?:ed|ing|s|exceeded)?|too many requests|throttl(?:ed|ing)|(?:requests?|tokens?|queries) per (?:minute|second|hour|day)|rpm|rps|tpm|qps|slow[ _-]?down|rate increased too quickly)\b/i;

const HARD_QUOTA_RE =
  /\b(?:insufficient_quota|out of budget|billing|payment required|credit balance|available balance|upgrade your plan|plan limit|GoUsageLimitError|FreeUsageLimitError)\b|subscription_sharing_[a-z_]*limit_exceeded|(?:monthly|daily|weekly|today'?s)\s+(?:[\w.-]+\s+){0,6}?(?:allowance|limit|quota)\b|is not available on the [\w\s.-]+ plan\b|remaining[_ ]?fraction["']?\s*[:=]\s*0(?:\.0+)?\b|(?:resets?|retry|try again)\s+(?:in|after)\s+\d+\s*(?:h|hr|hrs|hours?|d|days?)\b|"code"\s*:\s*"?1308(?![0-9])/i;

const GENERIC_QUOTA_EXHAUSTED_RE =
  /\b(?:quota exceeded|exhausted your quota|quota has been exhausted|usage limit (?:reached|exceeded)|quota limit (?:reached|exceeded))\b/i;

const SHORT_RETRY_HINT_RE =
  /retry[-_ ]?after[:=\s]+(\d+(?:\.\d+)?)\s*(ms|milliseconds?|s|sec|secs|seconds?)?\b|(?:retry|try again)\s+(?:in|after)\s+(\d+(?:\.\d+)?)\s*(ms|milliseconds?|s|sec|secs|seconds?)\b|\b(?:per[ _-]?(?:minute|second)|rpm|rps|tpm|qps|burst|slow[ _-]?down|rate increased too quickly|too many concurrent)\b/i;

const TRANSIENT_RATE_LIMIT_RE =
  /\b(?:429|(?:user)?rate[ _-]?limit(?:ed|ing|s|exceeded)?|too many requests|throttl(?:ed|ing)|(?:requests?|tokens?|queries) per (?:minute|second)|slow[ _-]?down|rate increased too quickly|admission ceiling)\b/i;

const TRANSIENT_UNAVAILABLE_RE =
  /\b(?:overloaded|model is at capacity|at capacity|server_busy|servers are currently busy|currently experiencing high demand|experiencing high traffic|service (?:is )?(?:temporarily )?unavailable|provider (?:is )?temporarily unavailable|temporarily unavailable|deadline[ _-]?exceeded|timed? out|timeout|network issue|network[ _-]?error|ECONNRESET|ECONNREFUSED|ECONNABORTED|ETIMEDOUT|EPIPE|ENOTFOUND|EAI_AGAIN|socket hang up|socket connection was closed|connection (?:reset|closed|lost|refused|aborted|dropped)|other side closed|reset before headers|stream (?:was interrupted|disconnected|ended before)|http\/?2 stream failed|http2 request did not get a response|http2:\s*(?:server sent goaway|response body closed)|client received goaway|stream error:\s*stream id|upstream (?:error|request failed|sse stream failed|stream_read_error|connect)|unable to forward upstream|fetch failed|tls:? handshake|broken pipe|no such host|forcibly closed by the remote host|(?:dial|read|write) tcp[46]?|wsarecv|wsasend)\b|(?:\b|_)(?:model_capacity_exhausted|prefill_queue_overloaded)\b/i;

const AUTH_FAILURE_RE =
  /\b(?:unauthenticated|unauthorized|permission[ _-]?denied|invalid[ _-]?(?:api[ _-]?key|credentials?|auth|oauth|access[ _-]?token)|expired[ _-]?(?:token|credentials?|oauth)|login required|not logged in)\b/i;

const GENERIC_AGENT_EXECUTION_ERROR_RE = /^agent execution terminated due to error\.?$/i;

const MALFORMED_RESPONSE_PREFIX_RE = /^provider stopped with:\s*malformed_response\b/i;

const TRANSIENT_MALFORMED_RESPONSE_RE =
  /\b(?:improperly formatted function call|malformed function call|discarded due to a generation error|discarded due to an unspecified provider stop reason|response stopped due to an unspecified|model output must contain either output text or tool calls|provider stopped with:\s*malformed_response)\b|(?:\b|_)malformed_function_call\b/i;

const STACK_TRACE_MARKER_RE = /\r?\n(?:Wraps:\s*)?\(\d+\)\s+attached stack trace\b/i;
const ECHOED_MALFORMED_CALL_RE =
  /((?:improperly formatted function call|malformed[ _]function[ _]call)\s*:)[\s\S]*$/i;

function stripAttachedStackTrace(text: string): string {
  const match = STACK_TRACE_MARKER_RE.exec(text);
  return match !== null && match.index > 0 ? text.slice(0, match.index).trimEnd() : text;
}

function stripEchoedMalformedCallPayload(text: string): string {
  return text.replace(ECHOED_MALFORMED_CALL_RE, '$1 [omitted]');
}

function hasShortRetryHint(text: string): boolean {
  const match = SHORT_RETRY_HINT_RE.exec(text);
  if (!match) {
    return false;
  }
  const rawVal = match[1] ?? match[3];
  const rawUnit = (match[2] ?? match[4] ?? 's').toLowerCase();
  if (rawVal === undefined) {
    return true;
  }
  const num = Number(rawVal);
  if (!Number.isFinite(num) || num < 0) {
    return false;
  }
  const seconds = rawUnit.startsWith('ms') || rawUnit.startsWith('millisecond') ? num / 1000 : num;
  return seconds <= 300;
}

function withNormalizedPrefix(prefix: string, detail: string): string {
  if (detail.toLowerCase().startsWith(prefix.toLowerCase())) {
    return detail;
  }
  return `${prefix} ${detail}`;
}

/**
 * Classifies Cascade error steps and Connect/transport failures into Spec §3.5
 * error categories with canonical L0 secret redaction.
 */
export function classifyCascadeError(input: CascadeErrorInput | unknown): LgsvrError {
  if (input instanceof LgsvrError) {
    if (
      input.code === 'canceled' ||
      input.code === 'protocol_error' ||
      input.code === 'doorstop_misconfigured'
    ) {
      return new LgsvrError(input.code, redactSecrets(input.message), {
        httpStatus: input.httpStatus,
        retryable: false,
        cause: input.cause,
      });
    }
    if (
      input.code === 'unavailable' &&
      input.retryable &&
      MALFORMED_RESPONSE_PREFIX_RE.test(input.message)
    ) {
      return new LgsvrError('unavailable', redactSecrets(input.message), {
        httpStatus: input.httpStatus,
        retryable: true,
        cause: input.cause,
      });
    }
    return classifyCascadeError({
      httpStatus: input.httpStatus,
      message: input.message,
      fallbackCode: input.code,
      cause: input,
    });
  }

  const normalized: CascadeErrorInput =
    input !== null && typeof input === 'object' && ! (input instanceof Error)
      ? (input as CascadeErrorInput)
      : {
          message: input instanceof Error ? input.message : String(input),
          cause: input,
        };

  const candidates = [
    normalized.userErrorMessage,
    normalized.shortError,
    normalized.message,
    normalized.fullError,
  ]
    .filter((s): s is string => typeof s === 'string' && s.trim().length > 0)
    .map((s) => redactSecrets(s.trim()));

  const rawPrimaryDetail =
    candidates.find((c) => !GENERIC_AGENT_EXECUTION_ERROR_RE.test(c)) ??
    candidates[0] ??
    'Cascade reported an error';
  const primaryDetail = stripAttachedStackTrace(rawPrimaryDetail);
  const { grpcCode, httpStatus, upperCode } = parseErrorCodes(
    normalized.errorCode,
    normalized.httpStatus,
  );

  const combinedParts = candidates.map((c) =>
    stripEchoedMalformedCallPayload(stripAttachedStackTrace(c)),
  );
  if (upperCode !== undefined) {
    combinedParts.push(redactSecrets(upperCode));
  }
  const combined = combinedParts.join(' | ');
  const fallback = normalized.fallbackCode;

  // 0. Canceled
  if (
    grpcCode === 1 ||
    httpStatus === 499 ||
    upperCode?.includes('CANCELED') === true ||
    upperCode?.includes('CANCELLED') === true ||
    fallback === 'canceled'
  ) {
    return new LgsvrError('canceled', primaryDetail, {
      httpStatus,
      retryable: false,
      cause: normalized.cause,
    });
  }

  // 1. Context Window Overflow -> invalid_argument (non-retryable, triggers Pi compaction)
  const isThrottled = THROTTLE_WORDING_RE.test(combined);
  const isOverflow =
    httpStatus === 413 ||
    EXPLICIT_CONTEXT_OVERFLOW_RE.test(combined) ||
    (!isThrottled && /\btoo many tokens\b/i.test(combined));
  if (isOverflow) {
    return new LgsvrError(
      'invalid_argument',
      withNormalizedPrefix('context window exceeded:', primaryDetail),
      {
        httpStatus,
        retryable: false,
        cause: normalized.cause,
      },
    );
  }

  // 2. Hard Quota / Plan / Billing Exhaustion -> resource_exhausted (non-retryable)
  const shortRetry = hasShortRetryHint(combined);
  const explicitHardQuota = HARD_QUOTA_RE.test(combined);
  const genericQuotaOnly =
    GENERIC_QUOTA_EXHAUSTED_RE.test(combined) &&
    !shortRetry &&
    !TRANSIENT_RATE_LIMIT_RE.test(combined);

  if (explicitHardQuota || genericQuotaOnly) {
    return new LgsvrError(
      'resource_exhausted',
      withNormalizedPrefix('quota exceeded:', primaryDetail),
      {
        httpStatus,
        retryable: false,
        cause: normalized.cause,
      },
    );
  }

  // 3. Transient Rate Limit (429 / RESOURCE_EXHAUSTED / HTTP 403 per-minute burst throttle)
  const isResourceExhaustedCode =
    grpcCode === 8 ||
    httpStatus === 429 ||
    upperCode?.includes('RESOURCE_EXHAUSTED') === true ||
    upperCode?.includes('RATE_LIMIT') === true ||
    upperCode?.includes('QUOTA') === true ||
    fallback === 'resource_exhausted';

  if (
    isResourceExhaustedCode ||
    TRANSIENT_RATE_LIMIT_RE.test(combined) ||
    (GENERIC_QUOTA_EXHAUSTED_RE.test(combined) && shortRetry)
  ) {
    return new LgsvrError(
      'resource_exhausted',
      withNormalizedPrefix('429 rate limit exceeded:', primaryDetail),
      {
        httpStatus: httpStatus ?? 429,
        retryable: true,
        cause: normalized.cause,
      },
    );
  }

  const hasExplicitAuthSignal =
    grpcCode === 16 ||
    grpcCode === 7 ||
    httpStatus === 401 ||
    httpStatus === 403 ||
    upperCode?.includes('UNAUTHENTICATED') === true ||
    upperCode?.includes('PERMISSION_DENIED') === true ||
    fallback === 'unauthenticated' ||
    AUTH_FAILURE_RE.test(combined);

  const isExplicitInvalidArgument =
    grpcCode === 3 ||
    grpcCode === 11 ||
    httpStatus === 400 ||
    upperCode?.includes('INVALID_ARGUMENT') === true ||
    upperCode?.includes('OUT_OF_RANGE') === true;

  const isExplicitNotFoundOrPrecondition =
    grpcCode === 5 ||
    grpcCode === 9 ||
    httpStatus === 404 ||
    httpStatus === 412 ||
    upperCode?.includes('NOT_FOUND') === true ||
    upperCode?.includes('FAILED_PRECONDITION') === true;

  const hasExplicitPermanentClientCode =
    isExplicitInvalidArgument ||
    isExplicitNotFoundOrPrecondition ||
    fallback === 'invalid_argument' ||
    fallback === 'failed_precondition';

  // 3b. Transient OneHarness malformed / discarded model output -> unavailable (retryable)
  if (
    !hasExplicitAuthSignal &&
    !hasExplicitPermanentClientCode &&
    TRANSIENT_MALFORMED_RESPONSE_RE.test(combined)
  ) {
    const message = MALFORMED_RESPONSE_PREFIX_RE.test(primaryDetail)
      ? primaryDetail
      : withNormalizedPrefix('provider stopped with: malformed_response:', primaryDetail);
    return new LgsvrError('unavailable', message, {
      httpStatus,
      retryable: true,
      cause: normalized.cause,
    });
  }

  // 4. Transient Upstream / Capacity / Transport (5xx / Overload / Network)
  const isTransientHttp =
    httpStatus !== undefined &&
    (httpStatus === 408 ||
      httpStatus === 500 ||
      httpStatus === 502 ||
      httpStatus === 503 ||
      httpStatus === 504 ||
      httpStatus === 520 ||
      httpStatus === 524 ||
      httpStatus === 525 ||
      httpStatus === 529);

  if (
    grpcCode === 14 ||
    grpcCode === 4 ||
    isTransientHttp ||
    upperCode?.includes('UNAVAILABLE') === true ||
    upperCode?.includes('DEADLINE_EXCEEDED') === true ||
    upperCode?.includes('OVERLOADED') === true ||
    (!hasExplicitAuthSignal &&
      !hasExplicitPermanentClientCode &&
      (fallback === 'unavailable' || TRANSIENT_UNAVAILABLE_RE.test(combined)))
  ) {
    return new LgsvrError(
      'unavailable',
      withNormalizedPrefix('503 service unavailable:', primaryDetail),
      {
        httpStatus,
        retryable: true,
        cause: normalized.cause,
      },
    );
  }

  // 5. Auth / Permission (401 / 403 / gRPC 16 / 7)
  if (hasExplicitAuthSignal) {
    return new LgsvrError('unauthenticated', primaryDetail, {
      httpStatus,
      retryable: false,
      cause: normalized.cause,
    });
  }

  // 6. Remaining non-retryable permanent errors
  let permanentCode: LgsvrErrorCode = fallback ?? 'internal';
  if (isExplicitInvalidArgument) {
    permanentCode = 'invalid_argument';
  } else if (
    isExplicitNotFoundOrPrecondition ||
    grpcCode === 10 ||
    httpStatus === 409 ||
    upperCode?.includes('ABORTED') === true
  ) {
    permanentCode = 'failed_precondition';
  } else if (grpcCode === 2 || upperCode === 'UNKNOWN') {
    permanentCode = 'unknown';
  } else if (
    grpcCode === 13 ||
    grpcCode === 12 ||
    grpcCode === 15 ||
    upperCode?.includes('INTERNAL') === true ||
    upperCode?.includes('UNIMPLEMENTED') === true ||
    upperCode?.includes('DATA_LOSS') === true
  ) {
    permanentCode = 'internal';
  }

  return new LgsvrError(permanentCode, primaryDetail, {
    httpStatus,
    retryable: false,
    cause: normalized.cause,
  });
}

export class TurnCoordinator implements ActiveTurnHandle {
  readonly cascadeId: string;
  expectedPreToolPrefixKeys: string[];

  readonly #client: TurnCoordinatorClient;
  readonly #baselineStepCount: number;
  readonly #baselineMetaCount: number;
  readonly #maxParallelTools: number;
  readonly #microSettleMs: number;
  readonly #cancelTimeoutMs: number;
  readonly #inactivityTimeoutMs: number;
  readonly #allowEmptyOutput: boolean;
  readonly #settleCancelOnAbort: boolean;
  readonly #subscriberId: string;

  // Per-step state tables (Spec §3.5)
  readonly #emittedLengthsByStep = new Map<number, EmittedLengths>();
  readonly #mcpStepsByIndex = new Map<number, TrackedMcpStep>();
  readonly #observedNonToolStepsAfterPlanner = new Set<number>();
  readonly #retiredMcpStepIndices = new Set<number>();
  #activePlannerStepIndex = -1;
  #activePlannerToolCount = 0;
  #maxObservedMcpStepInRound = -1;
  #plannerResponseDone = false;
  #activePlannerPopulatedTools = false;
  #remainingExpectedToolCalls: ExpectedToolCall[] = [];
  #pendingPreDoneShortCircuits: PendingShortCircuit[] = [];
  #deferredRoundShortCircuits: PendingShortCircuit[] = [];
  #unretiredShortCircuits: ResolvedToolStep[] = [];
  #lastStopReason: 'stop' | 'length' = 'stop';

  // Per-phase usage watermark & step usage cache (Spec §3.2.B)
  #phaseMetaWatermark: number;
  #consumedThroughStepIndex: number;
  readonly #stepUsageByIndex = new Map<number, CortexStepUsage>();
  readonly #emittedUsageStepIndices = new Set<number>();
  #settledDeltaSteps: readonly CortexStep[] | undefined = undefined;
  #yieldingToolBatch = false;
  #enqueuingMidTurnMessages = false;

  // Turn lifecycle & stream state
  #started = false;
  #modelEnum = '';
  #systemPrompt: string | undefined = undefined;
  #acceptingRunStatus = false;
  #resumedParkedCallsInCurrentPhase = false;
  #resumeBaselinePlannerStepIndex = -1;
  #sawStepBeyondBaseline = false;
  #sawTurnActivity = false;
  #phaseSubstantiveOutput = false;
  #pendingIdle = false;
  #settlingIdle = false;
  #settlingCancel = false;
  #terminated = false;
  #canceled = false;
  #silentTruncationDetected = false;
  #cancelPromise: Promise<void> | null = null;
  #cancelSettlePromise: Promise<CancelTurnResult> | null = null;
  #cancelSettleAbortController: AbortController | null = null;
  #resolveCancelIdleWaiter: ((idleObserved: boolean) => void) | null = null;
  #cancelRpcAbortController: AbortController | null = null;
  readonly #settleAbortController = new AbortController();
  #streamAbortController: AbortController | null = null;
  #streamGenerator: AsyncGenerator<StreamAgentStateUpdatesResponse, void, undefined> | null = null;
  #resolveStreamOpen: (() => void) | null = null;
  #streamOpened = false;
  #fallbackCallSeq = 0;

  // Dual-connection tool call parking state
  readonly #arrivedCalls: UncorrelatedCall[] = [];
  readonly #parkedCalls = new Map<string, ParkedCall>();
  #microSettleTimer: ReturnType<typeof setTimeout> | undefined;
  #inactivityTimer: ReturnType<typeof setTimeout> | undefined;

  // Consumer phase event queue
  readonly #pendingEvents: TurnEvent[] = [];
  #phaseDone = false;
  #eventWaiter: (() => void) | null = null;

  constructor(options: TurnCoordinatorOptions) {
    this.#client = options.client;
    this.cascadeId = options.cascadeId;
    this.#baselineStepCount = Math.max(0, Math.floor(options.baselineStepCount));
    this.#baselineMetaCount = Math.max(0, Math.floor(options.baselineMetaCount ?? 0));
    this.#phaseMetaWatermark = this.#baselineMetaCount;
    this.#consumedThroughStepIndex = this.#baselineStepCount - 1;
    this.expectedPreToolPrefixKeys = options.expectedPreToolPrefixKeys
      ? [...options.expectedPreToolPrefixKeys]
      : [];
    this.#maxParallelTools = normalizeMaxParallelTools(options.maxParallelTools);
    const rawMicroSettle = options.microSettleMs;
    this.#microSettleMs =
      typeof rawMicroSettle === 'number' && Number.isFinite(rawMicroSettle)
        ? Math.min(MAX_TIMEOUT_MS, Math.max(0, Math.trunc(rawMicroSettle)))
        : DEFAULT_CONFIG.microSettleMs;
    const rawCancelTimeout = options.cancelTimeoutMs;
    this.#cancelTimeoutMs =
      typeof rawCancelTimeout === 'number' && Number.isFinite(rawCancelTimeout)
        ? Math.min(MAX_TIMEOUT_MS, Math.max(0, Math.trunc(rawCancelTimeout)))
        : DEFAULT_CONFIG.cancelTimeoutMs;
    const rawInactivity = options.inactivityTimeoutMs;
    this.#inactivityTimeoutMs =
      typeof rawInactivity === 'number' && Number.isFinite(rawInactivity)
        ? Math.min(MAX_TIMEOUT_MS, Math.max(0, Math.trunc(rawInactivity)))
        : DEFAULT_CONFIG.turnInactivityTimeoutMs;
    this.#allowEmptyOutput = options.allowEmptyOutput === true;
    this.#settleCancelOnAbort = options.settleCancelOnAbort === true;
    this.#subscriberId = options.subscriberId ?? `lgsvr-${randomUUID()}`;
  }

  get baselineStepCount(): number {
    return this.#baselineStepCount;
  }

  get baselineMetaCount(): number {
    return this.#baselineMetaCount;
  }

  get parkedCallCount(): number {
    return this.#arrivedCalls.length + this.#parkedCalls.size;
  }

  get parkedCallIds(): readonly string[] {
    return Array.from(this.#parkedCalls.keys());
  }

  get resumedParkedCallsInCurrentPhase(): boolean {
    return this.#resumedParkedCallsInCurrentPhase;
  }

  get activePlannerStepIndex(): number {
    return this.#activePlannerStepIndex;
  }

  get phaseMetaWatermark(): number {
    return this.#phaseMetaWatermark;
  }

  get settledDeltaSteps(): readonly CortexStep[] | undefined {
    return this.#settledDeltaSteps;
  }

  get silentTruncationDetected(): boolean {
    return this.#silentTruncationDetected;
  }

  readonly handleToolCall: McpToolCallHandler = (
    name: string,
    args: Record<string, unknown>,
    signal: AbortSignal,
  ): Promise<McpToolResult> => {
    return this.#enqueueToolCall(name, args, signal);
  };

  noteShortCircuitedToolCall(rawName: string, rawArgs: Record<string, unknown>): void {
    if (this.#terminated || this.#canceled) {
      return;
    }

    this.#sawTurnActivity = true;
    this.#phaseSubstantiveOutput = true;
    this.#resetInactivityTimer();
    const canonicalArgs = stableCanonicalJson(rawArgs);

    if (this.#plannerResponseDone) {
      // Exact (name, canonicalArgs) match only here so a malformed/normalized short-circuited
      // call cannot steal an exact valid sibling's slot before #triggerToolBatchYield Pass 1.
      const matched = this.#findAndConsumeExpectedToolCall(rawName, canonicalArgs, false);
      if (matched !== undefined) {
        this.#recordConsumedShortCircuit(matched);
      } else {
        this.#deferredRoundShortCircuits.push({ name: rawName, canonicalArgs });
      }
      this.#settleShortCircuitsOrEvaluateYield();
    } else {
      this.#pendingPreDoneShortCircuits.push({ name: rawName, canonicalArgs });
    }
  }

  async *start(params: StartTurnParams): AsyncGenerator<TurnEvent, void, undefined> {
    if (this.#started) {
      throw new LgsvrError('failed_precondition', 'TurnCoordinator has already been started', {
        retryable: false,
      });
    }
    this.#started = true;
    this.#modelEnum = params.modelEnum;
    this.#systemPrompt = params.systemPrompt;
    this.#phaseSubstantiveOutput = false;

    if (this.#terminated || this.#canceled) {
      yield {
        type: 'error',
        error: new LgsvrError('canceled', 'Turn was canceled before start', { retryable: false }),
      };
      return;
    }

    if (params.signal?.aborted) {
      await this.cancel();
      yield {
        type: 'error',
        error: new LgsvrError('canceled', 'Turn canceled', {
          retryable: false,
          cause: params.signal.reason,
        }),
      };
      return;
    }

    const detachPhaseSignal = this.#attachPhaseSignal(params.signal);

    try {
      // 1. Open StreamAgentStateUpdates and await onOpen handshake BEFORE SendUserCascadeMessage
      this.#streamAbortController = new AbortController();
      const openPromise = new Promise<void>((resolve) => {
        this.#resolveStreamOpen = resolve;
      });

      const streamOpts: ConnectStreamOptions = {
        signal: this.#streamAbortController.signal,
        onOpen: () => {
          this.#streamOpened = true;
          this.#notifyStreamOpen();
        },
      };

      const stream = this.#client.streamAgentStateUpdates(
        {
          conversationId: this.cascadeId,
          subscriberId: this.#subscriberId,
        },
        streamOpts,
      );
      this.#streamGenerator = stream;

      // Start pump synchronously so the async generator initiates the HTTP request,
      // then await HTTP 2xx headers (`onOpen`) racing stream error/EOF/abort.
      this.#startStreamPump(stream);
      this.#resetInactivityTimer();
      await openPromise;

      if (this.#terminated) {
        yield* this.#drainPhaseEvents();
        return;
      }

      // 2. Non-blocking enqueue via SendUserCascadeMessage (blocking: false)
      this.#acceptingRunStatus = true;
      const sendOpts: ConnectCallOptions = {
        signal: params.signal,
      };
      try {
        await this.#client.sendUserCascadeMessage(
          this.#buildSendUserCascadeMessageRequest({
            items: params.items,
            media: params.media,
          }),
          sendOpts,
        );
      } catch (err) {
        if (!this.#terminated) {
          this.#failTurn(classifyCascadeError(err));
        }
        yield* this.#drainPhaseEvents();
        return;
      }

      this.#resetInactivityTimer();

      // 3. Drain events until tool_use yield, IDLE done, or error
      yield* this.#drainPhaseEvents();
    } finally {
      this.#clearInactivityTimer();
      this.#notifyStreamOpen();
      detachPhaseSignal();
    }
  }

  async *resumeWithToolResults(
    results: ReadonlyMap<string, McpToolResult>,
    signal?: AbortSignal,
    queuedUserMessages?: readonly QueuedCascadeUserMessage[],
  ): AsyncGenerator<TurnEvent, void, undefined> {
    if (!this.#started) {
      throw new LgsvrError('failed_precondition', 'TurnCoordinator has not been started', {
        retryable: false,
      });
    }
    if (this.#terminated || this.#canceled) {
      throw new LgsvrError('failed_precondition', 'Cannot resume a terminated turn', {
        retryable: false,
      });
    }
    if (this.#parkedCalls.size === 0) {
      throw new LgsvrError('failed_precondition', 'No parked tool calls to resume', {
        retryable: false,
      });
    }

    // Validate all parked toolCallIds are provided before resolving any of them
    const targetCallIds = Array.from(this.#parkedCalls.keys());
    const missingIds: string[] = [];
    for (const toolCallId of targetCallIds) {
      if (!results.has(toolCallId)) {
        missingIds.push(toolCallId);
      }
    }
    if (missingIds.length > 0) {
      throw new LgsvrError(
        'invalid_argument',
        `Missing tool results for parked call IDs: ${missingIds.join(', ')}`,
        { retryable: false },
      );
    }

    if (signal?.aborted) {
      await this.cancel();
      yield {
        type: 'error',
        error: new LgsvrError('canceled', 'Turn canceled', {
          retryable: false,
          cause: signal.reason,
        }),
      };
      return;
    }

    // Reset phase gate before attaching abort signal or enqueuing native mid-turn messages
    // so any abort or enqueue failure surfaces its error event cleanly without resolving parked calls,
    // while suppressing staggered batch yields until pre-validated parked calls resolve.
    this.#phaseDone = false;
    this.#phaseSubstantiveOutput = false;
    this.#enqueuingMidTurnMessages = true;
    this.#resumedParkedCallsInCurrentPhase = false;
    this.#resumeBaselinePlannerStepIndex = this.#activePlannerStepIndex;
    const detachPhaseSignal = this.#attachPhaseSignal(signal);

    try {
      if (queuedUserMessages !== undefined && queuedUserMessages.length > 0) {
        const sendOpts: ConnectCallOptions = { signal };
        for (const msg of queuedUserMessages) {
          if (this.#terminated || this.#canceled || this.#settlingIdle) {
            yield* this.#drainPhaseEvents();
            return;
          }
          try {
            await this.#client.sendUserCascadeMessage(
              this.#buildSendUserCascadeMessageRequest({
                items: [{ text: msg.text }],
                media: msg.media,
                deliveryStrategy: 'MESSAGE_DELIVERY_STRATEGY_NEXT_INVOCATION',
              }),
              sendOpts,
            );
          } catch (err) {
            if (!this.#terminated) {
              this.#failAndCancelTurn(classifyCascadeError(err));
            }
            yield* this.#drainPhaseEvents();
            return;
          }
        }
        if (this.#terminated || this.#canceled || this.#settlingIdle) {
          yield* this.#drainPhaseEvents();
          return;
        }
      }

      this.#enqueuingMidTurnMessages = false;

      const resolvedCalls: ResolvedToolStep[] = [];
      const toResolve: Array<{ readonly parked: ParkedCall; readonly result: McpToolResult }> = [];
      for (const toolCallId of targetCallIds) {
        const parked = this.#parkedCalls.get(toolCallId);
        if (parked === undefined) {
          continue;
        }
        resolvedCalls.push({
          toolCallId,
          ...(parked.orderIndex !== undefined ? { orderIndex: parked.orderIndex } : {}),
        });
        toResolve.push({ parked, result: results.get(toolCallId)! });
        this.#parkedCalls.delete(toolCallId);
        parked.signal.removeEventListener('abort', parked.onAbort);
      }

      // Retire resolved steps after removing resolvedCalls from #parkedCalls so fallback
      // protection and excess-running caps see the exact remaining active parked count.
      this.#retireResolvedMcpStepsOnResume(resolvedCalls);

      // Resolve only the pre-validated parked calls now that step state is updated.
      for (const { parked, result } of toResolve) {
        if (!parked.settled) {
          parked.settled = true;
          parked.resolve(result);
        }
      }
      this.#resumedParkedCallsInCurrentPhase = true;

      this.#tryCloseRoundAfterShortCircuits();

      // Resume inactivity watchdog now that #parkedCalls is empty
      this.#resetInactivityTimer();

      // Re-evaluate in case IDLE was already observed or additional calls arrived while resuming
      this.#maybeSettlePendingIdle();
      this.#evaluateYield();

      yield* this.#drainPhaseEvents();
    } finally {
      this.#enqueuingMidTurnMessages = false;
      this.#clearInactivityTimer();
      detachPhaseSignal();
    }
  }

  async cancel(options?: { skipRpc?: boolean }): Promise<void> {
    if (this.#canceled) {
      this.#stopCancelSettleWaitSync();
      if (options?.skipRpc === true && this.#cancelRpcAbortController !== null) {
        this.#cancelRpcAbortController.abort();
      }
      if (this.#cancelPromise !== null) {
        await this.#cancelPromise;
      }
      return;
    }

    this.#beginCancelCleanupSync();
    this.#abortStreamSync();

    // Last: best-effort CancelCascadeInvocation unless skipRpc === true (dead server)
    if (options?.skipRpc === true) {
      if (this.#cancelRpcAbortController !== null) {
        this.#cancelRpcAbortController.abort();
      }
      this.#cancelPromise = Promise.resolve();
      return;
    }

    this.#cancelPromise = this.#bestEffortCancelRpc();
    await this.#cancelPromise;
  }

  async cancelAndSettle(options?: { timeoutMs?: number }): Promise<CancelTurnResult> {
    if (this.#cancelSettlePromise !== null) {
      return this.#cancelSettlePromise;
    }
    if (this.#canceled) {
      if (this.#cancelPromise !== null) {
        await this.#cancelPromise;
      }
      return { settledIdle: false };
    }

    const canObserveIdle =
      !this.#settlingIdle &&
      this.#streamOpened &&
      this.#streamGenerator !== null &&
      this.#streamAbortController !== null &&
      !this.#streamAbortController.signal.aborted;

    this.#beginCancelCleanupSync({ deferParkedCallRejection: true });

    if (!canObserveIdle) {
      this.#rejectAllPendingCallsSync(
        new LgsvrError('canceled', 'Turn canceled', { retryable: false }),
      );
      this.#abortStreamSync();
      this.#cancelPromise = this.#bestEffortCancelRpc();
      this.#cancelSettlePromise = this.#cancelPromise.then(() => ({ settledIdle: false }));
      return this.#cancelSettlePromise;
    }

    const defaultTimeout = Math.min(DEFAULT_CANCEL_SETTLE_TIMEOUT_MS, this.#cancelTimeoutMs);
    const rawTimeout = options?.timeoutMs ?? defaultTimeout;
    const timeoutMs =
      typeof rawTimeout === 'number' && Number.isFinite(rawTimeout)
        ? Math.min(MAX_TIMEOUT_MS, Math.max(0, Math.trunc(rawTimeout)))
        : defaultTimeout;

    this.#settlingCancel = true;
    this.#cancelPromise = this.#bestEffortCancelRpc();
    this.#cancelSettlePromise = this.#runCancelAndSettle(timeoutMs);
    return this.#cancelSettlePromise;
  }

  #beginCancelCleanupSync(options?: { deferParkedCallRejection?: boolean }): LgsvrError {
    this.#canceled = true;
    this.#terminated = true;

    // 1. Synchronously clear timers & unblock any pending onOpen await
    this.#clearMicroSettleTimer();
    this.#clearInactivityTimer();
    this.#notifyStreamOpen();

    // 2. Synchronously reject ALL parked and uncorrelated calls unless deferring until
    // CancelCascadeInvocation arrives (so the server marks GENERIC CANCELED rather than ERROR).
    const cancelError = new LgsvrError('canceled', 'Turn canceled', { retryable: false });
    if (options?.deferParkedCallRejection !== true) {
      this.#rejectAllPendingCallsSync(cancelError);
    }

    // 3. Synchronously abort normal-idle settle RPCs
    if (!this.#settleAbortController.signal.aborted) {
      this.#settleAbortController.abort(cancelError);
    }

    // 4. Signal active phase consumer if not already ended
    if (!this.#phaseDone) {
      this.#pendingEvents.push({ type: 'error', error: cancelError });
      this.#phaseDone = true;
      this.#wakeEventWaiter();
    }

    return cancelError;
  }

  #notifyCancelIdleWaiter(idleObserved: boolean): void {
    const waiter = this.#resolveCancelIdleWaiter;
    if (waiter !== null) {
      this.#resolveCancelIdleWaiter = null;
      waiter(idleObserved);
    }
  }

  #stopCancelSettleWaitSync(): void {
    this.#settlingCancel = false;
    if (
      this.#cancelSettleAbortController !== null &&
      !this.#cancelSettleAbortController.signal.aborted
    ) {
      this.#cancelSettleAbortController.abort();
    }
    this.#notifyCancelIdleWaiter(false);
    this.#rejectAllPendingCallsSync(
      new LgsvrError('canceled', 'Turn canceled', { retryable: false }),
    );
    this.#abortStreamSync();
  }

  async #runCancelAndSettle(timeoutMs: number): Promise<CancelTurnResult> {
    const settleAbort = new AbortController();
    this.#cancelSettleAbortController = settleAbort;
    let timer: ReturnType<typeof setTimeout> | undefined;

    const idlePromise = new Promise<boolean>((resolve) => {
      this.#resolveCancelIdleWaiter = resolve;
    });

    if (timeoutMs <= 0) {
      settleAbort.abort();
      this.#notifyCancelIdleWaiter(false);
    } else {
      timer = setTimeout(() => {
        settleAbort.abort();
        this.#notifyCancelIdleWaiter(false);
      }, timeoutMs);
    }

    try {
      const idleObserved = await idlePromise;
      this.#settlingCancel = false;
      this.#abortStreamSync();

      if (!idleObserved || settleAbort.signal.aborted) {
        return { settledIdle: false };
      }

      if (this.#cancelPromise !== null) {
        await Promise.race([
          this.#cancelPromise,
          new Promise<void>((resolve) => {
            if (settleAbort.signal.aborted) {
              resolve();
              return;
            }
            settleAbort.signal.addEventListener('abort', () => resolve(), { once: true });
          }),
        ]);
      }
      if (settleAbort.signal.aborted) {
        return { settledIdle: false };
      }

      const callOpts: ConnectCallOptions = {
        signal: settleAbort.signal,
        timeoutMs: Math.max(100, timeoutMs),
      };
      const [deltaSteps, metaRes] = await Promise.all([
        fetchTrajectoryStepsFrom(this.#client, this.cascadeId, this.#baselineStepCount, callOpts),
        this.#client.getCascadeTrajectoryGeneratorMetadata(
          { cascadeId: this.cascadeId },
          callOpts,
        ),
      ]);
      const allMeta = Array.isArray(metaRes?.generatorMetadata)
        ? metaRes.generatorMetadata
        : [];
      if (detectSilentContextTruncation(allMeta.slice(this.#baselineMetaCount)) !== null) {
        this.#silentTruncationDetected = true;
        return { settledIdle: false };
      }
      if (settleAbort.signal.aborted) {
        return { settledIdle: false };
      }
      const lastStep = deltaSteps.length > 0 ? deltaSteps[deltaSteps.length - 1] : undefined;
      return {
        settledIdle: true,
        finalStepCount: this.#baselineStepCount + deltaSteps.length,
        finalMetaCount: allMeta.length,
        ...(lastStep?.type !== undefined ? { lastStepType: lastStep.type } : {}),
        ...(lastStep?.status !== undefined ? { lastStepStatus: lastStep.status } : {}),
        deltaSteps,
        ...(this.#resumeBaselinePlannerStepIndex >= 0
          ? { resumePlannerStepIndex: this.#resumeBaselinePlannerStepIndex }
          : {}),
      };
    } catch {
      return { settledIdle: false };
    } finally {
      if (timer !== undefined) {
        clearTimeout(timer);
      }
      this.#settlingCancel = false;
      this.#notifyCancelIdleWaiter(false);
      this.#rejectAllPendingCallsSync(
        new LgsvrError('canceled', 'Turn canceled', { retryable: false }),
      );
      this.#abortStreamSync();
      if (this.#cancelSettleAbortController === settleAbort) {
        this.#cancelSettleAbortController = null;
      }
      // Always finish awaiting the bounded best-effort CancelCascadeInvocation RPC
      // (unless aborted by cancel({ skipRpc: true })) so releasing the session lock
      // cannot let a late cancel RPC abort the subsequent turn on the same cascadeId.
      if (this.#cancelPromise !== null) {
        await this.#cancelPromise;
      }
    }
  }

  // -------------------------------------------------------------------------
  // Internal: Phase Consumer & Signal Handling
  // -------------------------------------------------------------------------

  #buildSendUserCascadeMessageRequest(params: {
    items: Array<{ text: string }>;
    media?: readonly CascadeMediaItem[];
    deliveryStrategy?: MessageDeliveryStrategy;
  }): SendUserCascadeMessageRequest {
    return {
      cascadeId: this.cascadeId,
      items: params.items,
      ...(params.media && params.media.length > 0 ? { media: [...params.media] } : {}),
      ...(params.deliveryStrategy !== undefined
        ? { deliveryStrategy: params.deliveryStrategy }
        : {}),
      cascadeConfig: {
        plannerConfig: {
          requestedModel: {
            model: this.#modelEnum,
          },
          toolConfig: {
            autoInteractionBehavior: 'AUTO_INTERACTION_BEHAVIOR_ALLOW_ALL',
          },
          ...(this.#systemPrompt !== undefined && this.#systemPrompt.trim().length > 0
            ? {
                promptSectionCustomizationConfig: {
                  appendPromptSections: [
                    {
                      title: NATIVE_SYSTEM_PROMPT_SECTION_TITLE,
                      content: this.#systemPrompt,
                    },
                  ],
                },
              }
            : {}),
        },
        executorConfig: {
          maxParallelTools: this.#maxParallelTools,
        },
      },
      blocking: false,
    };
  }

  #notifyStreamOpen(): void {
    const waiter = this.#resolveStreamOpen;
    if (waiter !== null) {
      this.#resolveStreamOpen = null;
      waiter();
    }
  }

  #attachPhaseSignal(signal?: AbortSignal): () => void {
    if (!signal) {
      return () => {};
    }
    const onAbort = (): void => {
      if (this.#settleCancelOnAbort && !this.#enqueuingMidTurnMessages && !this.#settlingIdle) {
        void this.cancelAndSettle();
      } else {
        void this.cancel();
      }
    };
    signal.addEventListener('abort', onAbort, { once: true });
    return () => {
      signal.removeEventListener('abort', onAbort);
    };
  }

  async *#drainPhaseEvents(): AsyncGenerator<TurnEvent, void, undefined> {
    while (true) {
      while (this.#pendingEvents.length > 0) {
        yield this.#pendingEvents.shift()!;
      }
      if (this.#phaseDone) {
        return;
      }
      await new Promise<void>((resolve) => {
        this.#eventWaiter = resolve;
      });
    }
  }

  #pushEvent(event: TurnEvent): void {
    this.#pendingEvents.push(event);
    this.#wakeEventWaiter();
  }

  #wakeEventWaiter(): void {
    const waiter = this.#eventWaiter;
    if (waiter !== null) {
      this.#eventWaiter = null;
      waiter();
    }
  }

  // -------------------------------------------------------------------------
  // Internal: Stream Pump & Frame Processing
  // -------------------------------------------------------------------------

  #startStreamPump(
    stream: AsyncGenerator<StreamAgentStateUpdatesResponse, void, undefined>,
  ): void {
    const pump = async (): Promise<void> => {
      try {
        while ((!this.#terminated && !this.#settlingIdle) || this.#settlingCancel) {
          const next = await stream.next();
          if (this.#settlingCancel) {
            if (next.done) {
              this.#notifyCancelIdleWaiter(false);
              return;
            }
            this.#handleStreamFrame(next.value);
            continue;
          }
          if (this.#terminated || this.#settlingIdle) {
            return;
          }
          if (next.done) {
            this.#failTurn(
              new LgsvrError(
                'protocol_error',
                'StreamAgentStateUpdates ended unexpectedly before turn settled',
                { retryable: false },
              ),
            );
            return;
          }
          if (!this.#streamOpened) {
            // Fallback for minimal test stubs that yield frames without invoking opts.onOpen()
            this.#streamOpened = true;
            this.#notifyStreamOpen();
            await Promise.resolve();
            if (this.#settlingCancel) {
              this.#handleStreamFrame(next.value);
              continue;
            }
            if (this.#terminated || this.#settlingIdle) {
              return;
            }
          }
          this.#handleStreamFrame(next.value);
        }
      } catch (err) {
        if (this.#settlingCancel) {
          this.#notifyCancelIdleWaiter(false);
          return;
        }
        if (this.#terminated || this.#settlingIdle) {
          return;
        }
        this.#failTurn(classifyCascadeError(err));
      } finally {
        this.#notifyStreamOpen();
        this.#notifyCancelIdleWaiter(false);
      }
    };

    void pump();
  }

  #handleStreamFrame(frame: StreamAgentStateUpdatesResponse): void {
    if (this.#settlingCancel) {
      if (frame.update?.status === 'CASCADE_RUN_STATUS_IDLE') {
        this.#notifyCancelIdleWaiter(true);
      }
      return;
    }

    if (this.#terminated || this.#settlingIdle) {
      return;
    }

    this.#resetInactivityTimer();

    const update = frame.update;
    if (!update || !this.#acceptingRunStatus) {
      return;
    }

    const status = update.status;
    if (status === 'CASCADE_RUN_STATUS_CANCELING' && !this.#sawStepBeyondBaseline) {
      // A prior turn's RUNNING -> CANCELING -> IDLE tail can overlap a newly attached stream
      // before this turn produces any step beyond baselineStepCount. Clear activity/pending-idle
      // so the old turn's trailing IDLE never settles this turn early, while allowing an
      // external mid-turn cancel (after #sawStepBeyondBaseline) to settle promptly on IDLE.
      this.#sawTurnActivity = false;
      this.#pendingIdle = false;
      return;
    }
    if (status === 'CASCADE_RUN_STATUS_RUNNING') {
      this.#sawTurnActivity = true;
      this.#pendingIdle = false;
    }

    const stepsUpdate = update.mainTrajectoryUpdate?.stepsUpdate;
    const steps = stepsUpdate?.steps;
    const indices = stepsUpdate?.indices;

    if (steps && steps.length > 0) {
      for (let i = 0; i < steps.length; i++) {
        const step = steps[i];
        if (!step) {
          continue;
        }
        const stepIndex = indices !== undefined && indices[i] !== undefined ? indices[i]! : i;
        // Strictly ignore historical steps below read-only baselineStepCount
        if (stepIndex < this.#baselineStepCount) {
          continue;
        }
        if (step.metadata?.usage !== undefined) {
          this.#stepUsageByIndex.set(stepIndex, step.metadata.usage);
        }
        this.#sawStepBeyondBaseline = true;
        this.#sawTurnActivity = true;
        this.#processStep(stepIndex, step);
        if (this.#terminated) {
          return;
        }
      }
      this.#reconcileUnretiredShortCircuits();
    }

    if (status === 'CASCADE_RUN_STATUS_IDLE') {
      // Ignore initial IDLE snapshot before SendUserCascadeMessage dispatch and turn activity
      if (!this.#acceptingRunStatus || !this.#sawTurnActivity) {
        return;
      }
      this.#pendingIdle = true;
      this.#maybeSettlePendingIdle();
    }
  }

  #isStaleStepIndex(stepIndex: number): boolean {
    return (
      this.#retiredMcpStepIndices.has(stepIndex) ||
      (this.#activePlannerStepIndex >= 0 && stepIndex < this.#activePlannerStepIndex)
    );
  }

  #processStep(stepIndex: number, step: CortexStep): void {
    if (step.status === 'CORTEX_STEP_STATUS_WAITING' && !this.#isStaleStepIndex(stepIndex)) {
      this.#failAndCancelTurn(
        new LgsvrError(
          'failed_precondition',
          `Cascade step ${stepIndex} (${step.type ?? 'unknown'}) entered CORTEX_STEP_STATUS_WAITING and requires manual user interaction`,
          { retryable: false },
        ),
      );
      return;
    }

    switch (step.type) {
      case 'CORTEX_STEP_TYPE_PLANNER_RESPONSE': {
        this.#processPlannerResponseStep(stepIndex, step);
        break;
      }
      case 'CORTEX_STEP_TYPE_MCP_TOOL':
      case 'CORTEX_STEP_TYPE_GENERIC': {
        this.#processMcpToolStep(stepIndex, step);
        break;
      }
      case 'CORTEX_STEP_TYPE_ERROR_MESSAGE': {
        this.#processErrorStep(step);
        break;
      }
      default: {
        if (this.#activePlannerStepIndex >= 0 && stepIndex > this.#activePlannerStepIndex) {
          this.#observedNonToolStepsAfterPlanner.add(stepIndex);
        }
        break;
      }
    }
  }

  #emitPlannerDeltas(stepIndex: number, step: CortexStep, isDone: boolean): void {
    const pr = step.plannerResponse;
    if (!pr) {
      return;
    }

    const emitted = this.#emittedLengthsByStep.get(stepIndex) ?? {
      text: 0,
      thinking: 0,
      releasedMarkerOffsets: new Set<number>(),
    };

    const thinking = pr.thinking ?? '';
    if (thinking.length < emitted.thinking) {
      emitted.thinking = thinking.length;
    }
    if (thinking.length > emitted.thinking) {
      const delta = thinking.slice(emitted.thinking);
      emitted.thinking = thinking.length;
      if (/\S/.test(delta)) {
        this.#phaseSubstantiveOutput = true;
      }
      this.#pushEvent({ type: 'thinking_delta', delta });
    }

    const rawText = pr.response || pr.modifiedResponse || '';
    const cleanedText = stripSystemMessageRegurgitation(
      rawText,
      isDone,
      emitted.releasedMarkerOffsets,
    );
    if (cleanedText.length < emitted.text) {
      emitted.text = cleanedText.length;
    }
    if (cleanedText.length > emitted.text) {
      const delta = cleanedText.slice(emitted.text);
      emitted.text = cleanedText.length;
      if (/\S/.test(delta)) {
        this.#phaseSubstantiveOutput = true;
      }
      this.#pushEvent({ type: 'text_delta', delta });
    }

    this.#emittedLengthsByStep.set(stepIndex, emitted);
  }

  #processPlannerResponseStep(stepIndex: number, step: CortexStep): void {
    // Only reset planner & MCP round state when a strictly newer PLANNER_RESPONSE arrives.
    // Clear round-scoped short-circuit state while preserving pre-DONE calls queued for this round.
    if (stepIndex > this.#activePlannerStepIndex) {
      for (const idx of this.#mcpStepsByIndex.keys()) {
        this.#retiredMcpStepIndices.add(idx);
      }
      this.#mcpStepsByIndex.clear();
      this.#observedNonToolStepsAfterPlanner.clear();
      this.#deferredRoundShortCircuits = [];
      this.#unretiredShortCircuits = [];

      this.#activePlannerStepIndex = stepIndex;
      this.#activePlannerToolCount = 0;
      this.#maxObservedMcpStepInRound = -1;
      this.#plannerResponseDone = false;
      this.#activePlannerPopulatedTools = false;
      this.#remainingExpectedToolCalls = [];
      this.#lastStopReason = 'stop';
    }

    const isDone = step.status === 'CORTEX_STEP_STATUS_DONE';
    this.#emitPlannerDeltas(stepIndex, step, isDone);

    const pr = step.plannerResponse;
    if (pr?.stopReason !== undefined && stepIndex === this.#activePlannerStepIndex) {
      this.#lastStopReason = mapStopReason(pr.stopReason);
    }

    if (stepIndex === this.#activePlannerStepIndex && isDone) {
      if (!this.#activePlannerPopulatedTools) {
        const plannedCalls = pr?.toolCalls ?? [];
        this.#activePlannerPopulatedTools = true;
        this.#activePlannerToolCount = plannedCalls.length;
        this.#plannerResponseDone = true;
        this.#remainingExpectedToolCalls = plannedCalls.map((tc, orderIndex) => ({
          orderIndex,
          call: {
            id: tc.id,
            name: tc.name,
            argumentsJson: tc.argumentsJson,
          },
        }));

        if (this.#pendingPreDoneShortCircuits.length > 0) {
          this.#drainPreDoneShortCircuits();
        }

        if (plannedCalls.length > 0) {
          this.#settleShortCircuitsOrEvaluateYield();
        } else {
          this.#evaluateYield();
        }
      }
    }
  }

  #processMcpToolStep(stepIndex: number, step: CortexStep): void {
    if (this.#isStaleStepIndex(stepIndex)) {
      return;
    }

    if (stepIndex > this.#maxObservedMcpStepInRound) {
      this.#maxObservedMcpStepInRound = stepIndex;
    }

    const existing = this.#mcpStepsByIndex.get(stepIndex);
    const nextStatus = step.status ?? 'CORTEX_STEP_STATUS_UNSPECIFIED';
    const stepToolCallId = step.mcpTool?.toolCall?.id;
    const toolCallId =
      typeof stepToolCallId === 'string' && stepToolCallId.length > 0
        ? stepToolCallId
        : existing?.toolCallId;
    this.#mcpStepsByIndex.set(
      stepIndex,
      toolCallId !== undefined ? { status: nextStatus, toolCallId } : { status: nextStatus },
    );

    this.#evaluateYield();
  }

  #retireStepIndex(idx: number): void {
    this.#retiredMcpStepIndices.add(idx);
    this.#mcpStepsByIndex.delete(idx);
  }

  #findStepIndexByToolCallId(toolCallId: string): number | undefined {
    for (const [idx, tracked] of this.#mcpStepsByIndex.entries()) {
      if (tracked.toolCallId === toolCallId) {
        return idx;
      }
    }
    return undefined;
  }

  #isContiguousPlannerStepLayout(): boolean {
    if (this.#activePlannerStepIndex < 0 || this.#activePlannerToolCount <= 0) {
      return false;
    }
    const maxExpectedIdx = this.#activePlannerStepIndex + this.#activePlannerToolCount;
    if (this.#maxObservedMcpStepInRound > maxExpectedIdx) {
      return false;
    }
    for (const idx of this.#observedNonToolStepsAfterPlanner) {
      if (idx <= maxExpectedIdx) {
        return false;
      }
    }
    return true;
  }

  #tryRetireExactStep(
    entry: ResolvedToolStep,
    ctx: StepRetirementContext,
  ): 'terminal' | 'retired' | 'unmatched' {
    if (entry.toolCallId !== undefined) {
      if (ctx.terminalToolCallIds?.has(entry.toolCallId)) {
        return 'terminal';
      }
      const exactIdIdx = this.#findStepIndexByToolCallId(entry.toolCallId);
      if (exactIdIdx !== undefined) {
        this.#retireStepIndex(exactIdIdx);
        return 'retired';
      }
    }

    if (ctx.contiguousLayout && this.#activePlannerStepIndex >= 0 && entry.orderIndex !== undefined) {
      const expectedIdx = this.#activePlannerStepIndex + 1 + entry.orderIndex;
      const existingTcId = this.#mcpStepsByIndex.get(expectedIdx)?.toolCallId;
      const ownedByDifferentCall =
        existingTcId !== undefined &&
        entry.toolCallId !== undefined &&
        existingTcId !== entry.toolCallId;
      if (!ownedByDifferentCall) {
        if (ctx.terminalIndices?.has(expectedIdx)) {
          return 'terminal';
        }
        const alreadyObserved =
          this.#mcpStepsByIndex.has(expectedIdx) || this.#retiredMcpStepIndices.has(expectedIdx);
        const firstToolObservedContiguously =
          this.#mcpStepsByIndex.has(this.#activePlannerStepIndex + 1) ||
          this.#retiredMcpStepIndices.has(this.#activePlannerStepIndex + 1);
        if (
          alreadyObserved ||
          (ctx.allowPreRetireUnobserved === true && firstToolObservedContiguously)
        ) {
          this.#retireStepIndex(expectedIdx);
          return 'retired';
        }
      }
    }

    return 'unmatched';
  }

  #recordConsumedShortCircuit(matched: ExpectedToolCall): void {
    const entry: ResolvedToolStep = {
      ...(matched.call.id ? { toolCallId: matched.call.id } : {}),
      orderIndex: matched.orderIndex,
    };
    const outcome = this.#tryRetireExactStep(entry, {
      contiguousLayout: this.#isContiguousPlannerStepLayout(),
    });
    if (outcome === 'unmatched') {
      this.#unretiredShortCircuits.push(entry);
    }
  }

  #reconcileUnretiredShortCircuits(): void {
    if (this.#unretiredShortCircuits.length === 0) {
      return;
    }
    const ctx: StepRetirementContext = {
      contiguousLayout: this.#isContiguousPlannerStepLayout(),
    };
    const stillUnretired: ResolvedToolStep[] = [];
    let retiredAny = false;
    for (const entry of this.#unretiredShortCircuits) {
      const outcome = this.#tryRetireExactStep(entry, ctx);
      if (outcome === 'unmatched') {
        stillUnretired.push(entry);
      } else {
        retiredAny = true;
      }
    }
    this.#unretiredShortCircuits = stillUnretired;
    if (retiredAny) {
      this.#evaluateYield();
    }
  }

  #drainPreDoneShortCircuits(): void {
    const queued = this.#pendingPreDoneShortCircuits.splice(
      0,
      this.#pendingPreDoneShortCircuits.length,
    );
    for (const sc of queued) {
      const exact = this.#findAndConsumeExpectedToolCall(sc.name, sc.canonicalArgs, false);
      if (exact !== undefined) {
        this.#recordConsumedShortCircuit(exact);
      } else if (this.#remainingExpectedToolCalls.some((e) => e.call.name === sc.name)) {
        // Scope non-exact match to the current planner round so it waits for Pass 1 exact valid calls
        // and cannot leak into a subsequent planner round.
        this.#deferredRoundShortCircuits.push(sc);
      } else {
        this.#pendingPreDoneShortCircuits.push(sc);
      }
    }
  }

  #drainDeferredRoundShortCircuits(): void {
    if (this.#deferredRoundShortCircuits.length === 0) {
      return;
    }
    const queued = this.#deferredRoundShortCircuits.splice(
      0,
      this.#deferredRoundShortCircuits.length,
    );
    for (const sc of queued) {
      const matched = this.#findAndConsumeExpectedToolCall(sc.name, sc.canonicalArgs, true);
      if (matched !== undefined) {
        this.#recordConsumedShortCircuit(matched);
      } else {
        this.#deferredRoundShortCircuits.push(sc);
      }
    }
  }

  #countNameMatchedDeferredShortCircuits(): number {
    if (
      this.#deferredRoundShortCircuits.length === 0 ||
      this.#remainingExpectedToolCalls.length === 0
    ) {
      return 0;
    }
    const remainingByName = new Map<string, number>();
    for (const expected of this.#remainingExpectedToolCalls) {
      const name = expected.call.name;
      if (name) {
        remainingByName.set(name, (remainingByName.get(name) ?? 0) + 1);
      }
    }
    let matchedCount = 0;
    for (const sc of this.#deferredRoundShortCircuits) {
      const avail = remainingByName.get(sc.name) ?? 0;
      if (avail > 0) {
        remainingByName.set(sc.name, avail - 1);
        matchedCount += 1;
      }
    }
    return matchedCount;
  }

  #tryCloseRoundAfterShortCircuits(): boolean {
    if (
      this.#arrivedCalls.length === 0 &&
      this.#parkedCalls.size === 0 &&
      this.#remainingExpectedToolCalls.length > 0 &&
      this.#countNameMatchedDeferredShortCircuits() >= this.#remainingExpectedToolCalls.length
    ) {
      this.#drainDeferredRoundShortCircuits();
    }

    if (
      this.#remainingExpectedToolCalls.length === 0 &&
      this.#arrivedCalls.length === 0 &&
      this.#parkedCalls.size === 0
    ) {
      this.#plannerResponseDone = false;
      this.#deferredRoundShortCircuits = [];
      return true;
    }
    return false;
  }

  #settleShortCircuitsOrEvaluateYield(): void {
    if (this.#tryCloseRoundAfterShortCircuits()) {
      this.#maybeSettlePendingIdle();
    } else {
      this.#evaluateYield();
    }
  }

  #retireResolvedMcpStepsOnResume(resolvedCalls: readonly ResolvedToolStep[]): void {
    const contiguousLayout = this.#isContiguousPlannerStepLayout();
    const terminalIndices = new Set<number>();
    const terminalToolCallIds = new Set<string>();

    for (const [idx, tracked] of this.#mcpStepsByIndex.entries()) {
      if (isTerminalMcpStatus(tracked.status)) {
        terminalIndices.add(idx);
        if (tracked.toolCallId !== undefined) {
          terminalToolCallIds.add(tracked.toolCallId);
        }
        this.#retireStepIndex(idx);
      }
    }

    const ctx: StepRetirementContext = {
      contiguousLayout,
      terminalIndices,
      terminalToolCallIds,
      allowPreRetireUnobserved: true,
    };

    let unmatchedTerminalCredits = terminalIndices.size;
    let unmatchedResolved = 0;

    // 1a. Retire resolved parked calls by exact toolCallId or contiguous planner step offset
    // so active sibling steps stay unretired.
    for (const entry of resolvedCalls) {
      const outcome = this.#tryRetireExactStep(entry, ctx);
      if (outcome === 'terminal') {
        unmatchedTerminalCredits = Math.max(0, unmatchedTerminalCredits - 1);
      } else if (outcome === 'unmatched') {
        unmatchedResolved += 1;
      }
    }

    // 1b. Retire any unretired non-contiguous short-circuits that now match exact IDs/terminals.
    const remainingShortCircuits: ResolvedToolStep[] = [];
    for (const entry of this.#unretiredShortCircuits) {
      const outcome = this.#tryRetireExactStep(entry, ctx);
      if (outcome === 'terminal') {
        unmatchedTerminalCredits = Math.max(0, unmatchedTerminalCredits - 1);
      } else if (outcome === 'unmatched') {
        remainingShortCircuits.push(entry);
      }
    }

    // 2. Fallback for non-contiguous layouts or synthetic fallback IDs:
    //    - Deduct remaining terminal credits from unmatchedResolved first.
    //    - Cap fallback retirement for remainingShortCircuits to excess RUNNING steps above
    //      remaining active valid siblings so an unobserved short-circuit never over-retires
    //      an active valid sibling (keeping remaining short-circuits tracked until observed).
    const resolvedFallbackCount = Math.max(0, unmatchedResolved - unmatchedTerminalCredits);
    const creditsAfterResolved = Math.max(0, unmatchedTerminalCredits - unmatchedResolved);
    const scSatisfiedByCredits = Math.min(remainingShortCircuits.length, creditsAfterResolved);
    const unresolvedShortCircuits = remainingShortCircuits.slice(scSatisfiedByCredits);

    let scRetiredByFallback = 0;
    if (resolvedFallbackCount > 0 || unresolvedShortCircuits.length > 0) {
      const protectedToolCallIds = new Set<string>();
      for (const expected of this.#remainingExpectedToolCalls) {
        if (expected.call.id) {
          protectedToolCallIds.add(expected.call.id);
        }
      }
      for (const parkedId of this.#parkedCalls.keys()) {
        protectedToolCallIds.add(parkedId);
      }
      const remainingRunning: number[] = [];
      for (const [idx, tracked] of this.#mcpStepsByIndex.entries()) {
        if (tracked.status !== 'CORTEX_STEP_STATUS_RUNNING') {
          continue;
        }
        if (tracked.toolCallId !== undefined && protectedToolCallIds.has(tracked.toolCallId)) {
          continue;
        }
        remainingRunning.push(idx);
      }
      remainingRunning.sort((a, b) => a - b);

      const resolvedToRetire = remainingRunning.slice(0, resolvedFallbackCount);
      for (const idx of resolvedToRetire) {
        this.#retireStepIndex(idx);
      }

      if (unresolvedShortCircuits.length > 0) {
        const leftoverRunning = remainingRunning.slice(resolvedToRetire.length);
        scRetiredByFallback = this.#capShortCircuitsToExcessRunning(
          leftoverRunning.length,
          unresolvedShortCircuits.length,
          this.#countNameMatchedDeferredShortCircuits(),
        );
        for (const idx of leftoverRunning.slice(0, scRetiredByFallback)) {
          this.#retireStepIndex(idx);
        }
      }
    }

    this.#unretiredShortCircuits = unresolvedShortCircuits.slice(scRetiredByFallback);
  }

  #processErrorStep(step: CortexStep): void {
    const errObj = step.errorMessage?.error;
    this.#failTurn(
      classifyCascadeError({
        errorCode: errObj?.errorCode,
        userErrorMessage: errObj?.userErrorMessage,
        shortError: errObj?.shortError,
        fullError: errObj?.fullError,
        message: step.errorMessage?.message,
      }),
    );
  }

  // -------------------------------------------------------------------------
  // Internal: Dual-Connection Tool Call Parking & Yield Evaluation
  // -------------------------------------------------------------------------

  #enqueueToolCall(
    name: string,
    args: Record<string, unknown>,
    signal: AbortSignal,
  ): Promise<McpToolResult> {
    if (this.#terminated || this.#canceled) {
      return Promise.reject(
        new LgsvrError('canceled', 'Turn is no longer active', { retryable: false }),
      );
    }

    if (signal.aborted) {
      return Promise.reject(
        new LgsvrError('canceled', 'Tool call aborted before enqueue', {
          retryable: false,
          cause: signal.reason,
        }),
      );
    }

    return new Promise<McpToolResult>((resolve, reject) => {
      const entry: UncorrelatedCall = {
        name,
        args,
        canonicalArgs: stableCanonicalJson(args),
        signal,
        resolve,
        reject,
        onAbort: () => {},
        settled: false,
      };

      entry.onAbort = () => {
        if (entry.settled) {
          return;
        }
        entry.settled = true;
        const idx = this.#arrivedCalls.indexOf(entry);
        if (idx !== -1) {
          this.#arrivedCalls.splice(idx, 1);
        }
        entry.reject(
          new LgsvrError('canceled', 'Tool call connection aborted', {
            retryable: false,
            cause: signal.reason,
          }),
        );
        this.#maybeSettlePendingIdle();
      };

      signal.addEventListener('abort', entry.onAbort, { once: true });
      this.#arrivedCalls.push(entry);
      this.#evaluateYield();
    });
  }

  #capShortCircuitsToExcessRunning(
    runningCount: number,
    shortCircuitCount: number,
    deferredScCount: number,
  ): number {
    const maxValidSteps =
      Math.max(0, this.#remainingExpectedToolCalls.length - deferredScCount) +
      this.#parkedCalls.size;
    const excessRunning = Math.max(0, runningCount - maxValidSteps);
    return Math.min(shortCircuitCount, excessRunning);
  }

  #getRunningMcpCount(): number {
    let rawRunning = 0;
    let terminalCount = 0;
    for (const tracked of this.#mcpStepsByIndex.values()) {
      if (tracked.status === 'CORTEX_STEP_STATUS_RUNNING') {
        rawRunning += 1;
      } else if (isTerminalMcpStatus(tracked.status)) {
        terminalCount += 1;
      }
    }
    if (rawRunning === 0) {
      return 0;
    }
    const deferredScCount = this.#countNameMatchedDeferredShortCircuits();
    const unresolvedShortCircuits = Math.max(
      0,
      this.#unretiredShortCircuits.length + deferredScCount - terminalCount,
    );
    // Cap subtraction to excess RUNNING steps above active valid steps so unarrived/PENDING
    // short-circuited steps never undercount real RUNNING valid siblings.
    const subtractCount = this.#capShortCircuitsToExcessRunning(
      rawRunning,
      unresolvedShortCircuits,
      deferredScCount,
    );
    return Math.max(0, rawRunning - subtractCount);
  }

  #cannotYieldToolBatch(): boolean {
    return (
      this.#terminated ||
      this.#settlingIdle ||
      this.#phaseDone ||
      this.#yieldingToolBatch ||
      this.#enqueuingMidTurnMessages ||
      !this.#plannerResponseDone ||
      this.#arrivedCalls.length === 0
    );
  }

  #hasEnoughRunningArrivals(): boolean {
    const runningMcpCount = this.#getRunningMcpCount();
    return runningMcpCount > 0 && this.#arrivedCalls.length >= runningMcpCount;
  }

  #evaluateYield(): void {
    if (this.#cannotYieldToolBatch()) {
      return;
    }

    const arrivedCount = this.#arrivedCalls.length;
    const deferredShortCircuitCount = this.#countNameMatchedDeferredShortCircuits();

    // Fast path: all remaining expected tool calls have arrived (or been short-circuited) concurrently (0 ms wait).
    // Safe even if RUNNING frames lag because every expected call is already present.
    if (
      this.#remainingExpectedToolCalls.length > 0 &&
      arrivedCount + deferredShortCircuitCount >= this.#remainingExpectedToolCalls.length
    ) {
      this.#clearMicroSettleTimer();
      void this.#triggerToolBatchYield();
      return;
    }

    // Staggered / serialized path: require at least one active RUNNING MCP step and wait
    // until all currently RUNNING siblings have arrived before arming microSettleMs
    // (prevents prematurely splitting parallel batches before RUNNING frames arrive,
    // while never waiting for PENDING steps).
    if (!this.#hasEnoughRunningArrivals()) {
      this.#clearMicroSettleTimer();
      return;
    }
    this.#scheduleMicroSettle();
  }

  #scheduleMicroSettle(): void {
    this.#clearMicroSettleTimer();
    this.#microSettleTimer = setTimeout(() => {
      this.#microSettleTimer = undefined;
      if (this.#cannotYieldToolBatch() || !this.#hasEnoughRunningArrivals()) {
        return;
      }
      void this.#triggerToolBatchYield();
    }, this.#microSettleMs);
  }

  #clearMicroSettleTimer(): void {
    if (this.#microSettleTimer !== undefined) {
      clearTimeout(this.#microSettleTimer);
      this.#microSettleTimer = undefined;
    }
  }

  #resetInactivityTimer(): void {
    if (
      this.#inactivityTimeoutMs <= 0 ||
      this.#terminated ||
      this.#canceled ||
      this.#settlingIdle ||
      this.#parkedCalls.size > 0
    ) {
      this.#clearInactivityTimer();
      return;
    }
    this.#clearInactivityTimer();
    this.#inactivityTimer = setTimeout(() => {
      this.#inactivityTimer = undefined;
      if (
        this.#terminated ||
        this.#canceled ||
        this.#settlingIdle ||
        this.#parkedCalls.size > 0
      ) {
        return;
      }
      const stallErr = new LgsvrError(
        'unavailable',
        'Cascade turn stalled due to inactivity',
        { retryable: true },
      );
      this.#failAndCancelTurn(stallErr);
    }, this.#inactivityTimeoutMs);
  }

  #failAndCancelTurn(error: LgsvrError): void {
    if (this.#terminated) {
      return;
    }
    this.#failTurn(error);
    this.#canceled = true;
    this.#cancelPromise ??= this.#bestEffortCancelRpc();
    void this.#cancelPromise;
  }

  #clearInactivityTimer(): void {
    if (this.#inactivityTimer !== undefined) {
      clearTimeout(this.#inactivityTimer);
      this.#inactivityTimer = undefined;
    }
  }

  #collectPhaseUsage(options: {
    allMeta?: readonly GeneratorMetadataEntry[];
    stepsWithIndices?: ReadonlyArray<{ stepIndex: number; step: CortexStep }>;
  }): TurnUsage {
    if (options.stepsWithIndices !== undefined) {
      for (const { stepIndex, step } of options.stepsWithIndices) {
        if (stepIndex >= this.#baselineStepCount && step.metadata?.usage !== undefined) {
          this.#stepUsageByIndex.set(stepIndex, step.metadata.usage);
        }
      }
    }

    const prevWatermark = this.#phaseMetaWatermark;

    // Primary path (generatorMetadata)
    if (options.allMeta !== undefined) {
      const phaseMeta = options.allMeta.slice(prevWatermark);
      const generatorUsages: CortexStepUsage[] = [];
      for (const entry of phaseMeta) {
        const usage = entry?.chatModel?.usage;
        if (usage) {
          generatorUsages.push(usage);
        }
      }
      this.#phaseMetaWatermark = Math.max(prevWatermark, options.allMeta.length);

      if (generatorUsages.length > 0) {
        let maxKnownStepIndex = -1;
        for (const stepIdx of this.#stepUsageByIndex.keys()) {
          if (stepIdx > maxKnownStepIndex) {
            maxKnownStepIndex = stepIdx;
          }
          this.#emittedUsageStepIndices.add(stepIdx);
        }
        this.#consumedThroughStepIndex = Math.max(
          this.#consumedThroughStepIndex,
          this.#activePlannerStepIndex,
          maxKnownStepIndex,
        );
        return computeTurnUsage(generatorUsages);
      }
    }

    // Fallback path (step.metadata.usage)
    const unemitted: Array<[number, CortexStepUsage]> = [];
    for (const [stepIndex, usage] of this.#stepUsageByIndex.entries()) {
      if (
        stepIndex > this.#consumedThroughStepIndex &&
        !this.#emittedUsageStepIndices.has(stepIndex)
      ) {
        unemitted.push([stepIndex, usage]);
      }
    }
    unemitted.sort((a, b) => a[0] - b[0]);

    if (unemitted.length > 0) {
      let maxConsumedStepIndex = -1;
      const unemittedUsages: CortexStepUsage[] = [];
      for (const [stepIndex, usage] of unemitted) {
        this.#emittedUsageStepIndices.add(stepIndex);
        if (stepIndex > maxConsumedStepIndex) {
          maxConsumedStepIndex = stepIndex;
        }
        unemittedUsages.push(usage);
      }
      this.#consumedThroughStepIndex = Math.max(
        this.#consumedThroughStepIndex,
        this.#activePlannerStepIndex,
        maxConsumedStepIndex,
      );
      this.#phaseMetaWatermark = Math.max(
        this.#phaseMetaWatermark,
        prevWatermark + unemitted.length,
      );
      return computeTurnUsage(unemittedUsages);
    }

    return computeTurnUsage([]);
  }

  async #triggerToolBatchYield(): Promise<void> {
    if (this.#yieldingToolBatch || this.#terminated || this.#canceled || this.#phaseDone) {
      return;
    }

    this.#yieldingToolBatch = true;
    this.#clearMicroSettleTimer();
    this.#clearInactivityTimer();

    const batch = this.#arrivedCalls.splice(0, this.#arrivedCalls.length);
    if (batch.length === 0) {
      this.#yieldingToolBatch = false;
      return;
    }

    // Three-pass correlation:
    // 1. Exact (name, canonicalArgs) across arrived valid calls first so neither out-of-order
    //    normalized calls nor short-circuited calls can steal an exact valid sibling's slot.
    // 2. Drain any pending name-only short-circuited calls against remaining expected slots.
    // 3. Name-only fallback (or synthetic fallback ID) for remaining arrived calls.
    const activeBatch = batch.filter((arrived) => !arrived.settled);
    const correlated: Array<{
      readonly arrived: UncorrelatedCall;
      readonly toolCallId: string;
      readonly orderIndex: number | undefined;
    }> = [];
    const claimedIds = new Set<string>();
    const pendingFallback: UncorrelatedCall[] = [];

    for (const arrived of activeBatch) {
      const exact = this.#findAndConsumeExpectedToolCall(
        arrived.name,
        arrived.canonicalArgs,
        false,
      );
      if (exact !== undefined) {
        const toolCallId = this.#resolveCorrelatedId(exact, claimedIds);
        claimedIds.add(toolCallId);
        correlated.push({ arrived, toolCallId, orderIndex: exact.orderIndex });
      } else {
        pendingFallback.push(arrived);
      }
    }

    // Drain deferred round short-circuits ONLY when no unarrived valid sibling remains in this round
    // so a non-exact short-circuit can never steal an unarrived sibling's expected slot or retire its step.
    if (
      this.#deferredRoundShortCircuits.length > 0 &&
      this.#remainingExpectedToolCalls.length <=
        pendingFallback.length + this.#countNameMatchedDeferredShortCircuits()
    ) {
      this.#drainDeferredRoundShortCircuits();
    }

    for (const arrived of pendingFallback) {
      const fallbackMatch = this.#findAndConsumeExpectedToolCall(
        arrived.name,
        arrived.canonicalArgs,
        true,
      );
      const toolCallId = this.#resolveCorrelatedId(fallbackMatch, claimedIds);
      claimedIds.add(toolCallId);
      correlated.push({
        arrived,
        toolCallId,
        orderIndex: fallbackMatch?.orderIndex,
      });
    }

    // Emit tool calls and register parked IDs in plannerResponse.toolCalls declaration order
    // (stable sort keeps unmatched fallback calls in arrival order at the end).
    correlated.sort(
      (a, b) =>
        (a.orderIndex ?? Number.MAX_SAFE_INTEGER) - (b.orderIndex ?? Number.MAX_SAFE_INTEGER),
    );

    const yieldedCalls: TurnToolCall[] = [];

    for (const { arrived, toolCallId, orderIndex } of correlated) {
      // Re-bind abort listener so aborting while parked cleans up #parkedCalls
      arrived.signal.removeEventListener('abort', arrived.onAbort);
      const parked: ParkedCall = {
        toolCallId,
        orderIndex,
        name: arrived.name,
        args: arrived.args,
        signal: arrived.signal,
        resolve: arrived.resolve,
        reject: arrived.reject,
        onAbort: () => {},
        settled: false,
      };
      parked.onAbort = () => {
        if (parked.settled) {
          return;
        }
        parked.settled = true;
        this.#parkedCalls.delete(toolCallId);
        parked.reject(
          new LgsvrError('canceled', 'Parked tool call connection aborted', {
            retryable: false,
            cause: parked.signal.reason,
          }),
        );
        if (this.#parkedCalls.size === 0) {
          this.#resetInactivityTimer();
        }
        this.#maybeSettlePendingIdle();
      };
      parked.signal.addEventListener('abort', parked.onAbort, { once: true });
      this.#parkedCalls.set(toolCallId, parked);

      yieldedCalls.push({
        id: toolCallId,
        name: arrived.name,
        arguments: arrived.args,
      });
    }

    if (yieldedCalls.length === 0) {
      this.#yieldingToolBatch = false;
      this.#resetInactivityTimer();
      this.#maybeSettlePendingIdle();
      this.#evaluateYield();
      return;
    }

    let reevaluateAfterFinally = false;
    try {
      let allMeta: readonly GeneratorMetadataEntry[] | undefined;
      try {
        const metaRes = await this.#client.getCascadeTrajectoryGeneratorMetadata(
          { cascadeId: this.cascadeId },
          { signal: this.#settleAbortController.signal },
        );
        allMeta = Array.isArray(metaRes?.generatorMetadata)
          ? metaRes.generatorMetadata
          : undefined;
      } catch (err) {
        if (
          this.#terminated ||
          this.#canceled ||
          this.#settleAbortController.signal.aborted
        ) {
          return;
        }
        reportError('turn: fetch tool_use usage metadata', err);
        allMeta = undefined;
      }

      if (this.#terminated || this.#canceled) {
        return;
      }

      if (allMeta !== undefined) {
        const truncationErr = detectSilentContextTruncation(
          allMeta.slice(this.#baselineMetaCount),
        );
        if (truncationErr !== null) {
          this.#silentTruncationDetected = true;
          this.#failAndCancelTurn(truncationErr);
          return;
        }
      }

      // Filter aborted parked calls BEFORE advancing usage watermarks
      const stillParked = yieldedCalls.filter((tc) => this.#parkedCalls.has(tc.id));
      if (stillParked.length === 0) {
        reevaluateAfterFinally = true;
      } else {
        const usage = this.#collectPhaseUsage({ allMeta });
        this.#phaseSubstantiveOutput = true;
        this.#pendingEvents.push({ type: 'tool_use', toolCalls: stillParked, usage });
        this.#phaseDone = true;
        this.#wakeEventWaiter();
      }
    } finally {
      this.#yieldingToolBatch = false;
    }

    if (reevaluateAfterFinally && !this.#terminated && !this.#canceled) {
      this.#resetInactivityTimer();
      this.#maybeSettlePendingIdle();
      this.#evaluateYield();
    }
  }

  #findAndConsumeExpectedToolCall(
    name: string,
    canonicalArgs: string,
    allowNameFallback: boolean,
  ): ExpectedToolCall | undefined {
    let matchIdx = this.#remainingExpectedToolCalls.findIndex(
      (expected) =>
        expected.call.name === name &&
        canonicalizeArgumentsJson(expected.call.argumentsJson) === canonicalArgs,
    );

    if (matchIdx === -1 && allowNameFallback) {
      matchIdx = this.#remainingExpectedToolCalls.findIndex(
        (expected) => expected.call.name === name,
      );
    }

    if (matchIdx === -1) {
      return undefined;
    }

    const [matched] = this.#remainingExpectedToolCalls.splice(matchIdx, 1);
    return matched;
  }

  #resolveCorrelatedId(
    matched: ExpectedToolCall | undefined,
    claimedIds: ReadonlySet<string>,
  ): string {
    if (
      matched &&
      matched.call.id &&
      !this.#parkedCalls.has(matched.call.id) &&
      !claimedIds.has(matched.call.id)
    ) {
      return matched.call.id;
    }

    let fallbackId: string;
    do {
      this.#fallbackCallSeq += 1;
      fallbackId = `lgsvr_call_${this.#fallbackCallSeq}`;
    } while (this.#parkedCalls.has(fallbackId) || claimedIds.has(fallbackId));
    return fallbackId;
  }

  // -------------------------------------------------------------------------
  // Internal: IDLE Settlement, Error & Cancel Teardown
  // -------------------------------------------------------------------------

  #maybeSettlePendingIdle(): void {
    if (
      this.#pendingIdle &&
      this.parkedCallCount === 0 &&
      !this.#phaseDone &&
      !this.#terminated &&
      !this.#settlingIdle &&
      !this.#yieldingToolBatch
    ) {
      this.#settlingIdle = true;
      this.#clearMicroSettleTimer();
      this.#clearInactivityTimer();
      void this.#settleIdle();
    }
  }

  async #settleIdle(): Promise<void> {
    try {
      const settleOpts: ConnectCallOptions = {
        signal: this.#settleAbortController.signal,
      };
      const [newSteps, metaRes] = await Promise.all([
        fetchTrajectoryStepsFrom(
          this.#client,
          this.cascadeId,
          this.#baselineStepCount,
          settleOpts,
        ),
        this.#client.getCascadeTrajectoryGeneratorMetadata(
          { cascadeId: this.cascadeId },
          settleOpts,
        ),
      ]);

      if (this.#terminated) {
        return;
      }

      const finalStepCount = this.#baselineStepCount + newSteps.length;
      const allMeta = Array.isArray(metaRes?.generatorMetadata)
        ? metaRes.generatorMetadata
        : [];
      const truncationErr = detectSilentContextTruncation(
        allMeta.slice(this.#baselineMetaCount),
      );
      if (truncationErr !== null) {
        this.#silentTruncationDetected = true;
        this.#failTurn(truncationErr);
        return;
      }
      const unstreamedErrorStep = newSteps.find(
        (step) => step?.type === 'CORTEX_STEP_TYPE_ERROR_MESSAGE',
      );
      if (unstreamedErrorStep) {
        this.#processErrorStep(unstreamedErrorStep);
        return;
      }
      const finalMetaCount = allMeta.length;

      // Flush any unstreamed final cleaned thinking/text using absolute step index
      const stepsWithIndices: Array<{ stepIndex: number; step: CortexStep }> = [];
      for (let j = 0; j < newSteps.length; j++) {
        const step = newSteps[j];
        if (!step) {
          continue;
        }
        const absStepIndex = this.#baselineStepCount + j;
        stepsWithIndices.push({ stepIndex: absStepIndex, step });
        if (step.type !== 'CORTEX_STEP_TYPE_PLANNER_RESPONSE') {
          continue;
        }
        if (absStepIndex > this.#activePlannerStepIndex) {
          this.#activePlannerStepIndex = absStepIndex;
          this.#lastStopReason = 'stop';
        }
        this.#emitPlannerDeltas(absStepIndex, step, true);
        if (
          absStepIndex === this.#activePlannerStepIndex &&
          step.plannerResponse?.stopReason !== undefined
        ) {
          this.#lastStopReason = mapStopReason(step.plannerResponse.stopReason);
        }
      }

      // Empty-output guard (Spec §3.5 item 4; relaxed for continuation segments in §2.4)
      if (!this.#phaseSubstantiveOutput && !this.#allowEmptyOutput) {
        this.#failTurn(
          new LgsvrError('unavailable', 'provider stopped with: malformed_response', {
            retryable: true,
          }),
        );
        return;
      }

      const stopReason: 'stop' | 'length' =
        !this.#phaseSubstantiveOutput && this.#allowEmptyOutput
          ? 'stop'
          : this.#lastStopReason;

      // Per-phase watermark & occupancy usage calculation (Spec §3.2.B)
      const usage = this.#collectPhaseUsage({
        allMeta,
        stepsWithIndices,
      });

      this.#settledDeltaSteps = newSteps;
      this.#terminated = true;
      this.#clearInactivityTimer();
      this.#abortStreamSync();
      this.#pendingEvents.push({
        type: 'done',
        stopReason,
        usage,
        finalStepCount,
        finalMetaCount,
      });
      this.#phaseDone = true;
      this.#wakeEventWaiter();
    } catch (err) {
      if (this.#terminated) {
        return;
      }
      this.#failTurn(classifyCascadeError(err));
    }
  }

  #failTurn(error: LgsvrError): void {
    if (this.#terminated) {
      return;
    }
    this.#terminated = true;
    this.#clearMicroSettleTimer();
    this.#clearInactivityTimer();
    this.#notifyStreamOpen();
    this.#rejectAllPendingCallsSync(error);
    if (!this.#settleAbortController.signal.aborted) {
      this.#settleAbortController.abort(error);
    }
    this.#abortStreamSync();
    this.#pendingEvents.push({ type: 'error', error });
    this.#phaseDone = true;
    this.#wakeEventWaiter();
  }

  #rejectAllPendingCallsSync(error: LgsvrError): void {
    const uncorrelated = this.#arrivedCalls.splice(0, this.#arrivedCalls.length);
    for (const entry of uncorrelated) {
      entry.signal.removeEventListener('abort', entry.onAbort);
      if (!entry.settled) {
        entry.settled = true;
        entry.reject(error);
      }
    }

    const parked = Array.from(this.#parkedCalls.values());
    this.#parkedCalls.clear();
    for (const entry of parked) {
      entry.signal.removeEventListener('abort', entry.onAbort);
      if (!entry.settled) {
        entry.settled = true;
        entry.reject(error);
      }
    }
  }

  #abortStreamSync(): void {
    if (this.#streamAbortController !== null) {
      if (!this.#streamAbortController.signal.aborted) {
        this.#streamAbortController.abort();
      }
      this.#streamAbortController = null;
    }
    if (this.#streamGenerator !== null) {
      const gen = this.#streamGenerator;
      this.#streamGenerator = null;
      void Promise.resolve(gen.return()).catch((err) => reportError('turn: close stream', err));
    }
  }

  async #bestEffortCancelRpc(): Promise<void> {
    const rpcAbort = new AbortController();
    this.#cancelRpcAbortController = rpcAbort;
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      const abortPromise = new Promise<void>((resolve) => {
        if (rpcAbort.signal.aborted) {
          resolve();
          return;
        }
        rpcAbort.signal.addEventListener('abort', () => resolve(), { once: true });
      });

      const timeoutPromise = new Promise<void>((resolve) => {
        timer = setTimeout(() => {
          rpcAbort.abort();
          resolve();
        }, this.#cancelTimeoutMs);
      });

      const rpcPromise = Promise.resolve()
        .then(() => {
          if (rpcAbort.signal.aborted) {
            return undefined;
          }
          return this.#client.cancelCascadeInvocation(
            { cascadeId: this.cascadeId },
            { timeoutMs: this.#cancelTimeoutMs, signal: rpcAbort.signal },
          );
        })
        .then(() => undefined);

      await Promise.race([rpcPromise, timeoutPromise, abortPromise]);
    } catch (err) {
      if (!rpcAbort.signal.aborted) reportError('turn: CancelCascadeInvocation', err);
    } finally {
      if (this.#cancelRpcAbortController === rpcAbort) {
        this.#cancelRpcAbortController = null;
      }
      if (timer !== undefined) {
        clearTimeout(timer);
      }
    }
  }
}
