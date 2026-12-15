/// <reference types="node" />

/**
 * L4 Pi AI 1.9.1 streaming & provider adapter (Spec §2.2, §3.8.A).
 *
 * Translates between Pi 1.9.1 `TranscriptContext` / `SimpleStreamOptions` /
 * `AssistantMessageEventStream` / `LgsvrProviderModelConfig` and L3 `LgsvrRuntime`.
 *
 * Strictly L4: imports ONLY from `./types.ts`, `./runtime.ts`,
 * `@earendil-works/pi-ai`, and Node built-ins.
 */

import {
  createAssistantMessageEventStream,
  getCurrentSystemPrompt,
  getCurrentTools,
  isContextOverflow,
  isRetryableAssistantError,
  renderSystemMessageUpdate,
} from '@earendil-works/pi-ai';
import type {
  Api,
  AssistantMessage,
  AssistantMessageEventStream,
  JsonObject,
  Message,
  Model,
  RefreshModelsContext,
  SimpleStreamOptions,
  TextContent,
  ThinkingContent,
  ThinkingLevel,
  ThinkingLevelMap,
  Tool,
  ToolCall,
  TranscriptContext,
  Usage,
} from '@earendil-works/pi-ai';
import type { LgsvrRuntime } from './runtime.ts';
import {
  DEFAULT_CONTEXT_WINDOW,
  DEFAULT_MAX_OUTPUT_TOKENS,
  LgsvrError,
  THINKING_LEVEL_ORDER,
  isPlainRecord,
  redactSecrets,
  reportError,
} from './types.ts';
import type {
  CascadeMediaItem,
  CatalogModel,
  McpToolContentItem,
  NormalizedAssistantMessage,
  NormalizedMessage,
  NormalizedToolResultMessage,
  NormalizedUserMessage,
  PiToolDef,
  RuntimeTurnRequest,
  TurnEvent,
  TurnToolCall,
  TurnUsage,
} from './types.ts';

export const PROVIDER_ID = 'antigravity-lgsvr';
export const PROVIDER_API = 'antigravity-lgsvr';
export const PROVIDER_BASE_URL = 'lgsvr://local';
export const PROVIDER_API_KEY = 'local-lgsvr';
export const LGSVR_TURN_PAYLOAD_BRAND = Symbol.for('pi-agy-lgsvr.turn-payload');

const MIN_VALID_CONTEXT_WINDOW = 1_024;
const INTERRUPTED_TOOL_RESULT_TEXT =
  'Tool execution was interrupted before a result was recorded.';

const VALID_THINKING_LEVEL_SET: ReadonlySet<string> = new Set<string>(THINKING_LEVEL_ORDER);

export interface LgsvrProviderModelConfig {
  id: string;
  name: string;
  input: ('text' | 'image')[];
  reasoning: boolean;
  thinkingLevelMap?: ThinkingLevelMap;
  cost: { input: number; output: number; cacheRead: number; cacheWrite: number };
  contextWindow: number;
  maxTokens: number;
}

function createZeroUsage(): Usage {
  return {
    input: 0,
    output: 0,
    cacheRead: 0,
    cacheWrite: 0,
    totalTokens: 0,
    cost: {
      input: 0,
      output: 0,
      cacheRead: 0,
      cacheWrite: 0,
      total: 0,
    },
  };
}

function toPiUsage(usage: TurnUsage): Usage {
  return {
    input: usage.input,
    output: usage.output,
    cacheRead: usage.cacheRead,
    cacheWrite: usage.cacheWrite,
    ...(usage.thinkingOutput !== undefined ? { reasoning: usage.thinkingOutput } : {}),
    totalTokens: usage.totalTokens,
    cost: {
      input: 0,
      output: 0,
      cacheRead: 0,
      cacheWrite: 0,
      total: 0,
    },
  };
}

function toJsonObject(value: unknown): JsonObject {
  if (!isPlainRecord(value)) {
    return {};
  }
  try {
    const cloned: unknown = JSON.parse(JSON.stringify(value));
    return isPlainRecord(cloned) ? (cloned as JsonObject) : {};
  } catch (err) {
    reportError('adapter: serialize tool arguments', err);
    return {};
  }
}

function toInputSchema(parameters: unknown): Record<string, unknown> {
  if (!isPlainRecord(parameters)) {
    return { type: 'object', properties: {} };
  }
  try {
    const cloned: unknown = JSON.parse(JSON.stringify(parameters));
    return isPlainRecord(cloned) ? cloned : { type: 'object', properties: {} };
  } catch (err) {
    reportError('adapter: serialize tool schema', err);
    return { type: 'object', properties: {} };
  }
}

function resolveThinkingLevelMap(model: CatalogModel): ThinkingLevelMap | undefined {
  if (!model.supportsThinking) {
    return undefined;
  }

  const map: ThinkingLevelMap = {
    off: null,
    minimal: null,
    low: null,
    medium: null,
    high: null,
    xhigh: null,
    max: null,
  };

  if (model.effortVariants !== undefined) {
    let hasVariant = false;
    for (const tier of THINKING_LEVEL_ORDER) {
      if (model.effortVariants[tier] !== undefined) {
        map[tier] = tier;
        hasVariant = true;
      }
    }
    if (hasVariant) {
      return map;
    }
  }

  const normalized =
    typeof model.thinkingLevel === 'string'
      ? model.thinkingLevel.trim().replace(/^thinking_level_/i, '').toLowerCase()
      : '';
  const tier: ThinkingLevel = VALID_THINKING_LEVEL_SET.has(normalized)
    ? (normalized as ThinkingLevel)
    : 'medium';
  map[tier] = tier;
  return map;
}

/**
 * Maps live L0 `CatalogModel[]` entries to Pi 1.9.1 `LgsvrProviderModelConfig[]`
 * with multi-tier or wire-honest pinned `thinkingLevelMap` (Spec §2.6, §3.8.A).
 */
export function toProviderModelConfigs(
  models: readonly CatalogModel[],
): LgsvrProviderModelConfig[] {
  return models.map((model): LgsvrProviderModelConfig => {
    const rawContext = Number.isFinite(model.contextWindow)
      ? Math.floor(model.contextWindow)
      : 0;
    const contextWindow =
      rawContext >= MIN_VALID_CONTEXT_WINDOW ? rawContext : DEFAULT_CONTEXT_WINDOW;

    const rawMaxOutput = Number.isFinite(model.maxOutputTokens)
      ? Math.floor(model.maxOutputTokens)
      : 0;
    const maxTokens = Math.min(
      rawMaxOutput > 0 ? rawMaxOutput : DEFAULT_MAX_OUTPUT_TOKENS,
      contextWindow,
    );

    const reasoning = Boolean(model.supportsThinking);
    const thinkingLevelMap = resolveThinkingLevelMap(model);

    return {
      id: model.id,
      name: model.name,
      input: model.supportsImages ? ['text', 'image'] : ['text'],
      reasoning,
      ...(thinkingLevelMap !== undefined ? { thinkingLevelMap } : {}),
      cost: {
        input: 0,
        output: 0,
        cacheRead: 0,
        cacheWrite: 0,
      },
      contextWindow,
      maxTokens,
    };
  });
}

/**
 * Converts Pi 1.9.1 tool declarations to L0 `PiToolDef[]`.
 */
export function toPiToolDefs(tools: readonly Tool[]): PiToolDef[] {
  return tools.map((tool): PiToolDef => ({
    name: tool.name,
    ...(tool.description ? { description: tool.description } : {}),
    inputSchema: toInputSchema(tool.parameters),
  }));
}

function countLeadingSystemMessages(messages: readonly Message[]): number {
  let index = 0;
  while (index < messages.length && messages[index]?.role === 'system') {
    index += 1;
  }
  return index;
}

/**
 * Converts Pi 1.9.1 transcript messages into L0 `NormalizedMessage[]` (Spec §3.8.A):
 * - Skips contiguous leading `role === 'system'` messages (folded into `systemPrompt`).
 * - Drops `AssistantMessage` entries with `stopReason === 'error' || stopReason === 'aborted'`.
 * - Synthesizes `isError: true` `toolResult` entries in order whenever a subsequent
 *   `user`, `system`, or `assistant` message appears before matching `toolResult`s
 *   arrive for all `toolCalls` of the preceding valid `assistant` message.
 * - Renders mid-conversation `role === 'system'` messages via `renderSystemMessageUpdate`
 *   with `systemUpdate: true` and zero XML tags in L4 (omitting empty tool-only deltas).
 */
export function normalizePiMessages(messages: readonly Message[]): NormalizedMessage[] {
  const normalized: NormalizedMessage[] = [];
  const leadingEnd = countLeadingSystemMessages(messages);
  let pendingToolCalls: Array<{ id: string; name: string }> = [];

  const flushPendingToolCalls = (): void => {
    if (pendingToolCalls.length === 0) {
      return;
    }
    for (const tc of pendingToolCalls) {
      normalized.push({
        role: 'toolResult',
        toolCallId: tc.id,
        toolName: tc.name,
        content: [{ type: 'text', text: INTERRUPTED_TOOL_RESULT_TEXT }],
        isError: true,
      });
    }
    pendingToolCalls = [];
  };

  for (let i = leadingEnd; i < messages.length; i += 1) {
    const msg = messages[i];
    if (msg === undefined) {
      continue;
    }

    switch (msg.role) {
      case 'system': {
        flushPendingToolCalls();
        const updateText = renderSystemMessageUpdate(msg);
        if (updateText.trim().length > 0) {
          normalized.push({
            role: 'user',
            text: updateText,
            images: [],
            systemUpdate: true,
          });
        }
        break;
      }

      case 'user': {
        flushPendingToolCalls();
        if (typeof msg.content === 'string') {
          normalized.push({
            role: 'user',
            text: msg.content,
            images: [],
          });
          break;
        }
        const textParts: string[] = [];
        const images: CascadeMediaItem[] = [];
        for (const block of msg.content) {
          if (block.type === 'text') {
            textParts.push(block.text);
          } else if (block.type === 'image') {
            images.push({
              mimeType: block.mimeType,
              inlineData: block.data,
            });
          }
        }
        normalized.push({
          role: 'user',
          text: textParts.join('\n'),
          images,
        });
        break;
      }

      case 'assistant': {
        flushPendingToolCalls();
        if (msg.stopReason === 'error' || msg.stopReason === 'aborted') {
          break;
        }

        const textParts: string[] = [];
        const thinkingParts: string[] = [];
        const toolCalls: TurnToolCall[] = [];

        for (const block of msg.content) {
          if (block.type === 'text') {
            textParts.push(block.text);
          } else if (block.type === 'thinking') {
            thinkingParts.push(block.thinking);
          } else if (block.type === 'toolCall') {
            toolCalls.push({
              id: block.id,
              name: block.name,
              arguments: isPlainRecord(block.arguments) ? block.arguments : {},
            });
          }
        }

        normalized.push({
          role: 'assistant',
          text: textParts.join(''),
          thinking: thinkingParts.join(''),
          toolCalls,
        });
        pendingToolCalls = toolCalls.map((tc) => ({ id: tc.id, name: tc.name }));
        break;
      }

      case 'toolResult': {
        const matchIdx = pendingToolCalls.findIndex((tc) => tc.id === msg.toolCallId);
        if (matchIdx !== -1) {
          pendingToolCalls.splice(matchIdx, 1);
        }
        const content: McpToolContentItem[] = [];
        for (const item of msg.content) {
          if (item.type === 'text') {
            content.push({ type: 'text', text: item.text });
          } else if (item.type === 'image') {
            content.push({
              type: 'image',
              data: item.data,
              mimeType: item.mimeType,
            });
          }
        }
        normalized.push({
          role: 'toolResult',
          toolCallId: msg.toolCallId,
          toolName: msg.toolName,
          content,
          isError: Boolean(msg.isError),
        });
        break;
      }
    }
  }

  return normalized;
}

/**
 * Builds an L0 `RuntimeTurnRequest` from Pi 1.9.1 `Model`, `TranscriptContext`,
 * and `SimpleStreamOptions` (Spec §3.8.A).
 */
export function buildRuntimeTurnRequest(
  model: Model<Api>,
  context: TranscriptContext,
  options?: SimpleStreamOptions,
): RuntimeTurnRequest {
  const leadingEnd = countLeadingSystemMessages(context.messages);
  const leadingSystemMessages = context.messages.slice(0, leadingEnd);
  const systemPrompt = getCurrentSystemPrompt(leadingSystemMessages);
  const activeTools = getCurrentTools(context.messages);
  const tools = toPiToolDefs(activeTools);
  const messages = normalizePiMessages(context.messages);

  const sessionId =
    typeof options?.sessionId === 'string' && options.sessionId.trim().length > 0
      ? options.sessionId
      : undefined;

  const ephemeral =
    options?.disableContinuation === true ||
    options?.cacheRetention === 'none' ||
    sessionId === undefined;

  const reasoningEffort =
    typeof options?.reasoning === 'string' && options.reasoning.length > 0
      ? options.reasoning
      : undefined;

  return {
    ...(sessionId !== undefined ? { sessionId } : {}),
    ephemeral,
    modelId: model.id,
    ...(reasoningEffort !== undefined ? { reasoningEffort } : {}),
    systemPrompt,
    tools,
    messages,
    ...(options?.signal !== undefined ? { signal: options.signal } : {}),
  };
}

function makeErrorProbeMessage(errorMessage: string): AssistantMessage {
  return {
    role: 'assistant',
    content: [],
    api: PROVIDER_API,
    provider: PROVIDER_ID,
    model: 'probe',
    usage: createZeroUsage(),
    stopReason: 'error',
    errorMessage,
    timestamp: 0,
  };
}

function scrubNonOverflowTriggers(text: string): string {
  return text
    .replace(/\b(Throttling error|Service unavailable)\s*:/gi, 'Overflow detail:')
    .replace(/rate\s*limit/gi, 'limit')
    .replace(/too\s+many\s+requests/gi, 'excessive input');
}

function scrubNonRetryableLimitTriggers(text: string): string {
  return text
    .replace(/GoUsageLimitError/gi, 'TransientLimitNotice')
    .replace(/FreeUsageLimitError/gi, 'TransientTierNotice')
    .replace(/Monthly usage limit reached/gi, 'temporary window reached')
    .replace(/available balance/gi, 'account allowance')
    .replace(/insufficient_quota/gi, 'temporary_throttle')
    .replace(/out of budget/gi, 'temporarily throttled')
    .replace(/quota exceeded/gi, 'rate window saturated')
    .replace(/payment required/gi, 'throttled')
    .replace(/billing/gi, 'account')
    .replace(/subscription_sharing_[a-z0-9_]*/gi, 'shared_rate_window_throttled')
    .replace(/"code"\s*:\s*"?1308(?![0-9])"?/gi, '"code":"code1308x"')
    .replace(
      /reached (?:your monthly|today's) [^\n.;,]*?(?:allowance|limit)/gi,
      'hit temporary burst cap',
    )
    .replace(/Monthly Google AI Ultra allowance reached/gi, 'temporary burst cap reached')
    .replace(/is not available on the Google AI Ultra plan/gi, 'temporarily throttled on plan');
}

function scrubOverflowTriggers(text: string): string {
  return text
    .replace(/^([\w -]+ API error )\(413\):/i, '$1(code413x):')
    .replace(/^413(?=\s|:|$)/i, 'code413x')
    .replace(/^4(00|13)\s*(?:status code)?\s*\(no body\)/i, 'code4$1x (empty body)')
    .replace(/prompt too long;\s*exceeded (?:max )?context length/gi, 'input bounds fault')
    .replace(/prompt (?:is )?too long/gi, 'input rejected')
    .replace(/prompt exceeds max length/gi, 'input length rejected')
    .replace(/request_too_large/gi, 'payload_rejected')
    .replace(/decoded body exceeds (\d+) bytes/gi, 'decoded body above $1 byte cap')
    .replace(/input is too long for requested model/gi, 'input rejected for model')
    .replace(/exceeds the context window/gi, 'above model limit')
    .replace(/maximum context length/gi, 'model size cap')
    .replace(/context window exceeded/gi, 'context limit fault')
    .replace(/context window exceeds limit/gi, 'context cap fault')
    .replace(/input token count([^\n]*?)exceeds the maximum/gi, 'input token count$1above cap')
    .replace(/maximum prompt length is (\d+)/gi, 'prompt cap is $1')
    .replace(/reduce the length of the messages/gi, 'shorten message payload')
    .replace(/maximum allowed input length/gi, 'allowed input cap')
    .replace(/model'?s context length/gi, 'model cap')
    .replace(/exceeds the limit of (\d+)/gi, 'above cap of $1')
    .replace(/exceeds the available context size/gi, 'above configured size')
    .replace(/greater than the context length/gi, 'above configured cap')
    .replace(/exceeded model token limit/gi, 'hit model cap')
    .replace(/prompt has ([\d,]+) tokens?,?\s*but the configured context size/gi, 'input $1 vs configured size')
    .replace(/model_context_window_exceeded/gi, 'model_cap_fault')
    .replace(/range of input length should be/gi, 'input bounds mismatch')
    .replace(/context[_ ]length[_ ]exceeded/gi, 'context_cap_fault')
    .replace(/too many tokens/gi, 'token cap fault')
    .replace(/token limit exceeded/gi, 'token cap fault');
}

function scrubRetryableTriggers(text: string): string {
  return text
    .replace(/^throttling error:/gi, 'request error:')
    .replace(/(?<![a-z0-9])(429|500|502|503|504|520|524|525)(?![a-z0-9])/gi, 'code$1x')
    .replace(/overloaded/gi, 'rejected')
    .replace(/server_busy/gi, 'server_rejected')
    .replace(/servers are currently busy/gi, 'request rejected by server')
    .replace(/currently experiencing high demand/gi, 'request rejected')
    .replace(/model is at capacity/gi, 'model unavailable for request')
    .replace(/admission ceiling/gi, 'admission policy')
    .replace(/rate.?limit/gi, 'usage_cap')
    .replace(/too many requests/gi, 'request cap reached')
    .replace(/rate increased too quickly/gi, 'usage cap reached')
    .replace(/service.?(?:is.?)?(?:temporarily.?)?unavailable/gi, 'service rejected request')
    .replace(/provider.?(?:is.?)?temporarily.?unavailable/gi, 'provider rejected request')
    .replace(/server.?error/gi, 'server_fault')
    .replace(/internal.?error/gi, 'internal_fault')
    .replace(/provider.?returned.?(?:an.?)?error/gi, 'provider rejected request')
    .replace(/"type"\s*:\s*"api_error"/gi, '"type":"permanent_failure"')
    .replace(/exceeded request buffer limit while retrying upstream/gi, 'request buffer rejected')
    .replace(/unable to forward upstream/gi, 'unable to forward request')
    .replace(/upstream.?request.?failed/gi, 'remote request rejected')
    .replace(/upstream_stream_read_error/gi, 'remote_read_failure')
    .replace(/stream was interrupted/gi, 'operation halted')
    .replace(/http\/?2 stream failed/gi, 'protocol call failed')
    .replace(/upstream.?sse.?stream.?failed/gi, 'remote event channel failed')
    .replace(/upstream.?connect/gi, 'remote_link')
    .replace(/network.?error/gi, 'transport_fault')
    .replace(/connection to the provider was reset/gi, 'link to provider dropped')
    .replace(/connection reset by peer/gi, 'link dropped by peer')
    .replace(/connection.?error/gi, 'link_fault')
    .replace(/connection.?refused/gi, 'link_rejected')
    .replace(/connection.?lost/gi, 'link_dropped')
    .replace(/connection.?closed/gi, 'link_ended')
    .replace(/other side closed/gi, 'peer ended')
    .replace(/fetch failed/gi, 'call rejected')
    .replace(/request to (\S+) failed,\s*reason:/gi, 'request to $1 rejected, detail:')
    .replace(/getaddrinfo/gi, 'dns_lookup')
    .replace(/(?<![a-z0-9_])(ECONNRESET|ECONNABORTED|ECONNREFUSED|ETIMEDOUT|EPIPE)(?![a-z0-9_])/gi, 'err$1x')
    .replace(/enotfound/gi, 'host_not_found')
    .replace(/eai_again/gi, 'dns_lookup_failure')
    .replace(/reset before headers/gi, 'aborted before headers')
    .replace(/socket hang up/gi, 'channel ended')
    .replace(/socket connection was closed/gi, 'channel was ended')
    .replace(/timed? out/gi, 'deadline reached')
    .replace(/timeout/gi, 'deadline')
    .replace(/terminated/gi, 'halted')
    .replace(/websocket.?connection.?limit.?reached/gi, 'ws_limit_hit')
    .replace(/websocket.?closed/gi, 'ws_ended')
    .replace(/websocket.?error/gi, 'ws_fault')
    .replace(/stream ended before message_stop/gi, 'response halted early')
    .replace(/stream ended before a terminal response event/gi, 'response halted prior to completion')
    .replace(/ended without/gi, 'completed missing')
    .replace(/http2 request did not get a response/gi, 'protocol request got no reply')
    .replace(/provider finish_reason:\s*error/gi, 'provider finish_reason: failed')
    .replace(/provider stopped with:\s*malformed_response/gi, 'provider halted with: invalid_payload')
    .replace(/provider stopped with:\s*error/gi, 'provider halted with: failure')
    .replace(/returned an empty response/gi, 'produced no content')
    .replace(/stopped before completing the response/gi, 'halted prior to completion')
    .replace(/stream disconnected before completion/gi, 'channel detached prior to completion')
    .replace(/cut short after the reply had begun/gi, 'truncated after reply started')
    .replace(/ended the response before it was complete/gi, 'halted reply prior to completion')
    .replace(/reported a failure while generating the response/gi, 'signaled a fault during generation')
    .replace(/pending stream has been canceled/gi, 'pending channel was aborted')
    .replace(/retry delay/gi, 'backoff window')
    .replace(/you can retry your request/gi, 'check request parameters')
    .replace(/try your request again/gi, 'check request configuration')
    .replace(/please retry your request/gi, 'please check your request')
    .replace(/repeat the request later/gi, 'check request state')
    .replace(/resourceexhausted/gi, 'QuotaDepleted')
    .replace(/subscription_sharing_usage_unavailable/gi, 'subscription_sharing_usage_denied')
    .replace(/subscription_sharing_user_unavailable/gi, 'subscription_sharing_user_denied');
}

/**
 * Formats an error into a redacted `AssistantMessage.errorMessage` guaranteed to
 * classify accurately under `@earendil-works/pi-ai` `isContextOverflow` and
 * `isRetryableAssistantError` (Spec §3.8.A).
 */
export function formatPiErrorMessage(error: unknown): string {
  const rawMessage =
    error instanceof Error
      ? error.message
      : typeof error === 'string'
        ? error
        : String(error);
  const redacted = redactSecrets(rawMessage).trim();

  // 1. Context overflow
  if (
    error instanceof LgsvrError &&
    error.code === 'invalid_argument' &&
    /^context window exceeded(?:\s*:|$)/i.test(redacted)
  ) {
    const rawDetail = redacted.replace(/^context window exceeded\s*:?\s*/i, '').trim();
    const detail = scrubRetryableTriggers(scrubNonOverflowTriggers(rawDetail)).trim();
    const candidate =
      detail.length > 0
        ? `context window exceeded: ${detail}`
        : 'context window exceeded: input exceeds model context limit';
    const probe = makeErrorProbeMessage(candidate);
    if (isContextOverflow(probe) && !isRetryableAssistantError(probe)) {
      return candidate;
    }
    return 'context window exceeded: input exceeds model context limit';
  }

  // 2. Retryable transient failure
  if (error instanceof LgsvrError && error.retryable) {
    if (/^provider stopped with:\s*malformed_response\b/i.test(redacted)) {
      const rawTail = redacted
        .replace(/^provider stopped with:\s*malformed_response\s*:?\s*/i, '')
        .trim();
      const cleanTail = scrubOverflowTriggers(scrubNonRetryableLimitTriggers(rawTail)).trim();
      const candidate =
        cleanTail.length > 0
          ? `provider stopped with: malformed_response (${cleanTail})`
          : 'provider stopped with: malformed_response';
      const probe = makeErrorProbeMessage(candidate);
      if (!isContextOverflow(probe) && isRetryableAssistantError(probe)) {
        return candidate;
      }
      return 'provider stopped with: malformed_response';
    }

    const isRateLimit =
      error.code === 'resource_exhausted' ||
      error.httpStatus === 429 ||
      /^429\b/i.test(redacted) ||
      /rate\s*limit/i.test(redacted);

    const stripped = isRateLimit
      ? redacted.replace(/^(?:429\s+)?rate\s*limit(?:\s+exceeded)?\s*:?\s*/i, '').trim()
      : redacted
          .replace(/^(?:503\s+)?service\s+(?:is\s+)?(?:temporarily\s+)?unavailable\s*:?\s*/i, '')
          .trim();

    const cleanDetail = scrubOverflowTriggers(scrubNonRetryableLimitTriggers(stripped)).trim();
    const prefix = isRateLimit ? '429 rate limit exceeded' : '503 service unavailable';
    const candidate = cleanDetail.length > 0 ? `${prefix}: ${cleanDetail}` : prefix;
    const probe = makeErrorProbeMessage(candidate);
    if (!isContextOverflow(probe) && isRetryableAssistantError(probe)) {
      return candidate;
    }
    return prefix;
  }

  // 3. Non-retryable permanent failure
  const scrubbed = scrubRetryableTriggers(scrubOverflowTriggers(redacted)).trim();
  const fallbackLabel = error instanceof LgsvrError ? error.code : 'failed';
  const candidate = scrubbed.length > 0 ? scrubbed : `Permanent provider failure (${fallbackLabel})`;
  const probe = makeErrorProbeMessage(candidate);
  if (!isContextOverflow(probe) && !isRetryableAssistantError(probe)) {
    return candidate;
  }
  return `Permanent provider failure (${fallbackLabel})`;
}

function parseValidatedTools(rawTools: unknown): PiToolDef[] {
  if (!Array.isArray(rawTools)) {
    throw new LgsvrError('invalid_argument', 'Invalid onPayload replacement: tools must be an array', {
      retryable: false,
    });
  }
  return rawTools.map((item, idx): PiToolDef => {
    if (!isPlainRecord(item)) {
      throw new LgsvrError(
        'invalid_argument',
        `Invalid onPayload replacement: tools[${idx}] must be a plain object`,
        { retryable: false },
      );
    }
    const name = item['name'];
    if (typeof name !== 'string' || name.trim().length === 0) {
      throw new LgsvrError(
        'invalid_argument',
        `Invalid onPayload replacement: tools[${idx}].name must be a non-empty string`,
        { retryable: false },
      );
    }
    const description = item['description'];
    if (description !== undefined && typeof description !== 'string') {
      throw new LgsvrError(
        'invalid_argument',
        `Invalid onPayload replacement: tools[${idx}].description must be a string`,
        { retryable: false },
      );
    }
    const inputSchema = item['inputSchema'];
    if (!isPlainRecord(inputSchema)) {
      throw new LgsvrError(
        'invalid_argument',
        `Invalid onPayload replacement: tools[${idx}].inputSchema must be a plain object`,
        { retryable: false },
      );
    }
    return {
      name,
      ...(description !== undefined ? { description } : {}),
      inputSchema,
    };
  });
}

function parseValidatedMessages(rawMessages: unknown): NormalizedMessage[] {
  if (!Array.isArray(rawMessages)) {
    throw new LgsvrError(
      'invalid_argument',
      'Invalid onPayload replacement: messages must be an array',
      { retryable: false },
    );
  }

  return rawMessages.map((item, idx): NormalizedMessage => {
    if (!isPlainRecord(item)) {
      throw new LgsvrError(
        'invalid_argument',
        `Invalid onPayload replacement: messages[${idx}] must be a plain object`,
        { retryable: false },
      );
    }
    const role = item['role'];
    if (role === 'user') {
      const text = item['text'];
      const rawImages = item['images'];
      const systemUpdate = item['systemUpdate'];
      if (typeof text !== 'string' || !Array.isArray(rawImages)) {
        throw new LgsvrError(
          'invalid_argument',
          `Invalid onPayload replacement: messages[${idx}] user message requires string text and images array`,
          { retryable: false },
        );
      }
      if (systemUpdate !== undefined && typeof systemUpdate !== 'boolean') {
        throw new LgsvrError(
          'invalid_argument',
          `Invalid onPayload replacement: messages[${idx}].systemUpdate must be a boolean`,
          { retryable: false },
        );
      }
      const images: CascadeMediaItem[] = rawImages.map((img, imgIdx) => {
        if (
          !isPlainRecord(img) ||
          typeof img['mimeType'] !== 'string' ||
          typeof img['inlineData'] !== 'string'
        ) {
          throw new LgsvrError(
            'invalid_argument',
            `Invalid onPayload replacement: messages[${idx}].images[${imgIdx}] is invalid`,
            { retryable: false },
          );
        }
        return {
          mimeType: img['mimeType'],
          inlineData: img['inlineData'],
        };
      });
      const userMsg: NormalizedUserMessage = {
        role: 'user',
        text,
        images,
        ...(systemUpdate !== undefined ? { systemUpdate } : {}),
      };
      return userMsg;
    }

    if (role === 'assistant') {
      const text = item['text'];
      const thinking = item['thinking'];
      const rawToolCalls = item['toolCalls'];
      if (
        typeof text !== 'string' ||
        typeof thinking !== 'string' ||
        !Array.isArray(rawToolCalls)
      ) {
        throw new LgsvrError(
          'invalid_argument',
          `Invalid onPayload replacement: messages[${idx}] assistant message shape is invalid`,
          { retryable: false },
        );
      }
      const toolCalls: TurnToolCall[] = rawToolCalls.map((tc, tcIdx) => {
        if (
          !isPlainRecord(tc) ||
          typeof tc['id'] !== 'string' ||
          typeof tc['name'] !== 'string' ||
          !isPlainRecord(tc['arguments'])
        ) {
          throw new LgsvrError(
            'invalid_argument',
            `Invalid onPayload replacement: messages[${idx}].toolCalls[${tcIdx}] is invalid`,
            { retryable: false },
          );
        }
        return {
          id: tc['id'],
          name: tc['name'],
          arguments: tc['arguments'],
        };
      });
      const assistantMsg: NormalizedAssistantMessage = {
        role: 'assistant',
        text,
        thinking,
        toolCalls,
      };
      return assistantMsg;
    }

    if (role === 'toolResult') {
      const toolCallId = item['toolCallId'];
      const toolName = item['toolName'];
      const isError = item['isError'];
      const rawContent = item['content'];
      if (
        typeof toolCallId !== 'string' ||
        typeof toolName !== 'string' ||
        typeof isError !== 'boolean' ||
        !Array.isArray(rawContent)
      ) {
        throw new LgsvrError(
          'invalid_argument',
          `Invalid onPayload replacement: messages[${idx}] toolResult message shape is invalid`,
          { retryable: false },
        );
      }
      const content: McpToolContentItem[] = rawContent.map((c, cIdx) => {
        if (!isPlainRecord(c)) {
          throw new LgsvrError(
            'invalid_argument',
            `Invalid onPayload replacement: messages[${idx}].content[${cIdx}] must be an object`,
            { retryable: false },
          );
        }
        if (c['type'] === 'text' && typeof c['text'] === 'string') {
          return { type: 'text', text: c['text'] };
        }
        if (
          c['type'] === 'image' &&
          typeof c['data'] === 'string' &&
          typeof c['mimeType'] === 'string'
        ) {
          return { type: 'image', data: c['data'], mimeType: c['mimeType'] };
        }
        throw new LgsvrError(
          'invalid_argument',
          `Invalid onPayload replacement: messages[${idx}].content[${cIdx}] has invalid content item`,
          { retryable: false },
        );
      });
      const toolResultMsg: NormalizedToolResultMessage = {
        role: 'toolResult',
        toolCallId,
        toolName,
        content,
        isError,
      };
      return toolResultMsg;
    }

    throw new LgsvrError(
      'invalid_argument',
      `Invalid onPayload replacement: messages[${idx}].role "${String(role)}" is unsupported`,
      { retryable: false },
    );
  });
}

function validateAndRebindTurnRequest(
  candidate: unknown,
  original: RuntimeTurnRequest,
  signal: AbortSignal | undefined,
): RuntimeTurnRequest {
  if (!isPlainRecord(candidate)) {
    throw new LgsvrError(
      'invalid_argument',
      'Invalid onPayload replacement: expected plain RuntimeTurnRequest object',
      { retryable: false },
    );
  }

  const modelId = candidate['modelId'];
  if (typeof modelId !== 'string' || modelId.trim().length === 0) {
    throw new LgsvrError(
      'invalid_argument',
      'Invalid onPayload replacement: modelId must be a non-empty string',
      { retryable: false },
    );
  }

  const systemPrompt = candidate['systemPrompt'];
  if (typeof systemPrompt !== 'string') {
    throw new LgsvrError(
      'invalid_argument',
      'Invalid onPayload replacement: systemPrompt must be a string',
      { retryable: false },
    );
  }

  let sessionId: string | undefined;
  if ('sessionId' in candidate && candidate['sessionId'] !== undefined) {
    if (typeof candidate['sessionId'] !== 'string') {
      throw new LgsvrError(
        'invalid_argument',
        'Invalid onPayload replacement: sessionId must be a string',
        { retryable: false },
      );
    }
    sessionId = candidate['sessionId'].trim().length > 0 ? candidate['sessionId'] : undefined;
  } else if (!('sessionId' in candidate)) {
    sessionId = original.sessionId;
  }

  let ephemeral: boolean;
  if ('ephemeral' in candidate && candidate['ephemeral'] !== undefined) {
    if (typeof candidate['ephemeral'] !== 'boolean') {
      throw new LgsvrError(
        'invalid_argument',
        'Invalid onPayload replacement: ephemeral must be a boolean',
        { retryable: false },
      );
    }
    ephemeral = candidate['ephemeral'] || sessionId === undefined;
  } else {
    ephemeral = original.ephemeral || sessionId === undefined;
  }

  let reasoningEffort: string | undefined;
  if ('reasoningEffort' in candidate) {
    if (candidate['reasoningEffort'] !== undefined) {
      if (typeof candidate['reasoningEffort'] !== 'string') {
        throw new LgsvrError(
          'invalid_argument',
          'Invalid onPayload replacement: reasoningEffort must be a string',
          { retryable: false },
        );
      }
      reasoningEffort =
        candidate['reasoningEffort'].length > 0 ? candidate['reasoningEffort'] : undefined;
    }
  } else {
    reasoningEffort = original.reasoningEffort;
  }

  const tools = parseValidatedTools(candidate['tools']);
  const messages = parseValidatedMessages(candidate['messages']);

  return {
    ...(sessionId !== undefined ? { sessionId } : {}),
    ephemeral,
    modelId,
    ...(reasoningEffort !== undefined ? { reasoningEffort } : {}),
    systemPrompt,
    tools,
    messages,
    ...(signal !== undefined ? { signal } : {}),
  };
}

/**
 * Creates the Pi 1.9.1 `refreshModels` callback backed by `LgsvrRuntime` (Spec §3.8.A).
 *
 * When `context.allowNetwork === false`, returns `toProviderModelConfigs(runtime.peekCachedModels())`
 * with zero network / server-spawn I/O (never spawning `language_server.exe` and never clobbering cached live models).
 */
export function createRefreshModels(
  runtime: LgsvrRuntime,
): (context: RefreshModelsContext) => Promise<LgsvrProviderModelConfig[]> {
  return async (context: RefreshModelsContext): Promise<LgsvrProviderModelConfig[]> => {
    if (context?.allowNetwork === false) {
      return toProviderModelConfigs(runtime.peekCachedModels());
    }

    const liveModels = await runtime.listModels({
      ...(context?.force !== undefined ? { force: context.force } : {}),
      ...(context?.signal !== undefined ? { signal: context.signal } : {}),
    });

    return toProviderModelConfigs(liveModels);
  };
}

/**
 * Creates the Pi 1.9.1 `streamSimple` handler backed by `LgsvrRuntime` (Spec §3.8.A).
 */
export function createStreamSimple(
  runtime: LgsvrRuntime,
): (
  model: Model<Api>,
  context: TranscriptContext,
  options?: SimpleStreamOptions,
) => AssistantMessageEventStream {
  return (
    model: Model<Api>,
    context: TranscriptContext,
    options?: SimpleStreamOptions,
  ): AssistantMessageEventStream => {
    const stream = createAssistantMessageEventStream();

    const partial: AssistantMessage = {
      role: 'assistant',
      content: [],
      api: model.api,
      provider: model.provider,
      model: model.id,
      usage: createZeroUsage(),
      stopReason: 'stop',
      timestamp: Date.now(),
    };

    void (async () => {
      let activeThinkingIndex: number | null = null;
      let activeTextIndex: number | null = null;
      let terminated = false;
      let currentTurnRequest: RuntimeTurnRequest | null = null;
      let iterator: AsyncIterator<TurnEvent, void, undefined> | null = null;
      let iteratorClosed = false;
      let sawPersistentToolUse = false;
      let handedOffToolUse = false;

      const closeIterator = async (): Promise<void> => {
        if (iteratorClosed || iterator === null) {
          return;
        }
        iteratorClosed = true;
        const it = iterator;
        iterator = null;
        if (typeof it.return === 'function') {
          try {
            await it.return();
          } catch (err) {
            reportError('adapter: close turn iterator', err);
          }
        }
      };

      const cleanupAbandonedParkedTurnIfNeeded = async (): Promise<void> => {
        if (
          sawPersistentToolUse &&
          !handedOffToolUse &&
          currentTurnRequest !== null &&
          !currentTurnRequest.ephemeral &&
          typeof currentTurnRequest.sessionId === 'string' &&
          currentTurnRequest.sessionId.length > 0
        ) {
          sawPersistentToolUse = false;
          await runtime
            .teardownSessionTurn(currentTurnRequest.sessionId)
            .catch((err) => reportError('adapter: teardown abandoned turn', err));
        }
      };

      const closeActiveThinking = (): void => {
        if (activeThinkingIndex === null) {
          return;
        }
        const block = partial.content[activeThinkingIndex];
        const thinkingText = block?.type === 'thinking' ? block.thinking : '';
        const idx = activeThinkingIndex;
        activeThinkingIndex = null;
        stream.push({
          type: 'thinking_end',
          contentIndex: idx,
          content: thinkingText,
          partial,
        });
      };

      const closeActiveText = (): void => {
        if (activeTextIndex === null) {
          return;
        }
        const block = partial.content[activeTextIndex];
        const text = block?.type === 'text' ? block.text : '';
        const idx = activeTextIndex;
        activeTextIndex = null;
        stream.push({
          type: 'text_end',
          contentIndex: idx,
          content: text,
          partial,
        });
      };

      const terminateWithError = (reason: 'aborted' | 'error', formattedMessage: string): void => {
        if (terminated) {
          return;
        }
        terminated = true;
        closeActiveThinking();
        closeActiveText();
        partial.stopReason = reason;
        partial.errorMessage = formattedMessage;
        stream.push({
          type: 'error',
          reason,
          error: partial,
        });
        stream.end();
      };

      try {
        let turnRequest = buildRuntimeTurnRequest(model, context, options);
        currentTurnRequest = turnRequest;

        // Only short-circuit pre-aborted signals for ephemeral / sessionless turns.
        // Persistent sessions still run `options.onPayload` (so `before_provider_request`
        // resolves per-runner subagent `sessionId` scoping) and pass through to
        // `runtime.runTurn(turnRequest)` so Step 0 tears down any parked turn on that
        // resolved session before aborting (Spec §3.6.D, §3.8.A, §3.8.B).
        if (options?.signal?.aborted && (turnRequest.ephemeral || turnRequest.sessionId === undefined)) {
          terminateWithError('aborted', 'Request aborted');
          return;
        }

        if (options?.onPayload) {
          const serializable = {
            ...(turnRequest.sessionId !== undefined ? { sessionId: turnRequest.sessionId } : {}),
            ephemeral: turnRequest.ephemeral,
            modelId: turnRequest.modelId,
            ...(turnRequest.reasoningEffort !== undefined
              ? { reasoningEffort: turnRequest.reasoningEffort }
              : {}),
            systemPrompt: turnRequest.systemPrompt,
            tools: turnRequest.tools,
            messages: turnRequest.messages,
          };
          const clonedPayload = JSON.parse(JSON.stringify(serializable)) as Record<string, unknown>;
          Object.defineProperty(clonedPayload, LGSVR_TURN_PAYLOAD_BRAND, {
            value: true,
            enumerable: false,
            configurable: true,
          });
          if (options.signal !== undefined) {
            clonedPayload['signal'] = options.signal;
          }
          const replacement = await options.onPayload(clonedPayload, model);
          const candidate = replacement !== undefined ? replacement : clonedPayload;
          turnRequest = validateAndRebindTurnRequest(candidate, turnRequest, options.signal);
          currentTurnRequest = turnRequest;

          if (
            options.signal?.aborted &&
            (turnRequest.ephemeral || turnRequest.sessionId === undefined)
          ) {
            terminateWithError('aborted', 'Request aborted');
            return;
          }
        }

        let emittedStart = false;
        if (!options?.signal?.aborted) {
          if (options?.onResponse) {
            await options.onResponse({ status: 200, headers: {} }, model);
          }
          if (!options?.signal?.aborted) {
            stream.push({ type: 'start', partial });
            emittedStart = true;
          }
        }
        iterator = runtime.runTurn(turnRequest)[Symbol.asyncIterator]();

        while (true) {
          const step = await iterator.next();
          if (step.done) {
            iteratorClosed = true;
            iterator = null;
            break;
          }

          const event = step.value;
          if (
            event.type === 'tool_use' &&
            !turnRequest.ephemeral &&
            typeof turnRequest.sessionId === 'string' &&
            turnRequest.sessionId.length > 0
          ) {
            sawPersistentToolUse = true;
          }

          if (options?.onProviderStreamEvent) {
            await options.onProviderStreamEvent(event, model);
          }

          if (event.type === 'error') {
            await closeIterator();
            await cleanupAbandonedParkedTurnIfNeeded();
            const isAborted =
              event.error.code === 'canceled' || options?.signal?.aborted === true;
            const formatted = isAborted
              ? redactSecrets(event.error.message)
              : formatPiErrorMessage(event.error);
            terminateWithError(isAborted ? 'aborted' : 'error', formatted);
            return;
          }

          if (!emittedStart) {
            if (options?.signal?.aborted) {
              await closeIterator();
              await cleanupAbandonedParkedTurnIfNeeded();
              terminateWithError('aborted', 'Request aborted');
              return;
            }
            if (options?.onResponse) {
              await options.onResponse({ status: 200, headers: {} }, model);
            }
            stream.push({ type: 'start', partial });
            emittedStart = true;
          }

          switch (event.type) {
            case 'thinking_delta': {
              if (event.delta.length === 0) {
                break;
              }
              closeActiveText();
              if (activeThinkingIndex === null) {
                const block: ThinkingContent = {
                  type: 'thinking',
                  thinking: '',
                };
                partial.content.push(block);
                activeThinkingIndex = partial.content.length - 1;
                stream.push({
                  type: 'thinking_start',
                  contentIndex: activeThinkingIndex,
                  partial,
                });
              }
              const thinkingBlock = partial.content[activeThinkingIndex];
              if (thinkingBlock?.type === 'thinking') {
                thinkingBlock.thinking += event.delta;
              }
              stream.push({
                type: 'thinking_delta',
                contentIndex: activeThinkingIndex,
                delta: event.delta,
                partial,
              });
              break;
            }

            case 'text_delta': {
              if (event.delta.length === 0) {
                break;
              }
              closeActiveThinking();
              if (activeTextIndex === null) {
                const block: TextContent = {
                  type: 'text',
                  text: '',
                };
                partial.content.push(block);
                activeTextIndex = partial.content.length - 1;
                stream.push({
                  type: 'text_start',
                  contentIndex: activeTextIndex,
                  partial,
                });
              }
              const textBlock = partial.content[activeTextIndex];
              if (textBlock?.type === 'text') {
                textBlock.text += event.delta;
              }
              stream.push({
                type: 'text_delta',
                contentIndex: activeTextIndex,
                delta: event.delta,
                partial,
              });
              break;
            }

            case 'tool_use': {
              closeActiveThinking();
              closeActiveText();
              partial.usage = toPiUsage(event.usage);

              for (const tc of event.toolCalls) {
                const argsObj = toJsonObject(tc.arguments);
                const toolCall: ToolCall = {
                  type: 'toolCall',
                  id: tc.id,
                  name: tc.name,
                  arguments: argsObj,
                };
                partial.content.push(toolCall);
                const contentIndex = partial.content.length - 1;
                stream.push({
                  type: 'toolcall_start',
                  contentIndex,
                  partial,
                });
                stream.push({
                  type: 'toolcall_delta',
                  contentIndex,
                  delta: JSON.stringify(argsObj),
                  partial,
                });
                stream.push({
                  type: 'toolcall_end',
                  contentIndex,
                  toolCall,
                  partial,
                });
              }

              await closeIterator();
              handedOffToolUse = true;
              partial.stopReason = 'toolUse';
              terminated = true;
              stream.push({
                type: 'done',
                reason: 'toolUse',
                message: partial,
              });
              stream.end();
              return;
            }

            case 'done': {
              await closeIterator();
              closeActiveThinking();
              closeActiveText();
              partial.usage = toPiUsage(event.usage);
              const reason = event.stopReason === 'length' ? 'length' : 'stop';
              partial.stopReason = reason;
              terminated = true;
              stream.push({
                type: 'done',
                reason,
                message: partial,
              });
              stream.end();
              return;
            }
          }
        }

        if (!terminated) {
          await closeIterator();
          await cleanupAbandonedParkedTurnIfNeeded();
          const isAborted = options?.signal?.aborted === true;
          const formatted = isAborted
            ? 'Turn aborted'
            : formatPiErrorMessage(
                new LgsvrError('protocol_error', 'Turn ended without a terminal event', {
                  retryable: false,
                }),
              );
          terminateWithError(isAborted ? 'aborted' : 'error', formatted);
        }
      } catch (err) {
        await closeIterator();
        await cleanupAbandonedParkedTurnIfNeeded();
        const isAborted =
          options?.signal?.aborted === true ||
          (err instanceof LgsvrError && err.code === 'canceled');
        const formatted = isAborted
          ? redactSecrets(err instanceof Error ? err.message : String(err))
          : formatPiErrorMessage(err);
        terminateWithError(isAborted ? 'aborted' : 'error', formatted);
      }
    })();

    return stream;
  };
}
