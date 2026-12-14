/// <reference types="node" />

/**
 * L2 single-turn state machine & deadlock-free batch parking coordinator.
 *
 * Owns one active Cascade turn (its live `StreamAgentStateUpdates` stream and
 * suspended `parkedCalls` across Pi's tool-execution yield/resume cycle).
 *
 * Strictly L2: depends only on `./types.ts`, `./connect-client.ts`, and Node
 * built-in modules. Never imports `./mcp-bridge.ts`.
 */

import { randomUUID } from 'node:crypto';
import { redactSecrets } from './connect-client.ts';
import type {
  ConnectCallOptions,
  ConnectClient,
  ConnectStreamOptions,
} from './connect-client.ts';
import { DEFAULT_CONFIG, LgsvrError } from './types.ts';
import type {
  ActiveTurnHandle,
  CascadeMediaItem,
  CortexStep,
  CortexStepUsage,
  CortexToolCall,
  LgsvrErrorCode,
  McpToolCallHandler,
  McpToolResult,
  StreamAgentStateUpdatesResponse,
  TurnEvent,
  TurnToolCall,
  TurnUsage,
} from './types.ts';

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
  preToolPrefixKeys?: readonly string[];
  microSettleMs?: number;
  cancelTimeoutMs?: number;
  subscriberId?: string;
}

export interface StartTurnParams {
  items: Array<{ text: string }>;
  media?: CascadeMediaItem[];
  modelEnum: string;
  signal?: AbortSignal;
}

interface EmittedLengths {
  text: number;
  thinking: number;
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
    return Number.isFinite(raw) && raw > 0 ? raw : 0;
  }
  if (typeof raw === 'string' && raw.trim().length > 0) {
    const parsed = Number(raw);
    return Number.isFinite(parsed) && parsed > 0 ? parsed : 0;
  }
  return 0;
}

function aggregateUsage(usages: readonly CortexStepUsage[]): TurnUsage {
  let input = 0;
  let output = 0;
  let cacheRead = 0;
  let cacheWrite = 0;
  let thinkingOutput = 0;

  for (const u of usages) {
    input += parseTokenCount(u.inputTokens);
    const directOutput = parseTokenCount(u.outputTokens);
    const thinking = parseTokenCount(u.thinkingOutputTokens);
    const responseOut = parseTokenCount(u.responseOutputTokens);
    output += directOutput > 0 ? directOutput : responseOut + thinking;
    cacheRead += parseTokenCount(u.cacheReadTokens);
    cacheWrite += parseTokenCount(u.cacheCreationTokens);
    thinkingOutput += thinking;
  }

  const totalTokens = input + output + cacheRead + cacheWrite;
  if (thinkingOutput > 0) {
    return { input, output, cacheRead, cacheWrite, thinkingOutput, totalTokens };
  }
  return { input, output, cacheRead, cacheWrite, totalTokens };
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

function mapStepErrorCode(rawCode: string | number | undefined): LgsvrErrorCode {
  if (typeof rawCode !== 'string') {
    return 'internal';
  }
  const upper = rawCode.trim().toUpperCase();
  if (upper.includes('UNAUTHENTICATED') || upper.includes('PERMISSION_DENIED')) {
    return 'unauthenticated';
  }
  if (upper.includes('INVALID_ARGUMENT') || upper.includes('OUT_OF_RANGE')) {
    return 'invalid_argument';
  }
  if (upper.includes('FAILED_PRECONDITION') || upper.includes('NOT_FOUND')) {
    return 'failed_precondition';
  }
  if (upper.includes('RESOURCE_EXHAUSTED') || upper.includes('QUOTA')) {
    return 'resource_exhausted';
  }
  if (upper.includes('UNAVAILABLE') || upper.includes('DEADLINE_EXCEEDED')) {
    return 'unavailable';
  }
  if (upper.includes('CANCELED') || upper.includes('CANCELLED')) {
    return 'canceled';
  }
  return 'internal';
}

function toLgsvrError(err: unknown, fallbackCode: LgsvrErrorCode = 'internal'): LgsvrError {
  if (err instanceof LgsvrError) {
    return err;
  }
  const message = err instanceof Error ? err.message : String(err);
  return new LgsvrError(fallbackCode, redactSecrets(message), { cause: err });
}

export class TurnCoordinator implements ActiveTurnHandle {
  readonly cascadeId: string;
  readonly preToolPrefixKeys: readonly string[];

  readonly #client: TurnCoordinatorClient;
  readonly #baselineStepCount: number;
  readonly #microSettleMs: number;
  readonly #cancelTimeoutMs: number;
  readonly #subscriberId: string;

  // Per-step state tables (Spec §3.5)
  readonly #emittedLengthsByStep = new Map<number, EmittedLengths>();
  readonly #mcpStepStatusByIndex = new Map<number, string>();
  #activePlannerStepIndex = -1;
  #plannerResponseDone = false;
  #activePlannerPopulatedTools = false;
  #remainingExpectedToolCalls: CortexToolCall[] = [];
  #lastStopReason: 'stop' | 'length' = 'stop';

  // Turn lifecycle & stream state
  #started = false;
  #sawTurnActivity = false;
  #pendingIdle = false;
  #settlingIdle = false;
  #terminated = false;
  #canceled = false;
  #cancelPromise: Promise<void> | null = null;
  #streamAbortController: AbortController | null = null;
  #streamGenerator: AsyncGenerator<StreamAgentStateUpdatesResponse, void, undefined> | null = null;
  #fallbackCallSeq = 0;

  // Dual-connection tool call parking state
  readonly #arrivedCalls: UncorrelatedCall[] = [];
  readonly #parkedCalls = new Map<string, ParkedCall>();
  #microSettleTimer: ReturnType<typeof setTimeout> | undefined;

  // Consumer phase event queue
  readonly #pendingEvents: TurnEvent[] = [];
  #phaseDone = false;
  #eventWaiter: (() => void) | null = null;

  constructor(options: TurnCoordinatorOptions) {
    this.#client = options.client;
    this.cascadeId = options.cascadeId;
    this.#baselineStepCount = Math.max(0, Math.floor(options.baselineStepCount));
    this.preToolPrefixKeys = options.preToolPrefixKeys ? [...options.preToolPrefixKeys] : [];
    this.#microSettleMs = options.microSettleMs ?? DEFAULT_CONFIG.microSettleMs;
    this.#cancelTimeoutMs = options.cancelTimeoutMs ?? DEFAULT_CONFIG.cancelTimeoutMs;
    this.#subscriberId = options.subscriberId ?? `lgsvr-${randomUUID()}`;
  }

  get baselineStepCount(): number {
    return this.#baselineStepCount;
  }

  get parkedCallCount(): number {
    return this.#arrivedCalls.length + this.#parkedCalls.size;
  }

  get parkedCallIds(): readonly string[] {
    return Array.from(this.#parkedCalls.keys());
  }

  readonly handleToolCall: McpToolCallHandler = (
    name: string,
    args: Record<string, unknown>,
    signal: AbortSignal,
  ): Promise<McpToolResult> => {
    return this.#enqueueToolCall(name, args, signal);
  };

  async *start(params: StartTurnParams): AsyncGenerator<TurnEvent, void, undefined> {
    if (this.#started) {
      throw new LgsvrError('failed_precondition', 'TurnCoordinator has already been started');
    }
    this.#started = true;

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
      // 1. Subscribe to StreamAgentStateUpdates BEFORE sending SendUserCascadeMessage
      this.#streamAbortController = new AbortController();
      const streamOpts: ConnectStreamOptions = {
        signal: this.#streamAbortController.signal,
      };
      const stream = this.#client.streamAgentStateUpdates(
        {
          conversationId: this.cascadeId,
          subscriberId: this.#subscriberId,
        },
        streamOpts,
      );
      this.#streamGenerator = stream;

      // Kick off stream pump immediately so the Connect-RPC subscription request
      // is dispatched before SendUserCascadeMessage is sent.
      this.#startStreamPump(stream);
      await Promise.resolve();

      if (this.#terminated) {
        yield* this.#drainPhaseEvents();
        return;
      }

      // 2. Non-blocking enqueue via SendUserCascadeMessage (blocking: false)
      const sendOpts: ConnectCallOptions = {
        signal: params.signal,
      };
      try {
        await this.#client.sendUserCascadeMessage(
          {
            cascadeId: this.cascadeId,
            items: params.items,
            ...(params.media && params.media.length > 0 ? { media: params.media } : {}),
            cascadeConfig: {
              plannerConfig: {
                requestedModel: {
                  model: params.modelEnum,
                },
              },
            },
            blocking: false,
          },
          sendOpts,
        );
      } catch (err) {
        if (!this.#terminated) {
          this.#failTurn(toLgsvrError(err, 'unavailable'));
        }
        yield* this.#drainPhaseEvents();
        return;
      }

      // 3. Drain events until tool_use yield, IDLE done, or error
      yield* this.#drainPhaseEvents();
    } finally {
      detachPhaseSignal();
    }
  }

  async *resumeWithToolResults(
    results: ReadonlyMap<string, McpToolResult>,
    signal?: AbortSignal,
  ): AsyncGenerator<TurnEvent, void, undefined> {
    if (!this.#started) {
      throw new LgsvrError('failed_precondition', 'TurnCoordinator has not been started');
    }
    if (this.#terminated || this.#canceled) {
      throw new LgsvrError('failed_precondition', 'Cannot resume a terminated turn');
    }
    if (this.#parkedCalls.size === 0) {
      throw new LgsvrError('failed_precondition', 'No parked tool calls to resume');
    }

    // Validate all parked toolCallIds are provided before resolving any of them
    const missingIds: string[] = [];
    for (const toolCallId of this.#parkedCalls.keys()) {
      if (!results.has(toolCallId)) {
        missingIds.push(toolCallId);
      }
    }
    if (missingIds.length > 0) {
      throw new LgsvrError(
        'invalid_argument',
        `Missing tool results for parked call IDs: ${missingIds.join(', ')}`,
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

    const detachPhaseSignal = this.#attachPhaseSignal(signal);

    try {
      // Reset phase gate before resolving parked promises so subsequent events
      // (including synchronous or immediate microtask arrivals) are captured cleanly.
      this.#phaseDone = false;

      // Resolve every parked call and decrement parkedCallCount
      const parkedEntries = Array.from(this.#parkedCalls.entries());
      for (const [toolCallId, parked] of parkedEntries) {
        const result = results.get(toolCallId)!;
        this.#parkedCalls.delete(toolCallId);
        parked.signal.removeEventListener('abort', parked.onAbort);
        if (!parked.settled) {
          parked.settled = true;
          parked.resolve(result);
        }
      }

      // Re-evaluate in case IDLE was already observed or additional calls arrived while resuming
      this.#maybeSettlePendingIdle();
      this.#evaluateYield('tool_call');

      yield* this.#drainPhaseEvents();
    } finally {
      detachPhaseSignal();
    }
  }

  async cancel(): Promise<void> {
    if (this.#canceled) {
      if (this.#cancelPromise !== null) {
        await this.#cancelPromise;
      }
      return;
    }

    this.#canceled = true;
    this.#terminated = true;

    // 1. Synchronously clear debounce timer
    this.#clearMicroSettleTimer();

    // 2. Synchronously reject ALL parked and uncorrelated calls & zero parkedCallCount
    const cancelError = new LgsvrError('canceled', 'Turn canceled', { retryable: false });
    this.#rejectAllPendingCallsSync(cancelError);

    // 3. Synchronously abort & destroy StreamAgentStateUpdates stream
    this.#abortStreamSync();

    // 4. Signal active phase consumer if not already ended
    if (!this.#phaseDone) {
      this.#pendingEvents.push({ type: 'error', error: cancelError });
      this.#phaseDone = true;
      this.#wakeEventWaiter();
    }

    // 5. Last: best-effort CancelCascadeInvocation with short timeout, swallowing errors
    this.#cancelPromise = this.#bestEffortCancelRpc();
    await this.#cancelPromise;
  }

  // -------------------------------------------------------------------------
  // Internal: Phase Consumer & Signal Handling
  // -------------------------------------------------------------------------

  #attachPhaseSignal(signal?: AbortSignal): () => void {
    if (!signal) {
      return () => {};
    }
    const onAbort = (): void => {
      void this.cancel();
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
        while (!this.#terminated && !this.#settlingIdle) {
          const next = await stream.next();
          if (this.#terminated || this.#settlingIdle) {
            return;
          }
          if (next.done) {
            this.#failTurn(
              new LgsvrError(
                'protocol_error',
                'StreamAgentStateUpdates ended unexpectedly before turn settled',
              ),
            );
            return;
          }
          this.#handleStreamFrame(next.value);
        }
      } catch (err) {
        if (this.#terminated || this.#settlingIdle) {
          return;
        }
        this.#failTurn(toLgsvrError(err, 'unavailable'));
      }
    };

    // Start synchronously up to the first `await stream.next()`
    void pump();
  }

  #handleStreamFrame(frame: StreamAgentStateUpdatesResponse): void {
    if (this.#terminated || this.#settlingIdle) {
      return;
    }

    const update = frame.update;
    if (!update) {
      return;
    }

    const status = update.status;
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
        this.#sawTurnActivity = true;
        this.#processStep(stepIndex, step);
        if (this.#terminated) {
          return;
        }
      }
    }

    if (status === 'CASCADE_RUN_STATUS_IDLE') {
      // Ignore initial IDLE snapshot before turn activity is observed
      if (!this.#sawTurnActivity) {
        return;
      }
      this.#pendingIdle = true;
      this.#maybeSettlePendingIdle();
    }
  }

  #processStep(stepIndex: number, step: CortexStep): void {
    switch (step.type) {
      case 'CORTEX_STEP_TYPE_PLANNER_RESPONSE': {
        this.#processPlannerResponseStep(stepIndex, step);
        break;
      }
      case 'CORTEX_STEP_TYPE_MCP_TOOL': {
        this.#processMcpToolStep(stepIndex, step);
        break;
      }
      case 'CORTEX_STEP_TYPE_ERROR_MESSAGE': {
        this.#processErrorStep(step);
        break;
      }
      default:
        break;
    }
  }

  #processPlannerResponseStep(stepIndex: number, step: CortexStep): void {
    // Only reset planner state when a strictly newer PLANNER_RESPONSE step arrives
    if (stepIndex > this.#activePlannerStepIndex) {
      this.#activePlannerStepIndex = stepIndex;
      this.#plannerResponseDone = false;
      this.#activePlannerPopulatedTools = false;
      this.#remainingExpectedToolCalls = [];
    }

    const pr = step.plannerResponse;
    if (pr) {
      const emitted = this.#emittedLengthsByStep.get(stepIndex) ?? {
        text: 0,
        thinking: 0,
      };

      const thinking = pr.thinking ?? '';
      if (thinking.length > emitted.thinking) {
        const delta = thinking.slice(emitted.thinking);
        emitted.thinking = thinking.length;
        this.#pushEvent({ type: 'thinking_delta', delta });
      }

      const text = pr.response ?? pr.modifiedResponse ?? '';
      if (text.length > emitted.text) {
        const delta = text.slice(emitted.text);
        emitted.text = text.length;
        this.#pushEvent({ type: 'text_delta', delta });
      }

      this.#emittedLengthsByStep.set(stepIndex, emitted);

      if (pr.stopReason !== undefined && stepIndex === this.#activePlannerStepIndex) {
        this.#lastStopReason = mapStopReason(pr.stopReason);
      }
    }

    if (
      stepIndex === this.#activePlannerStepIndex &&
      step.status === 'CORTEX_STEP_STATUS_DONE'
    ) {
      if (!this.#activePlannerPopulatedTools) {
        this.#activePlannerPopulatedTools = true;
        this.#plannerResponseDone = true;
        this.#remainingExpectedToolCalls = (pr?.toolCalls ?? []).map((tc) => ({
          id: tc.id,
          name: tc.name,
          argumentsJson: tc.argumentsJson,
        }));
        this.#evaluateYield('planner_done');
      }
    }
  }

  #processMcpToolStep(stepIndex: number, step: CortexStep): void {
    const prevStatus = this.#mcpStepStatusByIndex.get(stepIndex);
    const nextStatus = step.status ?? 'CORTEX_STEP_STATUS_UNSPECIFIED';
    this.#mcpStepStatusByIndex.set(stepIndex, nextStatus);

    const becameRunning =
      prevStatus !== 'CORTEX_STEP_STATUS_RUNNING' &&
      nextStatus === 'CORTEX_STEP_STATUS_RUNNING';

    this.#evaluateYield(becameRunning ? 'mcp_running' : 'mcp_status');
  }

  #processErrorStep(step: CortexStep): void {
    const errObj = step.errorMessage?.error;
    const rawMsg =
      errObj?.userErrorMessage ||
      errObj?.shortError ||
      errObj?.fullError ||
      step.errorMessage?.message ||
      'Cascade reported an error step';
    const code = mapStepErrorCode(errObj?.errorCode);
    this.#failTurn(new LgsvrError(code, redactSecrets(rawMsg)));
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
      this.#evaluateYield('tool_call');
    });
  }

  #getRunningMcpCount(): number {
    let count = 0;
    for (const status of this.#mcpStepStatusByIndex.values()) {
      if (status === 'CORTEX_STEP_STATUS_RUNNING') {
        count += 1;
      }
    }
    return count;
  }

  #evaluateYield(_trigger: 'tool_call' | 'planner_done' | 'mcp_running' | 'mcp_status'): void {
    if (this.#terminated || this.#settlingIdle || this.#phaseDone) {
      return;
    }
    if (!this.#plannerResponseDone) {
      return;
    }
    const arrivedCount = this.#arrivedCalls.length;
    if (arrivedCount === 0) {
      return;
    }
    const runningMcpCount = this.#getRunningMcpCount();
    if (runningMcpCount === 0) {
      return;
    }

    // Fast path: all remaining expected tool calls have arrived concurrently (0 ms wait)
    if (
      this.#remainingExpectedToolCalls.length > 0 &&
      arrivedCount >= this.#remainingExpectedToolCalls.length
    ) {
      this.#clearMicroSettleTimer();
      this.#triggerToolBatchYield();
      return;
    }

    // Staggered / serialized path: wait for all currently RUNNING MCP steps to arrive
    // before starting microSettleMs debounce (prevents splitting parallel RUNNING batches),
    // while never waiting for PENDING steps (prevents serialized-execution deadlocks).
    if (arrivedCount < runningMcpCount) {
      this.#clearMicroSettleTimer();
      return;
    }
    this.#scheduleMicroSettle();
  }

  #scheduleMicroSettle(): void {
    this.#clearMicroSettleTimer();
    this.#microSettleTimer = setTimeout(() => {
      this.#microSettleTimer = undefined;
      if (
        this.#terminated ||
        this.#settlingIdle ||
        this.#phaseDone ||
        !this.#plannerResponseDone ||
        this.#arrivedCalls.length === 0 ||
        this.#getRunningMcpCount() === 0
      ) {
        return;
      }
      this.#triggerToolBatchYield();
    }, this.#microSettleMs);
  }

  #clearMicroSettleTimer(): void {
    if (this.#microSettleTimer !== undefined) {
      clearTimeout(this.#microSettleTimer);
      this.#microSettleTimer = undefined;
    }
  }

  #triggerToolBatchYield(): void {
    const batch = this.#arrivedCalls.splice(0, this.#arrivedCalls.length);
    if (batch.length === 0) {
      return;
    }

    const yieldedCalls: TurnToolCall[] = [];

    for (const arrived of batch) {
      if (arrived.settled) {
        continue;
      }

      const toolCallId = this.#correlateToolCallId(arrived.name, arrived.canonicalArgs);

      // Re-bind abort listener so aborting while parked cleans up #parkedCalls
      arrived.signal.removeEventListener('abort', arrived.onAbort);
      const parked: ParkedCall = {
        toolCallId,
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
      return;
    }

    this.#pendingEvents.push({ type: 'tool_use', toolCalls: yieldedCalls });
    this.#phaseDone = true;
    this.#wakeEventWaiter();
  }

  #correlateToolCallId(name: string, canonicalArgs: string): string {
    // 1. Primary match: exact (name, stableCanonicalJson(args)) in FIFO order
    let matchIdx = this.#remainingExpectedToolCalls.findIndex(
      (expected) =>
        expected.name === name &&
        canonicalizeArgumentsJson(expected.argumentsJson) === canonicalArgs,
    );

    // 2. Fallback match: FIFO by tool name
    if (matchIdx === -1) {
      matchIdx = this.#remainingExpectedToolCalls.findIndex(
        (expected) => expected.name === name,
      );
    }

    if (matchIdx !== -1) {
      const [matched] = this.#remainingExpectedToolCalls.splice(matchIdx, 1);
      if (matched && matched.id && !this.#parkedCalls.has(matched.id)) {
        return matched.id;
      }
    }

    // 3. Fallback stable generated ID
    let fallbackId: string;
    do {
      this.#fallbackCallSeq += 1;
      fallbackId = `lgsvr_call_${this.#fallbackCallSeq}`;
    } while (this.#parkedCalls.has(fallbackId));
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
      !this.#settlingIdle
    ) {
      this.#settlingIdle = true;
      this.#clearMicroSettleTimer();
      void this.#settleIdle();
    }
  }

  async #settleIdle(): Promise<void> {
    try {
      const [stepsRes, metaRes] = await Promise.all([
        this.#client.getCascadeTrajectorySteps({ cascadeId: this.cascadeId }),
        this.#client.getCascadeTrajectoryGeneratorMetadata({ cascadeId: this.cascadeId }),
      ]);

      if (this.#terminated) {
        return;
      }

      const steps = stepsRes.steps ?? [];
      const finalStepCount = steps.length;

      // Extract usage from generatorMetadata, falling back to step metadata if empty
      const generatorUsages: CortexStepUsage[] = [];
      for (const entry of metaRes.generatorMetadata ?? []) {
        if (entry.chatModel?.usage) {
          generatorUsages.push(entry.chatModel.usage);
        }
      }

      let usage: TurnUsage;
      if (generatorUsages.length > 0) {
        usage = aggregateUsage(generatorUsages);
      } else {
        const stepUsages: CortexStepUsage[] = [];
        for (let i = this.#baselineStepCount; i < steps.length; i++) {
          const stepUsage = steps[i]?.metadata?.usage;
          if (stepUsage) {
            stepUsages.push(stepUsage);
          }
        }
        usage = aggregateUsage(stepUsages);
      }

      // Check latest planner stopReason from authoritative steps if needed
      for (let i = steps.length - 1; i >= this.#baselineStepCount; i--) {
        const step = steps[i];
        if (step?.type === 'CORTEX_STEP_TYPE_PLANNER_RESPONSE') {
          if (step.plannerResponse?.stopReason !== undefined) {
            this.#lastStopReason = mapStopReason(step.plannerResponse.stopReason);
          }
          break;
        }
      }

      this.#terminated = true;
      this.#abortStreamSync();
      this.#pendingEvents.push({
        type: 'done',
        stopReason: this.#lastStopReason,
        usage,
        finalStepCount,
      });
      this.#phaseDone = true;
      this.#wakeEventWaiter();
    } catch (err) {
      if (this.#terminated) {
        return;
      }
      this.#failTurn(toLgsvrError(err, 'unavailable'));
    }
  }

  #failTurn(error: LgsvrError): void {
    if (this.#terminated) {
      return;
    }
    this.#terminated = true;
    this.#clearMicroSettleTimer();
    this.#rejectAllPendingCallsSync(error);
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
      void Promise.resolve(gen.return()).catch(() => undefined);
    }
  }

  async #bestEffortCancelRpc(): Promise<void> {
    const rpcAbort = new AbortController();
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      const timeoutPromise = new Promise<void>((resolve) => {
        timer = setTimeout(() => {
          rpcAbort.abort();
          resolve();
        }, this.#cancelTimeoutMs);
      });

      const rpcPromise = Promise.resolve()
        .then(() =>
          this.#client.cancelCascadeInvocation(
            { cascadeId: this.cascadeId },
            { timeoutMs: this.#cancelTimeoutMs, signal: rpcAbort.signal },
          ),
        )
        .then(() => undefined)
        .catch(() => undefined);

      await Promise.race([rpcPromise, timeoutPromise]);
    } catch {
      // Best-effort: swallow all errors.
    } finally {
      if (timer !== undefined) {
        clearTimeout(timer);
      }
    }
  }
}

export function createTurnCoordinator(options: TurnCoordinatorOptions): TurnCoordinator {
  return new TurnCoordinator(options);
}
