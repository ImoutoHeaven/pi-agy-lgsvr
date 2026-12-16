import { randomBytes } from 'node:crypto';
import * as http from 'node:http';

const SERVICE_PREFIX = '/exa.language_server_pb.LanguageServerService/';
const DEFAULT_TRAJECTORY_PAGE_SIZE = 256;

const NON_TERMINAL_STEP_STATUSES = new Set([
  'CORTEX_STEP_STATUS_GENERATING',
  'CORTEX_STEP_STATUS_PENDING',
  'CORTEX_STEP_STATUS_RUNNING',
]);

export const DEFAULT_FAKE_MODELS = {
  'gemini-3-flash': {
    displayName: 'Gemini 3 Flash',
    model: 'MODEL_PLACEHOLDER_M18',
    maxTokens: 1_048_576,
    maxOutputTokens: 65_536,
    supportsImages: true,
    supportsThinking: true,
    thinkingLevel: 'medium',
    quotaInfo: {
      remainingFraction: 0.85,
      resetTime: '2026-12-15T00:00:00Z',
    },
  },
  'claude-opus-5-5-high': {
    displayName: 'Claude Opus 5.5 High',
    model: 'MODEL_PLACEHOLDER_M402',
    maxTokens: 1_048_576,
    maxOutputTokens: 65_536,
    supportsImages: true,
    supportsThinking: true,
    thinkingLevel: 'high',
    quotaInfo: {
      remainingFraction: 0.6,
      resetTime: '2026-12-15T00:00:00Z',
    },
  },
  'text-only-model': {
    displayName: 'Text Only Model',
    model: 'MODEL_TEXT_ONLY',
    maxTokens: 262_144,
    maxOutputTokens: 16_384,
    supportsImages: false,
    supportsThinking: false,
    quotaInfo: {
      remainingFraction: 0.5,
    },
  },
};

/**
 * Creates a shareable durable trajectory store that can be passed across multiple
 * `createFakeLgsvr({ trajectoryStore })` instances to simulate `language_server.exe`
 * SQLite `.db` persistence across server crashes and restarts.
 */
export function createTrajectoryStore() {
  return {
    cascades: new Map(),
    nextSeq: 0,
  };
}

function resolveStoreHandle(rawStore) {
  if (!rawStore) {
    return null;
  }
  if (rawStore instanceof Map) {
    return {
      map: rawStore,
      bumpSeq(currentSeq) {
        let maxSeq = currentSeq;
        for (const id of rawStore.keys()) {
          const match = /^fake-cascade-(\d+)$/.exec(String(id));
          if (match) {
            maxSeq = Math.max(maxSeq, Number(match[1]));
          }
        }
        return maxSeq + 1;
      },
      recordSeq() {
        // Map-only store derives sequence from keys.
      },
    };
  }
  if (typeof rawStore === 'object') {
    if (!(rawStore.cascades instanceof Map)) {
      rawStore.cascades = new Map();
    }
    if (!Number.isInteger(rawStore.nextSeq) || rawStore.nextSeq < 0) {
      rawStore.nextSeq = 0;
    }
    for (const id of rawStore.cascades.keys()) {
      const match = /^fake-cascade-(\d+)$/.exec(String(id));
      if (match) {
        rawStore.nextSeq = Math.max(rawStore.nextSeq, Number(match[1]));
      }
    }
    return {
      map: rawStore.cascades,
      bumpSeq(currentSeq) {
        rawStore.nextSeq = Math.max(rawStore.nextSeq, currentSeq) + 1;
        return rawStore.nextSeq;
      },
      recordSeq(seq) {
        rawStore.nextSeq = Math.max(rawStore.nextSeq, seq);
      },
    };
  }
  return null;
}

export function encodeConnectFrame(flags, payloadObj) {
  const payload = Buffer.from(JSON.stringify(payloadObj ?? {}), 'utf8');
  const frame = Buffer.allocUnsafe(5 + payload.byteLength);
  frame[0] = flags;
  frame.writeUInt32BE(payload.byteLength, 1);
  payload.copy(frame, 5);
  return frame;
}

function readAllBody(req) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    req.on('data', (c) => chunks.push(Buffer.isBuffer(c) ? c : Buffer.from(c)));
    req.on('end', () => resolve(Buffer.concat(chunks)));
    req.on('error', reject);
  });
}

function decodeConnectRequestFrame(buf) {
  if (buf.byteLength < 5) {
    throw new Error('Framed Connect request too short');
  }
  const len = buf.readUInt32BE(1);
  const payload = buf.subarray(5, 5 + len).toString('utf8');
  return JSON.parse(payload);
}

function sendConnectJson(res, statusCode, payload) {
  if (res.writableEnded || res.destroyed) return;
  const body = JSON.stringify(payload ?? {});
  res.writeHead(statusCode, {
    'Content-Type': 'application/json; charset=utf-8',
    'Content-Length': Buffer.byteLength(body, 'utf8'),
  });
  res.end(body);
}

function sleep(ms, signal) {
  if (ms <= 0) return Promise.resolve();
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(new Error('Aborted'));
      return;
    }
    const onAbort = () => {
      clearTimeout(timer);
      reject(new Error('Aborted'));
    };
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', onAbort);
      resolve();
    }, ms);
    timer.unref();
    signal?.addEventListener('abort', onAbort, { once: true });
  });
}

/**
 * Performs a real loopback HTTP/SSE JSON-RPC 2.0 call to McpBridge.
 */
export function postMcpRpc(mcpUrl, mcpToken, rpcBody, options = {}) {
  const { signal, expectNotification = false } = options;
  const parsedUrl = new URL(mcpUrl);
  const bodyBuf = Buffer.from(JSON.stringify(rpcBody), 'utf8');

  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(new Error('MCP request aborted'));
      return;
    }

    let settled = false;
    const finish = (fn, value) => {
      if (settled) return;
      settled = true;
      signal?.removeEventListener('abort', onAbort);
      fn(value);
    };

    const req = http.request({
      hostname: parsedUrl.hostname,
      port: Number(parsedUrl.port),
      path: parsedUrl.pathname + parsedUrl.search,
      method: 'POST',
      agent: false,
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${mcpToken}`,
        'Content-Length': String(bodyBuf.byteLength),
      },
    });

    const onAbort = () => {
      req.destroy();
      finish(reject, new Error('MCP request aborted'));
    };
    signal?.addEventListener('abort', onAbort, { once: true });

    req.on('error', (err) => {
      finish(reject, err);
    });

    req.on('response', (res) => {
      const status = res.statusCode ?? 0;
      const contentType = String(res.headers['content-type'] ?? '');

      if (expectNotification && status === 202) {
        res.resume();
        res.on('end', () => finish(resolve, { status, result: null }));
        return;
      }

      if (contentType.includes('text/event-stream')) {
        let sseBuf = '';
        const progressEvents = [];
        let keepaliveCount = 0;

        res.on('data', (chunk) => {
          sseBuf += chunk.toString('utf8');
          let sepIdx;
          while ((sepIdx = sseBuf.indexOf('\n\n')) !== -1) {
            const block = sseBuf.slice(0, sepIdx);
            sseBuf = sseBuf.slice(sepIdx + 2);
            const lines = block.split(/\r?\n/);
            for (const line of lines) {
              if (line.startsWith(': keepalive')) {
                keepaliveCount += 1;
              } else if (line.startsWith('data: ')) {
                const jsonStr = line.slice('data: '.length);
                try {
                  const msg = JSON.parse(jsonStr);
                  if (msg.method === 'notifications/progress') {
                    progressEvents.push(msg);
                  } else if (msg.id === rpcBody.id) {
                    res.resume();
                    finish(resolve, {
                      status,
                      jsonrpc: msg,
                      progressEvents,
                      keepaliveCount,
                    });
                    return;
                  }
                } catch {
                  // Ignore malformed SSE data lines
                }
              }
            }
          }
        });

        res.on('end', () => {
          if (!settled) {
            finish(reject, new Error('MCP SSE stream ended without JSON-RPC response'));
          }
        });
        res.on('error', (err) => finish(reject, err));
        return;
      }

      const chunks = [];
      res.on('data', (c) => chunks.push(Buffer.isBuffer(c) ? c : Buffer.from(c)));
      res.on('end', () => {
        const text = Buffer.concat(chunks).toString('utf8');
        if (text.trim().length === 0) {
          finish(resolve, { status, jsonrpc: null });
          return;
        }
        try {
          finish(resolve, { status, jsonrpc: JSON.parse(text) });
        } catch (err) {
          finish(reject, err);
        }
      });
      res.on('error', (err) => finish(reject, err));
    });

    req.end(bodyBuf);
  });
}

function sliceMetadataUpToStep(cascade, maxStepIndex) {
  const meta = cascade.generatorMetadata ?? [];
  const stepIndices = cascade.metaStepIndices ?? [];
  if (stepIndices.length === meta.length) {
    const nextMeta = [];
    const nextIndices = [];
    for (let i = 0; i < meta.length; i++) {
      if (stepIndices[i] <= maxStepIndex) {
        nextMeta.push(structuredClone(meta[i]));
        nextIndices.push(stepIndices[i]);
      }
    }
    return { nextMeta, nextIndices };
  }

  // Fallback when tests manually mutated cascade.generatorMetadata directly:
  // align count with surviving PLANNER_RESPONSE steps up to maxStepIndex.
  let survivingPlanners = 0;
  for (let i = 0; i <= maxStepIndex && i < cascade.steps.length; i++) {
    if (cascade.steps[i]?.type === 'CORTEX_STEP_TYPE_PLANNER_RESPONSE') {
      survivingPlanners += 1;
    }
  }
  const nextMeta = structuredClone(meta.slice(0, survivingPlanners));
  const nextIndices = nextMeta.map((_, idx) => Math.min(idx, Math.max(0, maxStepIndex)));
  return { nextMeta, nextIndices };
}

/**
 * Creates a programmable 100% offline fake LanguageServerService Connect-RPC server
 * bound to `127.0.0.1:0`, aligned with real `language_server.exe` binary wire contracts:
 * - 256-step `GetCascadeTrajectorySteps` clamping + `stepOffset`
 * - Strict `0 <= stepIndex < steps.length - 1` `RevertToCascadeStep` bounds + non-terminal rejection
 * - 0-based inclusive `ForkConversation` returning `{ newCascadeId, forkedAtStepIndex }`
 * - `RefreshMcpServers({ shallow: true, serverName: 'host' })` in-place reload vs non-shallow skip
 * - Concurrent multi-cascade SSE streaming & `_meta["antigravity.google/conversation_id"]` MCP calls
 * - Optional shared `trajectoryStore` / `exportTrajectories` / `importTrajectories` across restarts
 */
export async function createFakeLgsvr(options = {}) {
  const csrfToken = options.csrfToken ?? randomBytes(16).toString('hex');
  const mcpUrl = options.mcpUrl ?? null;
  const mcpToken = options.mcpToken ?? null;
  const trajectoryPageSize = options.trajectoryPageSize ?? DEFAULT_TRAJECTORY_PAGE_SIZE;
  const requireForkAtTurnBoundary = options.requireForkAtTurnBoundary ?? true;
  let hasValidAuth = options.hasValidAuth ?? true;
  let modelsMap = structuredClone(options.models ?? DEFAULT_FAKE_MODELS);
  let failRevert = options.failRevert ?? false;
  let failFork = options.failFork ?? false;
  let failNextSteerSend = false;
  const sendInitialIdle = options.sendInitialIdle ?? true;
  let cancelSettleDelayMs = options.cancelSettleDelayMs ?? 0;
  let suppressCancelIdle = options.suppressCancelIdle ?? false;

  const store = resolveStoreHandle(options.trajectoryStore);

  const rpcLog = [];
  const refreshCalls = [];
  const mcpCallLog = [];
  let mcpTools = [];
  let hostMcpLoaded = false;
  let mcpInitialized = false;
  let mcpRpcId = 1;
  let cascadeSeq = 0;

  /**
   * @type {Map<string, {
   *   cascadeId: string,
   *   model: string,
   *   steps: any[],
   *   generatorMetadata: any[],
   *   metaStepIndices: number[],
   *   subscribers: Set<http.ServerResponse>,
   *   activeAbort: AbortController | null,
   * }>}
   */
  const cascades = new Map();

  if (store) {
    for (const [id, persisted] of store.map.entries()) {
      const match = /^fake-cascade-(\d+)$/.exec(String(id));
      if (match) {
        cascadeSeq = Math.max(cascadeSeq, Number(match[1]));
      }
      const steps = structuredClone(persisted.steps ?? []);
      const generatorMetadata = structuredClone(persisted.generatorMetadata ?? []);
      const metaStepIndices = Array.isArray(persisted.metaStepIndices)
        ? [...persisted.metaStepIndices]
        : generatorMetadata.map(() => Math.max(0, steps.length - 1));
      cascades.set(id, {
        cascadeId: id,
        model: persisted.model ?? '',
        steps,
        generatorMetadata,
        metaStepIndices,
        subscribers: new Set(),
        activeAbort: null,
      });
    }
    store.recordSeq(cascadeSeq);
  }

  const scenarioQueue = [];
  const cascadeScenarioQueues = new Map();
  let scenarioHandler = options.scenarioHandler ?? null;

  const exitListeners = new Set();
  let exited = false;
  let closed = false;

  function persistCascade(cascade) {
    if (!store) return;
    store.map.set(cascade.cascadeId, {
      cascadeId: cascade.cascadeId,
      model: cascade.model,
      steps: structuredClone(cascade.steps),
      generatorMetadata: structuredClone(cascade.generatorMetadata),
      metaStepIndices: [...cascade.metaStepIndices],
    });
  }

  function deletePersistedCascade(cascadeId) {
    if (!store) return;
    store.map.delete(cascadeId);
  }

  function allocateCascadeId() {
    if (store) {
      cascadeSeq = store.bumpSeq(cascadeSeq);
    } else {
      cascadeSeq += 1;
    }
    return `fake-cascade-${cascadeSeq}`;
  }

  function appendUsageEntry(cascade, usage, stepIdx = Math.max(0, cascade.steps.length - 1)) {
    cascade.generatorMetadata.push({
      chatModel: { usage: structuredClone(usage) },
    });
    cascade.metaStepIndices.push(stepIdx);
    persistCascade(cascade);
  }

  async function syncMcpToolsFromBridge() {
    if (!mcpUrl || !mcpToken) return;
    if (!mcpInitialized) {
      await postMcpRpc(mcpUrl, mcpToken, {
        jsonrpc: '2.0',
        id: mcpRpcId++,
        method: 'initialize',
        params: {
          protocolVersion: '2025-03-26',
          clientInfo: { name: 'fake-lgsvr', version: '1.0' },
        },
      });
      await postMcpRpc(
        mcpUrl,
        mcpToken,
        {
          jsonrpc: '2.0',
          method: 'notifications/initialized',
        },
        { expectNotification: true },
      );
      mcpInitialized = true;
    }
    const listRes = await postMcpRpc(mcpUrl, mcpToken, {
      jsonrpc: '2.0',
      id: mcpRpcId++,
      method: 'tools/list',
      params: {},
    });
    mcpTools = listRes.jsonrpc?.result?.tools ?? [];
    hostMcpLoaded = true;
  }

  async function ensureInitialHostMcpLoaded() {
    if (!hostMcpLoaded && mcpUrl && mcpToken) {
      await syncMcpToolsFromBridge();
    }
  }

  async function invokeMcpTool(name, args, opts = {}) {
    if (!mcpUrl || !mcpToken) {
      throw new Error('fake-lgsvr has no mcpUrl/mcpToken configured');
    }
    await ensureInitialHostMcpLoaded();

    const meta = {};
    if (!opts.omitConversationId) {
      meta['antigravity.google/conversation_id'] = opts.conversationId;
    }
    if (opts.progressToken !== undefined) {
      meta['progressToken'] = opts.progressToken;
    }
    const callRecord = {
      name,
      args,
      meta,
      startedAt: Date.now(),
      result: null,
      error: null,
    };
    mcpCallLog.push(callRecord);

    const res = await postMcpRpc(
      mcpUrl,
      mcpToken,
      {
        jsonrpc: '2.0',
        id: mcpRpcId++,
        params: {
          name,
          arguments: args ?? {},
          ...(Object.keys(meta).length > 0 ? { _meta: meta } : {}),
        },
        method: 'tools/call',
      },
      { signal: opts.signal },
    );

    if (res.jsonrpc?.error) {
      callRecord.error = res.jsonrpc.error;
      return { error: res.jsonrpc.error, result: null };
    }
    callRecord.result = res.jsonrpc?.result ?? null;
    return { error: null, result: callRecord.result };
  }

  function pushUpdateToCascade(cascade, update) {
    const frame = encodeConnectFrame(0x00, { update });
    for (const sub of cascade.subscribers) {
      if (!sub.writableEnded && !sub.destroyed) {
        sub.write(frame);
      }
    }
  }

  function endStreamsForCascade(cascade, errorObj, rawDrop = false) {
    const endFrame = rawDrop ? null : encodeConnectFrame(0x02, errorObj ? { error: errorObj } : {});
    for (const sub of [...cascade.subscribers]) {
      cascade.subscribers.delete(sub);
      if (!sub.writableEnded && !sub.destroyed) {
        if (endFrame) {
          sub.write(endFrame);
        }
        sub.end();
      }
    }
  }

  async function executeDefaultScenario(cascade, requestBody, scenario, signal) {
    const emitStep = (stepIndex, stepObj, status = 'CASCADE_RUN_STATUS_RUNNING') => {
      cascade.steps[stepIndex] = structuredClone(stepObj);
      persistCascade(cascade);
      pushUpdateToCascade(cascade, {
        status,
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [stepIndex],
            steps: [structuredClone(stepObj)],
          },
        },
      });
    };

    if (scenario.streamError) {
      if (scenario.delayMs) await sleep(scenario.delayMs, signal);
      endStreamsForCascade(cascade, scenario.streamError);
      return;
    }

    if (scenario.prematureStreamClose) {
      if (scenario.delayMs) await sleep(scenario.delayMs, signal);
      endStreamsForCascade(cascade, undefined, true);
      return;
    }

    if (scenario.delayMs) {
      await sleep(scenario.delayMs, signal);
    }

    // 1. Append USER_INPUT step
    const userText = (requestBody.items ?? []).map((i) => i.text).join('\n');
    const userStepIdx = cascade.steps.length;
    emitStep(userStepIdx, {
      type: 'CORTEX_STEP_TYPE_USER_INPUT',
      status: 'CORTEX_STEP_STATUS_DONE',
    });

    if (scenario.errorStep) {
      const errIdx = cascade.steps.length;
      emitStep(errIdx, {
        type: 'CORTEX_STEP_TYPE_ERROR_MESSAGE',
        status: 'CORTEX_STEP_STATUS_ERROR',
        errorMessage: {
          error: {
            ...(scenario.errorStep.userErrorMessage !== undefined ||
            scenario.errorStep.message !== undefined
              ? {
                  userErrorMessage:
                    scenario.errorStep.userErrorMessage ??
                    scenario.errorStep.message ??
                    'Fake error',
                }
              : {}),
            ...(scenario.errorStep.shortError !== undefined
              ? { shortError: scenario.errorStep.shortError }
              : {}),
            ...(scenario.errorStep.fullError !== undefined
              ? { fullError: scenario.errorStep.fullError }
              : {}),
            errorCode: scenario.errorStep.code ?? 'INTERNAL',
          },
          ...(scenario.errorStep.detailMessage !== undefined
            ? { message: scenario.errorStep.detailMessage }
            : {}),
        },
      });
      return;
    }

    if (scenario.emptyOutput) {
      const plannerIdx = cascade.steps.length;
      emitStep(plannerIdx, {
        type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
        status: 'CORTEX_STEP_STATUS_DONE',
        plannerResponse: { response: '' },
      });
      appendUsageEntry(
        cascade,
        scenario.usage ?? {
          inputTokens: 100,
          outputTokens: 0,
          cacheReadTokens: 0,
          cacheCreationTokens: 0,
        },
        plannerIdx,
      );
      if (!signal.aborted) {
        pushUpdateToCascade(cascade, { status: 'CASCADE_RUN_STATUS_IDLE' });
      }
      return;
    }

    // 2. If scenario has toolBatches, run planner -> MCP tool batches -> final planner
    if (Array.isArray(scenario.toolBatches) && scenario.toolBatches.length > 0) {
      const allPlannedCalls = scenario.toolBatches.flat();
      const plannerIdx = cascade.steps.length;

      let accThinking = '';
      for (const chunk of scenario.preToolThinking ?? []) {
        accThinking += chunk;
        emitStep(plannerIdx, {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_GENERATING',
          plannerResponse: { thinking: accThinking },
        });
      }

      let accText = '';
      for (const chunk of scenario.preToolText ?? []) {
        accText += chunk;
        emitStep(plannerIdx, {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_GENERATING',
          plannerResponse: {
            ...(accThinking ? { thinking: accThinking } : {}),
            response: accText,
          },
        });
      }

      emitStep(plannerIdx, {
        type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
        status: 'CORTEX_STEP_STATUS_DONE',
        plannerResponse: {
          ...(accThinking ? { thinking: accThinking } : {}),
          ...(accText ? { response: accText } : {}),
          toolCalls: allPlannedCalls.map((tc) => ({
            id: tc.id,
            name: tc.name,
            argumentsJson: JSON.stringify(tc.args ?? {}),
          })),
        },
      });

      if (scenario.preToolUsage) {
        appendUsageEntry(cascade, scenario.preToolUsage, plannerIdx);
      }

      // Pre-create MCP_TOOL steps as PENDING for all batches
      const stepIndexByCall = new Map();
      for (const tc of allPlannedCalls) {
        const idx = cascade.steps.length;
        stepIndexByCall.set(tc, idx);
        emitStep(idx, {
          type: 'CORTEX_STEP_TYPE_MCP_TOOL',
          status: 'CORTEX_STEP_STATUS_PENDING',
          mcpTool: {
            toolCall: {
              id: tc.id,
              name: tc.name,
              argumentsJson: JSON.stringify(tc.args ?? {}),
            },
            toolName: tc.name,
          },
        });
      }

      const collectedResults = [];

      // Execute each mini-batch in sequence (within each batch, all calls run in parallel!)
      for (const batch of scenario.toolBatches) {
        if (signal.aborted) return;

        for (const tc of batch) {
          const idx = stepIndexByCall.get(tc);
          emitStep(idx, {
            type: 'CORTEX_STEP_TYPE_MCP_TOOL',
            status: 'CORTEX_STEP_STATUS_RUNNING',
            mcpTool: {
              toolCall: {
                id: tc.id,
                name: tc.name,
                argumentsJson: JSON.stringify(tc.args ?? {}),
              },
              toolName: tc.name,
            },
          });
        }

        const batchResults = await Promise.all(
          batch.map(async (tc) => {
            if (typeof tc.dispatchDelayMs === 'number' && tc.dispatchDelayMs > 0) {
              await new Promise((resolve) => setTimeout(resolve, tc.dispatchDelayMs));
              if (signal.aborted) {
                return { tc, mcpRes: { error: { code: -32000, message: 'aborted' } } };
              }
            }
            const convId = Object.prototype.hasOwnProperty.call(tc, 'conversationIdOverride')
              ? tc.conversationIdOverride
              : cascade.cascadeId;
            const mcpRes = await invokeMcpTool(tc.name, tc.args ?? {}, {
              conversationId: convId,
              omitConversationId: Boolean(tc.omitConversationId),
              progressToken: tc.progressToken,
              signal,
            });
            return { tc, mcpRes };
          }),
        );

        if (signal.aborted) return;

        for (const { tc, mcpRes } of batchResults) {
          collectedResults.push({ id: tc.id, name: tc.name, ...mcpRes });
          const idx = stepIndexByCall.get(tc);
          emitStep(idx, {
            type: 'CORTEX_STEP_TYPE_MCP_TOOL',
            status: mcpRes.error ? 'CORTEX_STEP_STATUS_ERROR' : 'CORTEX_STEP_STATUS_DONE',
            mcpTool: {
              toolCall: {
                id: tc.id,
                name: tc.name,
                argumentsJson: JSON.stringify(tc.args ?? {}),
              },
              toolName: tc.name,
              resultString: JSON.stringify(mcpRes.result ?? mcpRes.error ?? {}),
              isError: Boolean(mcpRes.error || mcpRes.result?.isError),
            },
          });
        }
      }

      if (typeof scenario.onToolResults === 'function') {
        scenario.onToolResults(collectedResults);
      }

      if (signal.aborted) return;

      if (scenario.settleSilentlyAfterTools) {
        if (!signal.aborted) {
          pushUpdateToCascade(cascade, { status: 'CASCADE_RUN_STATUS_IDLE' });
        }
        return;
      }

      if (cascade.pendingSteerMessages && cascade.pendingSteerMessages.length > 0) {
        const queued = cascade.pendingSteerMessages.splice(0, cascade.pendingSteerMessages.length);
        for (const msg of queued) {
          const steerIdx = cascade.steps.length;
          emitStep(steerIdx, {
            type: 'CORTEX_STEP_TYPE_USER_INPUT',
            status: 'CORTEX_STEP_STATUS_DONE',
            userInput: {
              items: msg.items,
              ...(msg.media ? { media: msg.media } : {}),
            },
          });
        }
      }

      // Post-tool planner response
      const finalPlannerIdx = cascade.steps.length;
      let postThinking = '';
      for (const chunk of scenario.postToolThinking ?? []) {
        postThinking += chunk;
        emitStep(finalPlannerIdx, {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_GENERATING',
          plannerResponse: { thinking: postThinking },
        });
      }

      const postChunks = scenario.postToolText ?? [`Done after tools for: ${userText}`];
      let postText = '';
      for (const chunk of postChunks) {
        postText += chunk;
        emitStep(finalPlannerIdx, {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_GENERATING',
          plannerResponse: {
            ...(postThinking ? { thinking: postThinking } : {}),
            response: postText,
          },
        });
        if (typeof scenario.postToolChunkDelayMs === 'number' && scenario.postToolChunkDelayMs > 0) {
          await sleep(scenario.postToolChunkDelayMs, signal);
        }
      }
      if (typeof scenario.postToolBeforeDoneDelayMs === 'number' && scenario.postToolBeforeDoneDelayMs > 0) {
        await sleep(scenario.postToolBeforeDoneDelayMs, signal);
      }

      emitStep(finalPlannerIdx, {
        type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
        status: 'CORTEX_STEP_STATUS_DONE',
        plannerResponse: {
          ...(postThinking ? { thinking: postThinking } : {}),
          response: postText,
          ...(scenario.stopReason ? { stopReason: scenario.stopReason } : {}),
        },
      });

      appendUsageEntry(
        cascade,
        scenario.usage ?? {
          inputTokens: 100,
          outputTokens: 25,
          cacheReadTokens: 0,
          cacheCreationTokens: 0,
        },
        finalPlannerIdx,
      );
    } else {
      // Simple text / thinking response
      const plannerIdx = cascade.steps.length;
      let accThinking = '';
      for (const chunk of scenario.thinking ?? []) {
        accThinking += chunk;
        emitStep(plannerIdx, {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_GENERATING',
          plannerResponse: { thinking: accThinking },
        });
      }

      const textChunks = scenario.text ?? [`Echo: ${userText}`];
      let accText = '';
      for (const chunk of textChunks) {
        accText += chunk;
        emitStep(plannerIdx, {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_GENERATING',
          plannerResponse: {
            ...(accThinking ? { thinking: accThinking } : {}),
            response: accText,
          },
        });
        if (typeof scenario.textChunkDelayMs === 'number' && scenario.textChunkDelayMs > 0) {
          await sleep(scenario.textChunkDelayMs, signal);
        }
      }
      if (typeof scenario.beforeDoneDelayMs === 'number' && scenario.beforeDoneDelayMs > 0) {
        await sleep(scenario.beforeDoneDelayMs, signal);
      }

      emitStep(plannerIdx, {
        type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
        status: 'CORTEX_STEP_STATUS_DONE',
        plannerResponse: {
          ...(accThinking ? { thinking: accThinking } : {}),
          response: accText,
          ...(scenario.stopReason ? { stopReason: scenario.stopReason } : {}),
        },
      });

      appendUsageEntry(
        cascade,
        scenario.usage ?? {
          inputTokens: 100,
          outputTokens: 25,
          cacheReadTokens: 0,
          cacheCreationTokens: 0,
        },
        plannerIdx,
      );
    }

    if (!signal.aborted) {
      pushUpdateToCascade(cascade, { status: 'CASCADE_RUN_STATUS_IDLE' });
    }
  }

  function dequeueScenarioFor(cascadeId) {
    const perCascade = cascadeScenarioQueues.get(cascadeId);
    if (perCascade && perCascade.length > 0) {
      return perCascade.shift();
    }
    if (scenarioQueue.length > 0) {
      return scenarioQueue.shift();
    }
    return null;
  }

  function runCascadeTurn(cascade, requestBody) {
    if (cascade.activeAbort) {
      cascade.activeAbort.abort();
    }
    cascade.pendingSteerMessages = [];
    const abortController = new AbortController();
    cascade.activeAbort = abortController;

    const nextScenario = dequeueScenarioFor(cascade.cascadeId);

    const ctx = {
      cascadeId: cascade.cascadeId,
      cascade,
      request: requestBody,
      signal: abortController.signal,
      get mcpTools() {
        return mcpTools;
      },
      pushUpdate: (update) => pushUpdateToCascade(cascade, update),
      endStream: (errorObj) => endStreamsForCascade(cascade, errorObj),
      callMcpTool: (name, args, opts) =>
        invokeMcpTool(name, args, {
          conversationId: cascade.cascadeId,
          signal: abortController.signal,
          ...opts,
        }),
      appendStep: (step) => {
        const idx = cascade.steps.length;
        cascade.steps.push(structuredClone(step));
        persistCascade(cascade);
        return idx;
      },
      updateStep: (idx, step) => {
        cascade.steps[idx] = structuredClone(step);
        persistCascade(cascade);
      },
      addUsage: (usage, stepIdx) => {
        appendUsageEntry(cascade, usage, stepIdx);
      },
    };

    const runner = async () => {
      try {
        await ensureInitialHostMcpLoaded();
        if (typeof nextScenario === 'function') {
          await nextScenario(ctx);
        } else if (nextScenario !== null) {
          await executeDefaultScenario(cascade, requestBody, nextScenario, abortController.signal);
        } else if (typeof scenarioHandler === 'function') {
          await scenarioHandler(ctx);
        } else {
          await executeDefaultScenario(cascade, requestBody, {}, abortController.signal);
        }
      } catch {
        // Swallow cancellation / abort errors inside background fake turn
      } finally {
        if (cascade.activeAbort === abortController) {
          cascade.activeAbort = null;
        }
      }
    };

    setImmediate(() => {
      void runner();
    });
  }

  const server = http.createServer(async (req, res) => {
    try {
      const providedCsrf = req.headers['x-codeium-csrf-token'];
      if (providedCsrf !== csrfToken) {
        sendConnectJson(res, 401, {
          code: 'unauthenticated',
          message: 'Invalid CSRF token',
        });
        return;
      }

      const urlPath = new URL(req.url ?? '/', 'http://127.0.0.1').pathname;
      if (!urlPath.startsWith(SERVICE_PREFIX)) {
        sendConnectJson(res, 404, {
          code: 'not_found',
          message: `Unknown path: ${urlPath}`,
        });
        return;
      }

      const method = urlPath.slice(SERVICE_PREFIX.length);
      const rawBuf = await readAllBody(req);

      if (method === 'StreamAgentStateUpdates') {
        const reqBody = decodeConnectRequestFrame(rawBuf);
        rpcLog.push({
          method,
          body: reqBody,
          headers: { ...req.headers },
          timestamp: Date.now(),
        });

        const cascade = cascades.get(reqBody.conversationId);
        if (!cascade) {
          sendConnectJson(res, 404, {
            code: 'not_found',
            message: `Unknown cascadeId: ${reqBody.conversationId}`,
          });
          return;
        }

        res.writeHead(200, {
          'Content-Type': 'application/connect+json',
          'Connect-Protocol-Version': '1',
        });
        res.flushHeaders();

        cascade.subscribers.add(res);
        req.on('close', () => {
          cascade.subscribers.delete(res);
        });
        res.on('close', () => {
          cascade.subscribers.delete(res);
        });

        if (sendInitialIdle) {
          res.write(
            encodeConnectFrame(0x00, {
              update: {
                status: 'CASCADE_RUN_STATUS_IDLE',
                ...(cascade.steps.length > 0
                  ? {
                      mainTrajectoryUpdate: {
                        stepsUpdate: {
                          indices: cascade.steps.map((_, i) => i),
                          steps: structuredClone(cascade.steps),
                        },
                      },
                    }
                  : {}),
              },
            }),
          );
        }
        return;
      }

      const body = rawBuf.byteLength > 0 ? JSON.parse(rawBuf.toString('utf8')) : {};
      rpcLog.push({
        method,
        body,
        headers: { ...req.headers },
        timestamp: Date.now(),
      });

      switch (method) {
        case 'GetAuthStatus': {
          sendConnectJson(res, 200, {
            authResult: { hasValidAuth },
          });
          return;
        }

        case 'GetAvailableModels': {
          sendConnectJson(res, 200, {
            response: { models: modelsMap },
          });
          return;
        }

        case 'RefreshMcpServers': {
          const shallow = body.shallow === true;
          const serverName = body.serverName;
          const targetsHost = serverName === undefined || serverName === '' || serverName === 'host';
          let reloaded = false;

          if (targetsHost && (!hostMcpLoaded || shallow)) {
            await syncMcpToolsFromBridge();
            reloaded = true;
          }

          refreshCalls.push({
            shallow,
            serverName,
            reloaded,
            timestamp: Date.now(),
          });

          sendConnectJson(res, 200, {});
          return;
        }

        case 'StartCascade': {
          const cascadeId = allocateCascadeId();
          const record = {
            cascadeId,
            model: body.requestedModel ?? '',
            steps: [],
            generatorMetadata: [],
            metaStepIndices: [],
            subscribers: new Set(),
            activeAbort: null,
          };
          cascades.set(cascadeId, record);
          persistCascade(record);
          sendConnectJson(res, 200, { cascadeId });
          return;
        }

        case 'SendUserCascadeMessage': {
          const cascade = cascades.get(body.cascadeId);
          if (!cascade) {
            sendConnectJson(res, 404, {
              code: 'not_found',
              message: `Unknown cascadeId: ${body.cascadeId}`,
            });
            return;
          }
          if (
            cascade.activeAbort !== null &&
            body.deliveryStrategy === 'MESSAGE_DELIVERY_STRATEGY_NEXT_INVOCATION'
          ) {
            if (failNextSteerSend) {
              failNextSteerSend = false;
              sendConnectJson(res, 503, {
                code: 'unavailable',
                message: 'Simulated mid-turn steer enqueue failure',
              });
              return;
            }
            (cascade.pendingSteerMessages ??= []).push({
              items: structuredClone(body.items ?? []),
              ...(body.media ? { media: structuredClone(body.media) } : {}),
            });
            sendConnectJson(res, 200, {});
            return;
          }
          sendConnectJson(res, 200, {});
          runCascadeTurn(cascade, body);
          return;
        }

        case 'GetCascadeTrajectorySteps': {
          const cascade = cascades.get(body.cascadeId);
          if (!cascade) {
            sendConnectJson(res, 404, {
              code: 'not_found',
              message: `Unknown cascadeId: ${body.cascadeId}`,
            });
            return;
          }

          let offset = 0;
          if (body.stepOffset !== undefined) {
            if (
              typeof body.stepOffset !== 'number' ||
              !Number.isInteger(body.stepOffset) ||
              body.stepOffset < 0
            ) {
              sendConnectJson(res, 400, {
                code: 'invalid_argument',
                message: `Invalid stepOffset: ${String(body.stepOffset)}`,
              });
              return;
            }
            offset = body.stepOffset;
          }

          const slice = cascade.steps.slice(offset, offset + trajectoryPageSize);
          sendConnectJson(res, 200, { steps: structuredClone(slice) });
          return;
        }

        case 'GetCascadeTrajectoryGeneratorMetadata': {
          const cascade = cascades.get(body.cascadeId);
          if (!cascade) {
            sendConnectJson(res, 404, {
              code: 'not_found',
              message: `Unknown cascadeId: ${body.cascadeId}`,
            });
            return;
          }
          sendConnectJson(res, 200, {
            generatorMetadata: structuredClone(cascade.generatorMetadata),
          });
          return;
        }

        case 'CancelCascadeInvocation': {
          const cascade = cascades.get(body.cascadeId);
          const hadActiveTurn = Boolean(cascade && cascade.activeAbort !== null);
          if (cascade) {
            cascade.pendingSteerMessages = [];
            cascade.activeAbort?.abort();
            cascade.activeAbort = null;
          }
          sendConnectJson(res, 200, {});
          if (cascade && hadActiveTurn && !suppressCancelIdle) {
            const settleCanceledCascade = () => {
              const updatedIndices = [];
              const updatedSteps = [];
              for (let i = 0; i < cascade.steps.length; i++) {
                const st = cascade.steps[i];
                if (!st || !NON_TERMINAL_STEP_STATUSES.has(st.status)) {
                  continue;
                }
                const canceledStep = {
                  ...structuredClone(st),
                  status: 'CORTEX_STEP_STATUS_CANCELED',
                };
                cascade.steps[i] = canceledStep;
                updatedIndices.push(i);
                updatedSteps.push(structuredClone(canceledStep));
                if (
                  canceledStep.type === 'CORTEX_STEP_TYPE_PLANNER_RESPONSE' &&
                  !cascade.metaStepIndices.includes(i)
                ) {
                  appendUsageEntry(
                    cascade,
                    {
                      inputTokens: 100,
                      outputTokens: 0,
                      cacheReadTokens: 0,
                      cacheCreationTokens: 0,
                    },
                    i,
                  );
                }
              }
              persistCascade(cascade);
              pushUpdateToCascade(cascade, {
                status: 'CASCADE_RUN_STATUS_CANCELING',
                ...(updatedSteps.length > 0
                  ? {
                      mainTrajectoryUpdate: {
                        stepsUpdate: {
                          indices: updatedIndices,
                          steps: updatedSteps,
                        },
                      },
                    }
                  : {}),
              });
              pushUpdateToCascade(cascade, { status: 'CASCADE_RUN_STATUS_IDLE' });
            };
            if (cancelSettleDelayMs > 0) {
              setTimeout(settleCanceledCascade, cancelSettleDelayMs);
            } else {
              queueMicrotask(settleCanceledCascade);
            }
          }
          return;
        }

        case 'RevertToCascadeStep': {
          if (failRevert) {
            sendConnectJson(res, 412, {
              code: 'failed_precondition',
              message: 'Simulated RevertToCascadeStep failure',
            });
            return;
          }
          const cascade = cascades.get(body.cascadeId);
          if (!cascade) {
            sendConnectJson(res, 404, {
              code: 'not_found',
              message: `Unknown cascadeId: ${body.cascadeId}`,
            });
            return;
          }

          const stepIndex = body.stepIndex ?? 0;
          if (
            typeof stepIndex !== 'number' ||
            !Number.isInteger(stepIndex) ||
            stepIndex < 0 ||
            stepIndex >= cascade.steps.length - 1
          ) {
            sendConnectJson(res, 400, {
              code: 'invalid_argument',
              message: `step_index out of bounds: ${String(stepIndex)} (steps=${cascade.steps.length})`,
            });
            return;
          }

          for (let i = stepIndex + 1; i < cascade.steps.length; i++) {
            const removedStatus = cascade.steps[i]?.status;
            if (NON_TERMINAL_STEP_STATUSES.has(removedStatus)) {
              sendConnectJson(res, 412, {
                code: 'failed_precondition',
                message: `cannot revert non-terminal step at index ${i} (status=${String(removedStatus)})`,
              });
              return;
            }
          }

          const { nextMeta, nextIndices } = sliceMetadataUpToStep(cascade, stepIndex);
          cascade.steps = cascade.steps.slice(0, stepIndex + 1);
          cascade.generatorMetadata = nextMeta;
          cascade.metaStepIndices = nextIndices;
          persistCascade(cascade);

          sendConnectJson(res, 200, {});
          return;
        }

        case 'ForkConversation': {
          if (failFork) {
            sendConnectJson(res, 412, {
              code: 'failed_precondition',
              message: 'Simulated ForkConversation failure',
            });
            return;
          }
          const source = cascades.get(body.sourceCascadeId);
          if (!source) {
            sendConnectJson(res, 404, {
              code: 'not_found',
              message: `Unknown sourceCascadeId: ${body.sourceCascadeId}`,
            });
            return;
          }

          const forkAt = body.forkAtStepIndex;
          if (
            typeof forkAt !== 'number' ||
            !Number.isInteger(forkAt) ||
            forkAt < 0 ||
            forkAt >= source.steps.length
          ) {
            sendConnectJson(res, 400, {
              code: 'invalid_argument',
              message: `fork_at_step_index out of bounds: ${String(forkAt)} (steps=${source.steps.length})`,
            });
            return;
          }

          const targetStep = source.steps[forkAt];
          const nextStep = forkAt + 1 < source.steps.length ? source.steps[forkAt + 1] : null;
          const isMidTurnToolBoundary =
            Boolean(targetStep) &&
            (targetStep.type === 'CORTEX_STEP_TYPE_GENERIC' ||
              targetStep.type === 'CORTEX_STEP_TYPE_MCP_TOOL') &&
            targetStep.status === 'CORTEX_STEP_STATUS_DONE' &&
            nextStep?.type === 'CORTEX_STEP_TYPE_PLANNER_RESPONSE';

          if (requireForkAtTurnBoundary) {
            const isTurnBoundary =
              targetStep &&
              targetStep.type !== 'CORTEX_STEP_TYPE_USER_INPUT' &&
              (targetStep.status === 'CORTEX_STEP_STATUS_DONE' ||
                targetStep.status === 'CORTEX_STEP_STATUS_CANCELED') &&
              (nextStep === null || nextStep.type === 'CORTEX_STEP_TYPE_USER_INPUT');
            const validBoundary = isTurnBoundary || isMidTurnToolBoundary;
            if (!validBoundary) {
              sendConnectJson(res, 412, {
                code: 'failed_precondition',
                message: `forkAtStepIndex ${forkAt} is not a completed turn boundary`,
              });
              return;
            }
          }

          const newCascadeId = allocateCascadeId();
          const { nextMeta, nextIndices } = sliceMetadataUpToStep(source, forkAt);
          const forkedSteps = structuredClone(source.steps.slice(0, forkAt + 1));
          if (
            source.steps[forkAt]?.status === 'CORTEX_STEP_STATUS_CANCELED' ||
            isMidTurnToolBoundary
          ) {
            forkedSteps.push({
              type: 'CORTEX_STEP_TYPE_SYSTEM_MESSAGE',
              status: 'CORTEX_STEP_STATUS_DONE',
            });
          }
          const forkedRecord = {
            cascadeId: newCascadeId,
            model: source.model,
            steps: forkedSteps,
            generatorMetadata: nextMeta,
            metaStepIndices: nextIndices,
            subscribers: new Set(),
            activeAbort: null,
          };
          cascades.set(newCascadeId, forkedRecord);
          persistCascade(forkedRecord);

          sendConnectJson(res, 200, {
            newCascadeId,
            forkedAtStepIndex: forkAt,
          });
          return;
        }

        case 'DeleteCascadeTrajectory': {
          const cascade = cascades.get(body.cascadeId);
          if (cascade) {
            cascade.activeAbort?.abort();
            endStreamsForCascade(cascade);
            cascades.delete(body.cascadeId);
          }
          deletePersistedCascade(body.cascadeId);
          sendConnectJson(res, 200, {});
          return;
        }

        default: {
          sendConnectJson(res, 404, {
            code: 'unimplemented',
            message: `Unknown RPC method: ${method}`,
          });
          return;
        }
      }
    } catch (err) {
      sendConnectJson(res, 500, {
        code: 'internal',
        message: err instanceof Error ? err.message : String(err),
      });
    }
  });

  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => {
      server.off('error', reject);
      resolve();
    });
  });

  const addr = server.address();
  const baseUrl = `http://127.0.0.1:${addr.port}`;

  function seedSteps(cascadeId, steps, seedOptions = {}) {
    const existing = cascades.get(cascadeId);
    const clonedSteps = structuredClone(steps ?? []);
    const clonedMeta = structuredClone(
      seedOptions.generatorMetadata ?? existing?.generatorMetadata ?? [],
    );
    const metaStepIndices = Array.isArray(seedOptions.metaStepIndices)
      ? [...seedOptions.metaStepIndices]
      : clonedMeta.map(() => Math.max(0, clonedSteps.length - 1));
    const record = {
      cascadeId,
      model: seedOptions.model ?? existing?.model ?? 'MODEL_PLACEHOLDER_M18',
      steps: clonedSteps,
      generatorMetadata: clonedMeta,
      metaStepIndices,
      subscribers: existing?.subscribers ?? new Set(),
      activeAbort: existing?.activeAbort ?? null,
    };
    cascades.set(cascadeId, record);
    const match = /^fake-cascade-(\d+)$/.exec(String(cascadeId));
    if (match) {
      cascadeSeq = Math.max(cascadeSeq, Number(match[1]));
      store?.recordSeq(cascadeSeq);
    }
    persistCascade(record);
    return record;
  }

  function exportTrajectories() {
    const snapshot = {};
    for (const [id, cascade] of cascades.entries()) {
      snapshot[id] = {
        cascadeId: cascade.cascadeId,
        model: cascade.model,
        steps: structuredClone(cascade.steps),
        generatorMetadata: structuredClone(cascade.generatorMetadata),
        metaStepIndices: [...cascade.metaStepIndices],
      };
    }
    return { cascadeSeq, cascades: snapshot };
  }

  function importTrajectories(snapshot) {
    if (!snapshot || typeof snapshot !== 'object') return;
    if (Number.isInteger(snapshot.cascadeSeq) && snapshot.cascadeSeq > cascadeSeq) {
      cascadeSeq = snapshot.cascadeSeq;
      store?.recordSeq(cascadeSeq);
    }
    const entries = snapshot.cascades ?? snapshot;
    for (const [id, data] of Object.entries(entries)) {
      if (!data || typeof data !== 'object') continue;
      seedSteps(id, data.steps ?? [], {
        model: data.model,
        generatorMetadata: data.generatorMetadata ?? [],
        metaStepIndices: data.metaStepIndices,
      });
    }
  }

  async function close() {
    if (closed) return;
    closed = true;
    for (const cascade of cascades.values()) {
      cascade.activeAbort?.abort();
      endStreamsForCascade(cascade);
    }
    await new Promise((resolve) => {
      server.close(() => resolve());
      server.closeAllConnections();
    });
  }

  async function simulateExit(code = 1, signal = null) {
    if (exited) return;
    exited = true;
    await close();
    for (const cb of [...exitListeners]) {
      try {
        cb(code, signal);
      } catch {
        // Ignore listener errors
      }
    }
  }

  function toServerHandle(handleOptions = {}) {
    return {
      baseUrl,
      csrfToken,
      ...(handleOptions.rootHomeDir !== undefined
        ? { rootHomeDir: handleOptions.rootHomeDir }
        : {}),
      ...(handleOptions.persistentHomeDir !== undefined
        ? { persistentHomeDir: handleOptions.persistentHomeDir }
        : {}),
      onExit(cb) {
        exitListeners.add(cb);
      },
      async dispose() {
        exitListeners.clear();
        await close();
      },
    };
  }

  return {
    baseUrl,
    csrfToken,
    rpcLog,
    refreshCalls,
    mcpCallLog,
    cascades,
    get mcpTools() {
      return mcpTools;
    },
    get hostMcpLoaded() {
      return hostMcpLoaded;
    },
    setModels(nextModels) {
      modelsMap = structuredClone(nextModels);
    },
    setHasValidAuth(val) {
      hasValidAuth = Boolean(val);
    },
    setFailRevert(val) {
      failRevert = Boolean(val);
    },
    setFailFork(val) {
      failFork = Boolean(val);
    },
    setFailNextSteerSend(val) {
      failNextSteerSend = Boolean(val);
    },
    setCancelSettleDelayMs(ms) {
      cancelSettleDelayMs = Math.max(0, Number(ms) || 0);
    },
    setSuppressCancelIdle(val) {
      suppressCancelIdle = Boolean(val);
    },
    enqueueScenario(scenario) {
      scenarioQueue.push(scenario);
    },
    enqueueScenarioForCascade(cascadeId, scenario) {
      let queue = cascadeScenarioQueues.get(cascadeId);
      if (!queue) {
        queue = [];
        cascadeScenarioQueues.set(cascadeId, queue);
      }
      queue.push(scenario);
    },
    setScenarioHandler(fn) {
      scenarioHandler = fn;
    },
    seedSteps,
    exportTrajectories,
    importTrajectories,
    simulateExit,
    toServerHandle,
    close,
  };
}
