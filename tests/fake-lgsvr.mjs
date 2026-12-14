import { randomBytes } from 'node:crypto';
import * as http from 'node:http';

const SERVICE_PREFIX = '/exa.language_server_pb.LanguageServerService/';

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

/**
 * Creates a programmable 100% offline fake LanguageServerService Connect-RPC server
 * bound to `127.0.0.1:0`, capable of making real loopback HTTP/SSE MCP calls back to
 * `McpBridge`.
 */
export async function createFakeLgsvr(options = {}) {
  const csrfToken = options.csrfToken ?? randomBytes(16).toString('hex');
  const mcpUrl = options.mcpUrl ?? null;
  const mcpToken = options.mcpToken ?? null;
  let hasValidAuth = options.hasValidAuth ?? true;
  let modelsMap = structuredClone(options.models ?? DEFAULT_FAKE_MODELS);
  let failRevert = options.failRevert ?? false;
  let failFork = options.failFork ?? false;
  const sendInitialIdle = options.sendInitialIdle ?? true;

  const rpcLog = [];
  const mcpCallLog = [];
  let mcpTools = [];
  let mcpRpcId = 1;
  let cascadeSeq = 0;

  /** @type {Map<string, { cascadeId: string, model: string, steps: any[], generatorMetadata: any[], subscribers: Set<http.ServerResponse>, activeAbort: AbortController | null }>} */
  const cascades = new Map();
  const scenarioQueue = [];
  let scenarioHandler = options.scenarioHandler ?? null;

  const exitListeners = new Set();
  let exited = false;
  let closed = false;

  async function syncMcpToolsFromBridge() {
    if (!mcpUrl || !mcpToken) return;
    await postMcpRpc(mcpUrl, mcpToken, {
      jsonrpc: '2.0',
      id: mcpRpcId++,
      method: 'initialize',
      params: { protocolVersion: '2025-03-26', clientInfo: { name: 'fake-lgsvr', version: '1.0' } },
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
    const listRes = await postMcpRpc(mcpUrl, mcpToken, {
      jsonrpc: '2.0',
      id: mcpRpcId++,
      method: 'tools/list',
      params: {},
    });
    mcpTools = listRes.jsonrpc?.result?.tools ?? [];
  }

  async function invokeMcpTool(name, args, opts = {}) {
    if (!mcpUrl || !mcpToken) {
      throw new Error('fake-lgsvr has no mcpUrl/mcpToken configured');
    }
    const meta = {};
    if (opts.conversationId !== undefined) {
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
        method: 'tools/call',
        params: {
          name,
          arguments: args ?? {},
          ...(Object.keys(meta).length > 0 ? { _meta: meta } : {}),
        },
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

  function endStreamsForCascade(cascade, errorObj) {
    const endFrame = encodeConnectFrame(0x02, errorObj ? { error: errorObj } : {});
    for (const sub of [...cascade.subscribers]) {
      cascade.subscribers.delete(sub);
      if (!sub.writableEnded && !sub.destroyed) {
        sub.write(endFrame);
        sub.end();
      }
    }
  }

  async function executeDefaultScenario(cascade, requestBody, scenario, signal) {
    const emitStep = (stepIndex, stepObj, status = 'CASCADE_RUN_STATUS_RUNNING') => {
      cascade.steps[stepIndex] = structuredClone(stepObj);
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
            userErrorMessage: scenario.errorStep.message ?? 'Fake error',
            errorCode: scenario.errorStep.code ?? 'INTERNAL',
          },
        },
      });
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

        // Mark batch steps RUNNING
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

        // Fire real HTTP/SSE MCP tools/call requests in parallel
        const batchResults = await Promise.all(
          batch.map(async (tc) => {
            const convId =
              tc.conversationIdOverride !== undefined
                ? tc.conversationIdOverride
                : cascade.cascadeId;
            const mcpRes = await invokeMcpTool(tc.name, tc.args ?? {}, {
              conversationId: convId,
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
    }

    if (scenario.usage) {
      cascade.generatorMetadata.push({
        chatModel: { usage: scenario.usage },
      });
    } else {
      cascade.generatorMetadata.push({
        chatModel: {
          usage: {
            inputTokens: 100,
            outputTokens: 25,
            cacheReadTokens: 0,
            cacheCreationTokens: 0,
          },
        },
      });
    }

    if (!signal.aborted) {
      pushUpdateToCascade(cascade, { status: 'CASCADE_RUN_STATUS_IDLE' });
    }
  }

  function runCascadeTurn(cascade, requestBody) {
    if (cascade.activeAbort) {
      cascade.activeAbort.abort();
    }
    const abortController = new AbortController();
    cascade.activeAbort = abortController;

    const nextScenario = scenarioQueue.length > 0 ? scenarioQueue.shift() : null;

    const ctx = {
      cascadeId: cascade.cascadeId,
      cascade,
      request: requestBody,
      signal: abortController.signal,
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
        return idx;
      },
      updateStep: (idx, step) => {
        cascade.steps[idx] = structuredClone(step);
      },
      addUsage: (usage) => {
        cascade.generatorMetadata.push({ chatModel: { usage } });
      },
    };

    const runner = async () => {
      try {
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
          await syncMcpToolsFromBridge();
          sendConnectJson(res, 200, {});
          return;
        }

        case 'StartCascade': {
          cascadeSeq += 1;
          const cascadeId = `fake-cascade-${cascadeSeq}`;
          cascades.set(cascadeId, {
            cascadeId,
            model: body.requestedModel ?? '',
            steps: [],
            generatorMetadata: [],
            subscribers: new Set(),
            activeAbort: null,
          });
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
          sendConnectJson(res, 200, { steps: structuredClone(cascade.steps) });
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
          if (cascade) {
            cascade.activeAbort?.abort();
            cascade.activeAbort = null;
          }
          sendConnectJson(res, 200, {});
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
          const stepIndex = Number(body.stepIndex ?? 0);
          if (!Number.isInteger(stepIndex) || stepIndex < 0 || stepIndex > cascade.steps.length) {
            sendConnectJson(res, 400, {
              code: 'invalid_argument',
              message: `Invalid stepIndex: ${stepIndex}`,
            });
            return;
          }
          cascade.steps = cascade.steps.slice(0, stepIndex);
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
          const forkAt = Number(body.forkAtStepIndex ?? 0);
          if (!Number.isInteger(forkAt) || forkAt < 0 || forkAt > source.steps.length) {
            sendConnectJson(res, 400, {
              code: 'invalid_argument',
              message: `Invalid forkAtStepIndex: ${forkAt}`,
            });
            return;
          }
          cascadeSeq += 1;
          const newCascadeId = `fake-cascade-${cascadeSeq}`;
          cascades.set(newCascadeId, {
            cascadeId: newCascadeId,
            model: source.model,
            steps: structuredClone(source.steps.slice(0, forkAt)),
            generatorMetadata: structuredClone(source.generatorMetadata),
            subscribers: new Set(),
            activeAbort: null,
          });
          sendConnectJson(res, 200, { cascadeId: newCascadeId });
          return;
        }

        case 'DeleteCascadeTrajectory': {
          const cascade = cascades.get(body.cascadeId);
          if (cascade) {
            cascade.activeAbort?.abort();
            endStreamsForCascade(cascade);
            cascades.delete(body.cascadeId);
          }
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

  function toServerHandle() {
    return {
      baseUrl,
      csrfToken,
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
    mcpCallLog,
    cascades,
    get mcpTools() {
      return mcpTools;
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
    enqueueScenario(scenario) {
      scenarioQueue.push(scenario);
    },
    setScenarioHandler(fn) {
      scenarioHandler = fn;
    },
    simulateExit,
    toServerHandle,
    close,
  };
}
