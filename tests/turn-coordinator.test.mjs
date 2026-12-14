import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import {
  TurnCoordinator,
  stableCanonicalJson,
} from '../src/turn-coordinator.ts';
import { LgsvrError } from '../src/types.ts';

/**
 * Controllable offline stub implementing TurnCoordinatorClient.
 * Zero network I/O; records call ordering and lets tests push stream frames deterministically.
 */
function createStubClient(overrides = {}) {
  const events = [];
  const sentMessages = [];
  const cancelCalls = [];

  let streamQueue = [];
  let streamWaiter = null;
  let streamClosed = false;
  let streamError = null;
  let streamAborted = false;
  let streamReturned = false;
  let streamStartedResolve = null;
  const streamStarted = new Promise((resolve) => {
    streamStartedResolve = resolve;
  });

  function pushFrame(frame) {
    if (streamClosed) {
      return;
    }
    if (streamWaiter !== null) {
      const w = streamWaiter;
      streamWaiter = null;
      w.resolve({ value: frame, done: false });
    } else {
      streamQueue.push(frame);
    }
  }

  function closeStream() {
    streamClosed = true;
    if (streamWaiter !== null) {
      const w = streamWaiter;
      streamWaiter = null;
      w.resolve({ value: undefined, done: true });
    }
  }

  function failStream(err) {
    streamError = err;
    streamClosed = true;
    if (streamWaiter !== null) {
      const w = streamWaiter;
      streamWaiter = null;
      w.reject(err);
    }
  }

  const client = {
    async sendUserCascadeMessage(req, opts) {
      events.push('sendUserCascadeMessage');
      sentMessages.push({ req, opts });
      if (overrides.sendUserCascadeMessage) {
        return overrides.sendUserCascadeMessage(req, opts);
      }
      return {};
    },

    streamAgentStateUpdates(req, opts) {
      events.push('streamAgentStateUpdates');
      const signal = opts?.signal;
      if (signal) {
        if (signal.aborted) {
          streamAborted = true;
        } else {
          signal.addEventListener(
            'abort',
            () => {
              streamAborted = true;
              events.push('streamAborted');
              if (streamWaiter !== null) {
                const w = streamWaiter;
                streamWaiter = null;
                w.reject(new LgsvrError('canceled', 'stream aborted'));
              }
            },
            { once: true },
          );
        }
      }

      if (overrides.streamAgentStateUpdates) {
        return overrides.streamAgentStateUpdates(req, opts);
      }

      return {
        [Symbol.asyncIterator]() {
          return this;
        },
        next() {
          streamStartedResolve?.();
          if (streamAborted) {
            return Promise.reject(new LgsvrError('canceled', 'stream aborted'));
          }
          if (streamQueue.length > 0) {
            return Promise.resolve({ value: streamQueue.shift(), done: false });
          }
          if (streamError !== null) {
            const err = streamError;
            streamError = null;
            return Promise.reject(err);
          }
          if (streamClosed) {
            return Promise.resolve({ value: undefined, done: true });
          }
          return new Promise((resolve, reject) => {
            streamWaiter = { resolve, reject };
          });
        },
        return() {
          streamReturned = true;
          streamClosed = true;
          events.push('streamReturned');
          if (streamWaiter !== null) {
            const w = streamWaiter;
            streamWaiter = null;
            w.resolve({ value: undefined, done: true });
          }
          return Promise.resolve({ value: undefined, done: true });
        },
        throw(err) {
          streamClosed = true;
          return Promise.reject(err);
        },
      };
    },

    async getCascadeTrajectorySteps(req, opts) {
      events.push('getCascadeTrajectorySteps');
      if (overrides.getCascadeTrajectorySteps) {
        return overrides.getCascadeTrajectorySteps(req, opts);
      }
      return { steps: [] };
    },

    async getCascadeTrajectoryGeneratorMetadata(req, opts) {
      events.push('getCascadeTrajectoryGeneratorMetadata');
      if (overrides.getCascadeTrajectoryGeneratorMetadata) {
        return overrides.getCascadeTrajectoryGeneratorMetadata(req, opts);
      }
      return { generatorMetadata: [] };
    },

    async cancelCascadeInvocation(req, opts) {
      events.push('cancelCascadeInvocation');
      cancelCalls.push({ req, opts });
      if (overrides.cancelCascadeInvocation) {
        return overrides.cancelCascadeInvocation(req, opts);
      }
      return {};
    },
  };

  return {
    client,
    events,
    sentMessages,
    cancelCalls,
    streamStarted,
    pushFrame,
    closeStream,
    failStream,
    get isStreamAborted() {
      return streamAborted;
    },
    get isStreamReturned() {
      return streamReturned;
    },
  };
}

async function collectEvents(iterable) {
  const out = [];
  for await (const ev of iterable) {
    out.push(ev);
  }
  return out;
}

describe('TurnCoordinator (L2)', () => {
  it('streams thinking + text deltas, ignores initial IDLE & baseline steps, and settles concurrently on IDLE', async () => {
    let stepsInFlight = false;
    let metaInFlight = false;
    let observedConcurrency = false;

    const stub = createStubClient({
      async getCascadeTrajectorySteps() {
        stepsInFlight = true;
        if (metaInFlight) observedConcurrency = true;
        await new Promise((r) => setTimeout(r, 15));
        if (metaInFlight) observedConcurrency = true;
        stepsInFlight = false;
        return {
          steps: [
            { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
            { type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE' },
            { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
            {
              type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
              status: 'CORTEX_STEP_STATUS_DONE',
              plannerResponse: {
                thinking: 'Plan A. Plan B.',
                response: 'Hello world!',
                stopReason: 'STOP_REASON_STOP',
              },
            },
          ],
        };
      },
      async getCascadeTrajectoryGeneratorMetadata() {
        metaInFlight = true;
        if (stepsInFlight) observedConcurrency = true;
        await new Promise((r) => setTimeout(r, 15));
        if (stepsInFlight) observedConcurrency = true;
        metaInFlight = false;
        return {
          generatorMetadata: [
            {
              chatModel: {
                usage: {
                  inputTokens: '120',
                  outputTokens: '45',
                  cacheReadTokens: 30,
                  cacheCreationTokens: 10,
                  thinkingOutputTokens: 15,
                },
              },
            },
          ],
        };
      },
    });

    const coordinator = new TurnCoordinator({
      client: stub.client,
      cascadeId: 'cascade-1',
      baselineStepCount: 2,
    });

    const runPromise = collectEvents(
      coordinator.start({
        items: [{ text: 'Hi' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
      }),
    );

    await stub.streamStarted;

    // 1. Initial IDLE snapshot with historical steps (index < baselineStepCount=2) MUST be ignored
    stub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_IDLE',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [0, 1],
            steps: [
              { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
              {
                type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                status: 'CORTEX_STEP_STATUS_DONE',
                plannerResponse: {
                  thinking: 'OLD THINKING',
                  response: 'OLD RESPONSE',
                },
              },
            ],
          },
        },
      },
    });

    // 2. Turn becomes RUNNING and emits incremental deltas at index 3 (>= 2)
    stub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [2, 3],
            steps: [
              { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
              {
                type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                status: 'CORTEX_STEP_STATUS_GENERATING',
                plannerResponse: {
                  thinking: 'Plan A.',
                  response: 'Hello',
                },
              },
            ],
          },
        },
      },
    });

    // Duplicate + extended chunk at index 3 (must only emit new suffix)
    stub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [3],
            steps: [
              {
                type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                status: 'CORTEX_STEP_STATUS_DONE',
                plannerResponse: {
                  thinking: 'Plan A. Plan B.',
                  response: 'Hello world!',
                },
              },
            ],
          },
        },
      },
    });

    // 3. Final IDLE settlement
    stub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_IDLE',
      },
    });

    const yielded = await runPromise;

    // Stream subscription MUST precede SendUserCascadeMessage
    assert.equal(stub.events[0], 'streamAgentStateUpdates');
    assert.equal(stub.events[1], 'sendUserCascadeMessage');
    assert.equal(stub.sentMessages[0].req.blocking, false);
    assert.equal(observedConcurrency, true, 'steps and metadata RPCs must run concurrently');
    assert.equal(coordinator.baselineStepCount, 2, 'baselineStepCount must remain immutable');

    assert.deepEqual(yielded, [
      { type: 'thinking_delta', delta: 'Plan A.' },
      { type: 'text_delta', delta: 'Hello' },
      { type: 'thinking_delta', delta: ' Plan B.' },
      { type: 'text_delta', delta: ' world!' },
      {
        type: 'done',
        stopReason: 'stop',
        finalStepCount: 4,
        usage: {
          input: 120,
          output: 45,
          cacheRead: 30,
          cacheWrite: 10,
          thinkingOutput: 15,
          totalTokens: 205,
        },
      },
    ]);
  });

  it('fast-paths parallel multi-tool batch without waiting for microSettleMs and correlates duplicate names by canonical args', async () => {
    const stub = createStubClient({
      async getCascadeTrajectorySteps() {
        return {
          steps: [
            { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
            { type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE' },
            { type: 'CORTEX_STEP_TYPE_MCP_TOOL' },
            { type: 'CORTEX_STEP_TYPE_MCP_TOOL' },
            {
              type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
              metadata: {
                usage: { inputTokens: 50, outputTokens: 20 },
              },
              plannerResponse: { response: 'All done', stopReason: 'MAX_TOKENS' },
            },
          ],
        };
      },
      async getCascadeTrajectoryGeneratorMetadata() {
        // Empty generatorMetadata -> exercises step metadata fallback!
        return { generatorMetadata: [] };
      },
    });

    // Huge microSettleMs proves fast-path triggers immediately (0ms wait)
    const coordinator = new TurnCoordinator({
      client: stub.client,
      cascadeId: 'cascade-parallel',
      baselineStepCount: 0,
      microSettleMs: 5_000,
    });

    const t0 = Date.now();
    const phase1Promise = collectEvents(
      coordinator.start({
        items: [{ text: 'Read two files' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
      }),
    );

    await stub.streamStarted;

    // Planner response DONE with two calls sharing the same tool name 'read_file'
    stub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [1, 2, 3],
            steps: [
              {
                type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                status: 'CORTEX_STEP_STATUS_DONE',
                plannerResponse: {
                  toolCalls: [
                    { id: 'tc-first', name: 'read_file', argumentsJson: '{"a":1,"path":"a.txt"}' },
                    { id: 'tc-second', name: 'read_file', argumentsJson: '{"a":2,"path":"b.txt"}' },
                  ],
                },
              },
              { type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_RUNNING' },
              { type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_RUNNING' },
            ],
          },
        },
      },
    });

    // Arrive in reverse order with scrambled JSON key ordering
    const ac1 = new AbortController();
    const ac2 = new AbortController();
    const callBPromise = coordinator.handleToolCall(
      'read_file',
      { path: 'b.txt', a: 2 },
      ac2.signal,
    );
    const callAPromise = coordinator.handleToolCall(
      'read_file',
      { path: 'a.txt', a: 1 },
      ac1.signal,
    );

    const phase1Events = await phase1Promise;
    const elapsedMs = Date.now() - t0;

    assert.ok(
      elapsedMs < 1_000,
      `Fast path should not wait for 5000ms microSettleMs (took ${elapsedMs}ms)`,
    );
    assert.equal(coordinator.parkedCallCount, 2);
    assert.deepEqual(phase1Events, [
      {
        type: 'tool_use',
        toolCalls: [
          { id: 'tc-second', name: 'read_file', arguments: { path: 'b.txt', a: 2 } },
          { id: 'tc-first', name: 'read_file', arguments: { path: 'a.txt', a: 1 } },
        ],
      },
    ]);

    // Resume with tool results
    const results = new Map([
      ['tc-first', { content: [{ type: 'text', text: 'content A' }] }],
      ['tc-second', { content: [{ type: 'text', text: 'content B' }] }],
    ]);

    const phase2Promise = collectEvents(coordinator.resumeWithToolResults(results));

    const [resA, resB] = await Promise.all([callAPromise, callBPromise]);
    assert.deepEqual(resA, { content: [{ type: 'text', text: 'content A' }] });
    assert.deepEqual(resB, { content: [{ type: 'text', text: 'content B' }] });
    assert.equal(coordinator.parkedCallCount, 0);

    // Emit final planner response + IDLE on the SAME live stream
    stub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [2, 3, 4],
            steps: [
              { type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_DONE' },
              { type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_DONE' },
              {
                type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                status: 'CORTEX_STEP_STATUS_DONE',
                plannerResponse: { response: 'All done', stopReason: 'MAX_TOKENS' },
              },
            ],
          },
        },
      },
    });
    stub.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });

    const phase2Events = await phase2Promise;
    assert.deepEqual(phase2Events, [
      { type: 'text_delta', delta: 'All done' },
      {
        type: 'done',
        stopReason: 'length',
        finalStepCount: 5,
        usage: {
          input: 50,
          output: 20,
          cacheRead: 0,
          cacheWrite: 0,
          totalTokens: 70,
        },
      },
    ]);
  });

  it('handles serialized mini-batches under one activePlannerStepIndex without deadlocking on PENDING steps', async () => {
    const stub = createStubClient({
      async getCascadeTrajectorySteps() {
        return {
          steps: new Array(6).fill({ type: 'CORTEX_STEP_TYPE_USER_INPUT' }),
        };
      },
      async getCascadeTrajectoryGeneratorMetadata() {
        return {
          generatorMetadata: [{ chatModel: { usage: { inputTokens: 10, outputTokens: 5 } } }],
        };
      },
    });

    const coordinator = new TurnCoordinator({
      client: stub.client,
      cascadeId: 'cascade-serial',
      baselineStepCount: 1,
      microSettleMs: 25,
    });

    const phase1Promise = collectEvents(
      coordinator.start({
        items: [{ text: 'Run A then B' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
      }),
    );

    await stub.streamStarted;

    // Single PLANNER_RESPONSE (step 2) plans [toolA, toolB]; Cascade serializes them: A=RUNNING, B=PENDING
    stub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [2, 3, 4],
            steps: [
              {
                type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                status: 'CORTEX_STEP_STATUS_DONE',
                plannerResponse: {
                  toolCalls: [
                    { id: 'id-A', name: 'toolA', argumentsJson: '{"x":1}' },
                    { id: 'id-B', name: 'toolB', argumentsJson: '{"y":2}' },
                  ],
                },
              },
              { type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_RUNNING' },
              { type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_PENDING' },
            ],
          },
        },
      },
    });

    const acA = new AbortController();
    const callAPromise = coordinator.handleToolCall('toolA', { x: 1 }, acA.signal);

    // Must yield [toolA] after ~25ms microSettleMs without waiting for PENDING toolB
    const phase1Events = await phase1Promise;
    assert.deepEqual(phase1Events, [
      {
        type: 'tool_use',
        toolCalls: [{ id: 'id-A', name: 'toolA', arguments: { x: 1 } }],
      },
    ]);
    assert.deepEqual(coordinator.parkedCallIds, ['id-A']);

    // Resume A -> plannerResponseDone must stay true for the same activePlannerStepIndex=2!
    const phase2Promise = collectEvents(
      coordinator.resumeWithToolResults(
        new Map([['id-A', { content: [{ type: 'text', text: 'A ok' }] }]]),
      ),
    );
    assert.deepEqual(await callAPromise, { content: [{ type: 'text', text: 'A ok' }] });

    // Even if step 2 DONE is re-broadcast, remainingExpectedToolCalls must NOT be reset to [A, B]
    stub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [2, 3, 4],
            steps: [
              {
                type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                status: 'CORTEX_STEP_STATUS_DONE',
                plannerResponse: {
                  toolCalls: [
                    { id: 'id-A', name: 'toolA', argumentsJson: '{"x":1}' },
                    { id: 'id-B', name: 'toolB', argumentsJson: '{"y":2}' },
                  ],
                },
              },
              { type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_DONE' },
              { type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_RUNNING' },
            ],
          },
        },
      },
    });

    const acB = new AbortController();
    const callBPromise = coordinator.handleToolCall('toolB', { y: 2 }, acB.signal);

    // Now remainingExpectedToolCalls has only [toolB], so phase 2 catches [toolB] immediately
    const phase2Events = await phase2Promise;
    assert.deepEqual(phase2Events, [
      {
        type: 'tool_use',
        toolCalls: [{ id: 'id-B', name: 'toolB', arguments: { y: 2 } }],
      },
    ]);

    const phase3Promise = collectEvents(
      coordinator.resumeWithToolResults(
        new Map([['id-B', { content: [{ type: 'text', text: 'B ok' }] }]]),
      ),
    );
    assert.deepEqual(await callBPromise, { content: [{ type: 'text', text: 'B ok' }] });

    stub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [4, 5],
            steps: [
              { type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_DONE' },
              {
                type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                status: 'CORTEX_STEP_STATUS_DONE',
                plannerResponse: { response: 'Done AB' },
              },
            ],
          },
        },
      },
    });
    stub.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });

    const phase3Events = await phase3Promise;
    assert.equal(phase3Events[0].type, 'text_delta');
    assert.equal(phase3Events[0].delta, 'Done AB');
    assert.equal(phase3Events[1].type, 'done');
    assert.equal(phase3Events[1].finalStepCount, 6);
    assert.equal(coordinator.baselineStepCount, 1);
  });

  it('handles out-of-order dual-connection arrival where handleToolCall precedes PLANNER_RESPONSE DONE', async () => {
    const stub = createStubClient({
      async getCascadeTrajectorySteps() {
        return { steps: [{}, {}, {}] };
      },
    });

    const coordinator = new TurnCoordinator({
      client: stub.client,
      cascadeId: 'cascade-ooo',
      baselineStepCount: 0,
      microSettleMs: 50,
    });

    const phase1Promise = collectEvents(
      coordinator.start({
        items: [{ text: 'Out of order test' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
      }),
    );

    await stub.streamStarted;

    // 1. handleToolCall arrives BEFORE PLANNER_RESPONSE DONE and BEFORE MCP_TOOL RUNNING
    const ac = new AbortController();
    const callPromise = coordinator.handleToolCall('search', { q: 'test' }, ac.signal);
    assert.equal(coordinator.parkedCallCount, 1);

    // 2. MCP_TOOL enters RUNNING while PLANNER_RESPONSE is still GENERATING -> must NOT yield yet
    stub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [1, 2],
            steps: [
              {
                type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                status: 'CORTEX_STEP_STATUS_GENERATING',
                plannerResponse: { thinking: 'Searching...' },
              },
              { type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_RUNNING' },
            ],
          },
        },
      },
    });

    // Brief wait to verify it does not prematurely yield before PLANNER_RESPONSE DONE
    await new Promise((r) => setTimeout(r, 30));
    assert.deepEqual(coordinator.parkedCallIds, [], 'must not correlate before PLANNER_RESPONSE DONE');

    // 3. PLANNER_RESPONSE reaches DONE -> triggers immediate FIFO correlation with official ID
    stub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [1],
            steps: [
              {
                type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                status: 'CORTEX_STEP_STATUS_DONE',
                plannerResponse: {
                  thinking: 'Searching...',
                  toolCalls: [
                    // Args slightly different -> tests FIFO name fallback too
                    { id: 'official-search-1', name: 'search', argumentsJson: '{"q":"normalized"}' },
                  ],
                },
              },
            ],
          },
        },
      },
    });

    const phase1Events = await phase1Promise;
    assert.deepEqual(phase1Events, [
      { type: 'thinking_delta', delta: 'Searching...' },
      {
        type: 'tool_use',
        toolCalls: [{ id: 'official-search-1', name: 'search', arguments: { q: 'test' } }],
      },
    ]);

    const phase2Promise = collectEvents(
      coordinator.resumeWithToolResults(
        new Map([['official-search-1', { content: [{ type: 'text', text: 'found' }] }]]),
      ),
    );
    assert.deepEqual(await callPromise, { content: [{ type: 'text', text: 'found' }] });

    stub.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });
    const phase2Events = await phase2Promise;
    assert.equal(phase2Events[0].type, 'done');
  });

  it('resets plannerResponseDone and remainingExpectedToolCalls on higher stepIndex PLANNER_RESPONSE', async () => {
    const stub = createStubClient({
      async getCascadeTrajectorySteps() {
        return { steps: [{}, {}, {}, {}, {}, {}] };
      },
    });

    const coordinator = new TurnCoordinator({
      client: stub.client,
      cascadeId: 'cascade-multi-planner',
      baselineStepCount: 0,
      microSettleMs: 50,
    });

    const p1 = collectEvents(
      coordinator.start({
        items: [{ text: 'Two planner rounds' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
      }),
    );
    await stub.streamStarted;

    // Round 1: PLANNER_RESPONSE at step 1
    stub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [1, 2],
            steps: [
              {
                type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                status: 'CORTEX_STEP_STATUS_DONE',
                plannerResponse: {
                  toolCalls: [{ id: 'r1-call', name: 'step1_tool', argumentsJson: '{}' }],
                },
              },
              { type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_RUNNING' },
            ],
          },
        },
      },
    });

    const call1 = coordinator.handleToolCall('step1_tool', {}, new AbortController().signal);
    const ev1 = await p1;
    assert.equal(ev1[0].type, 'tool_use');
    assert.equal(ev1[0].toolCalls[0].id, 'r1-call');

    // Resume Round 1
    const p2 = collectEvents(
      coordinator.resumeWithToolResults(
        new Map([['r1-call', { content: [{ type: 'text', text: 'ok1' }] }]]),
      ),
    );
    await call1;

    // Round 2: new PLANNER_RESPONSE at higher stepIndex=3 starts GENERATING -> MUST reset plannerResponseDone=false!
    stub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [2, 3, 4],
            steps: [
              { type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_DONE' },
              {
                type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                status: 'CORTEX_STEP_STATUS_GENERATING',
                plannerResponse: { response: 'Step 2...' },
              },
              { type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_RUNNING' },
            ],
          },
        },
      },
    });

    // Tool 2 arrives while Round 2 planner is still GENERATING -> must NOT yield until step 3 reaches DONE
    const call2 = coordinator.handleToolCall('step2_tool', { n: 2 }, new AbortController().signal);
    await new Promise((r) => setTimeout(r, 30));
    assert.deepEqual(
      coordinator.parkedCallIds,
      [],
      'must wait for new PLANNER_RESPONSE step 3 DONE after reset',
    );

    // Now step 3 reaches DONE
    stub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [3],
            steps: [
              {
                type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                status: 'CORTEX_STEP_STATUS_DONE',
                plannerResponse: {
                  response: 'Step 2...',
                  toolCalls: [{ id: 'r2-call', name: 'step2_tool', argumentsJson: '{"n":2}' }],
                },
              },
            ],
          },
        },
      },
    });

    const ev2 = await p2;
    assert.deepEqual(ev2, [
      { type: 'text_delta', delta: 'Step 2...' },
      {
        type: 'tool_use',
        toolCalls: [{ id: 'r2-call', name: 'step2_tool', arguments: { n: 2 } }],
      },
    ]);

    const p3 = collectEvents(
      coordinator.resumeWithToolResults(
        new Map([['r2-call', { content: [{ type: 'text', text: 'ok2' }] }]]),
      ),
    );
    await call2;

    stub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [4, 5],
            steps: [
              { type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_DONE' },
              {
                type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                status: 'CORTEX_STEP_STATUS_DONE',
                plannerResponse: { response: 'Final!' },
              },
            ],
          },
        },
      },
    });
    stub.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });

    const ev3 = await p3;
    assert.equal(ev3[0].type, 'text_delta');
    assert.equal(ev3[0].delta, 'Final!');
    assert.equal(ev3[1].type, 'done');
    assert.equal(ev3[1].finalStepCount, 6);
  });

  it('cancel() synchronously rejects parked calls, destroys stream first, and swallows failing/hanging cancelCascadeInvocation', async () => {
    // Subcase A: cancelCascadeInvocation hangs forever -> must resolve within cancelTimeoutMs
    let cancelRpcCalled = false;
    const stubHang = createStubClient({
      cancelCascadeInvocation() {
        cancelRpcCalled = true;
        return new Promise(() => {
          // Intentionally never resolves
        });
      },
    });

    const coordinatorA = new TurnCoordinator({
      client: stubHang.client,
      cascadeId: 'cascade-cancel-hang',
      baselineStepCount: 0,
      cancelTimeoutMs: 60,
    });

    const runPromiseA = collectEvents(
      coordinatorA.start({
        items: [{ text: 'Cancel me' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
      }),
    );
    await stubHang.streamStarted;

    let rejectedImmediately = false;
    const parkedCall = coordinatorA
      .handleToolCall('slow_tool', { x: 1 }, new AbortController().signal)
      .catch((err) => {
        rejectedImmediately = true;
        return err;
      });

    assert.equal(coordinatorA.parkedCallCount, 1);

    const t0 = Date.now();
    const cancelPromise = coordinatorA.cancel();

    // Synchronously right after calling cancel() (before awaiting):
    assert.equal(coordinatorA.parkedCallCount, 0, 'parkedCallCount must be 0 synchronously');
    assert.equal(stubHang.isStreamAborted, true, 'stream must be aborted synchronously');

    const rejectedErr = await parkedCall;
    assert.equal(rejectedImmediately, true);
    assert.ok(rejectedErr instanceof LgsvrError);
    assert.equal(rejectedErr.code, 'canceled');

    // Await cancel() — must NOT block indefinitely even though cancelCascadeInvocation hangs
    await cancelPromise;
    const elapsed = Date.now() - t0;
    assert.equal(cancelRpcCalled, true);
    assert.ok(elapsed < 1_000, `cancel() should time out promptly (took ${elapsed}ms)`);

    const eventsA = await runPromiseA;
    assert.equal(eventsA.at(-1)?.type, 'error');
    assert.equal(eventsA.at(-1)?.error.code, 'canceled');

    // Verify ordering: stream aborted/returned BEFORE cancelCascadeInvocation
    const abortIdx = stubHang.events.indexOf('streamAborted');
    const cancelRpcIdx = stubHang.events.indexOf('cancelCascadeInvocation');
    assert.ok(abortIdx !== -1 && cancelRpcIdx !== -1 && abortIdx < cancelRpcIdx);

    // Subcase B: cancelCascadeInvocation throws network error -> must be swallowed
    const stubErr = createStubClient({
      async cancelCascadeInvocation() {
        throw new LgsvrError('unavailable', 'ECONNREFUSED');
      },
    });
    const coordinatorB = new TurnCoordinator({
      client: stubErr.client,
      cascadeId: 'cascade-cancel-err',
      baselineStepCount: 0,
    });

    const runPromiseB = collectEvents(
      coordinatorB.start({
        items: [{ text: 'Cancel with error' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
      }),
    );
    await stubErr.streamStarted;

    // Must not throw
    await assert.doesNotReject(() => coordinatorB.cancel());
    const eventsB = await runPromiseB;
    assert.equal(eventsB.at(-1)?.type, 'error');
    assert.equal(eventsB.at(-1)?.error.code, 'canceled');
  });

  it('rejects missing toolCallIds in resumeWithToolResults and handles CORTEX_STEP_TYPE_ERROR_MESSAGE', async () => {
    const stub = createStubClient();
    const coordinator = new TurnCoordinator({
      client: stub.client,
      cascadeId: 'cascade-err',
      baselineStepCount: 0,
    });

    const p1 = collectEvents(
      coordinator.start({
        items: [{ text: 'Error test' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
      }),
    );
    await stub.streamStarted;

    stub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [1, 2],
            steps: [
              {
                type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                status: 'CORTEX_STEP_STATUS_DONE',
                plannerResponse: {
                  toolCalls: [{ id: 'only-id', name: 'ping', argumentsJson: '{}' }],
                },
              },
              { type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_RUNNING' },
            ],
          },
        },
      },
    });

    const callPromise = coordinator.handleToolCall('ping', {}, new AbortController().signal);
    const ev1 = await p1;
    assert.equal(ev1[0].type, 'tool_use');

    // Missing toolCallId must reject with invalid_argument without resolving the parked call
    await assert.rejects(
      () => collectEvents(coordinator.resumeWithToolResults(new Map())),
      (err) => err instanceof LgsvrError && err.code === 'invalid_argument',
    );
    assert.equal(coordinator.parkedCallCount, 1);

    // Resume properly, then receive CORTEX_STEP_TYPE_ERROR_MESSAGE
    const p2 = collectEvents(
      coordinator.resumeWithToolResults(
        new Map([['only-id', { content: [{ type: 'text', text: 'pong' }] }]]),
      ),
    );
    await callPromise;

    stub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [3],
            steps: [
              {
                type: 'CORTEX_STEP_TYPE_ERROR_MESSAGE',
                errorMessage: {
                  error: {
                    errorCode: 'RESOURCE_EXHAUSTED',
                    userErrorMessage: 'Quota exceeded for ya29.secret_token_123',
                  },
                },
              },
            ],
          },
        },
      },
    });

    const ev2 = await p2;
    assert.equal(ev2.length, 1);
    assert.equal(ev2[0].type, 'error');
    assert.equal(ev2[0].error.code, 'resource_exhausted');
    assert.ok(!ev2[0].error.message.includes('ya29.secret_token_123'));
    assert.ok(ev2[0].error.message.includes('[REDACTED]'));
  });

  it('settles cleanly when IDLE arrives before handleToolCall AbortSignal fires (cross-connection race)', async () => {
    const stub = createStubClient({
      async getCascadeTrajectorySteps() {
        return {
          steps: [
            { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
            {
              type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
              status: 'CORTEX_STEP_STATUS_DONE',
              plannerResponse: { response: 'Recovered after abort' },
            },
          ],
        };
      },
      async getCascadeTrajectoryGeneratorMetadata() {
        return {
          generatorMetadata: [{ chatModel: { usage: { inputTokens: 12, outputTokens: 8 } } }],
        };
      },
    });

    const coordinator = new TurnCoordinator({
      client: stub.client,
      cascadeId: 'cascade-idle-before-abort',
      baselineStepCount: 0,
      microSettleMs: 30,
    });

    const runPromise = collectEvents(
      coordinator.start({
        items: [{ text: 'Race test' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
      }),
    );
    await stub.streamStarted;

    // 1. Turn becomes RUNNING and an uncorrelated handleToolCall arrives
    stub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [1],
            steps: [
              {
                type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                status: 'CORTEX_STEP_STATUS_GENERATING',
                plannerResponse: { response: 'Recovered after abort' },
              },
            ],
          },
        },
      },
    });

    const toolAc = new AbortController();
    const callPromise = coordinator
      .handleToolCall('flaky_tool', { a: 1 }, toolAc.signal)
      .catch((err) => err);
    assert.equal(coordinator.parkedCallCount, 1);

    // 2. IDLE arrives on StreamAgentStateUpdates BEFORE toolAc.abort() fires
    stub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_IDLE',
      },
    });

    await new Promise((r) => setTimeout(r, 20));
    assert.equal(coordinator.parkedCallCount, 1);
    assert.equal(
      stub.events.includes('getCascadeTrajectorySteps'),
      false,
      'must not settle while parkedCallCount > 0',
    );

    // 3. Now the HTTP MCP disconnect fires AbortSignal -> parkedCallCount drops to 0 -> triggers pending IDLE settle
    toolAc.abort(new Error('client disconnected'));

    const callErr = await callPromise;
    assert.ok(callErr instanceof LgsvrError);
    assert.equal(callErr.code, 'canceled');
    assert.equal(coordinator.parkedCallCount, 0);

    const yielded = await runPromise;
    assert.deepEqual(yielded, [
      { type: 'text_delta', delta: 'Recovered after abort' },
      {
        type: 'done',
        stopReason: 'stop',
        finalStepCount: 2,
        usage: {
          input: 12,
          output: 8,
          cacheRead: 0,
          cacheWrite: 0,
          totalTokens: 20,
        },
      },
    ]);
  });

  it('does not split parallel RUNNING batch when arrivedCount < runningMcpCount', async () => {
    const stub = createStubClient();
    const coordinator = new TurnCoordinator({
      client: stub.client,
      cascadeId: 'cascade-stagger-guard',
      baselineStepCount: 0,
      microSettleMs: 25,
    });

    const p1 = collectEvents(
      coordinator.start({
        items: [{ text: 'Stagger guard' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
      }),
    );
    await stub.streamStarted;

    // 3 planned tools, 2 currently RUNNING, 1 PENDING
    stub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [1, 2, 3, 4],
            steps: [
              {
                type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                status: 'CORTEX_STEP_STATUS_DONE',
                plannerResponse: {
                  toolCalls: [
                    { id: 'c1', name: 't1', argumentsJson: '{}' },
                    { id: 'c2', name: 't2', argumentsJson: '{}' },
                    { id: 'c3', name: 't3', argumentsJson: '{}' },
                  ],
                },
              },
              { type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_RUNNING' },
              { type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_RUNNING' },
              { type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_PENDING' },
            ],
          },
        },
      },
    });

    // Only 1 of 2 RUNNING calls has arrived -> arrivedCount (1) < runningMcpCount (2)
    const call1 = coordinator.handleToolCall('t1', {}, new AbortController().signal).catch(() => {});

    // Wait longer than microSettleMs (25ms): must NOT prematurely split and yield [t1] alone
    await new Promise((r) => setTimeout(r, 55));
    assert.deepEqual(
      coordinator.parkedCallIds,
      [],
      'must not yield while arrivedCount < runningMcpCount',
    );

    // Second RUNNING call arrives -> arrivedCount (2) >= runningMcpCount (2) -> microSettleMs yields [t1, t2] together
    const call2 = coordinator.handleToolCall('t2', {}, new AbortController().signal).catch(() => {});

    const ev1 = await p1;
    assert.equal(ev1.length, 1);
    assert.equal(ev1[0].type, 'tool_use');
    assert.deepEqual(
      ev1[0].toolCalls.map((c) => c.id),
      ['c1', 'c2'],
    );

    await coordinator.cancel();
    await Promise.all([call1, call2]);
  });

  it('stableCanonicalJson sorts nested object keys deterministically', () => {
    assert.equal(
      stableCanonicalJson({ b: 1, a: { z: true, y: [2, { d: 4, c: 3 }] } }),
      '{"a":{"y":[2,{"c":3,"d":4}],"z":true},"b":1}',
    );
  });
});
