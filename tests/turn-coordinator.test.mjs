import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as turnCoordinatorModule from '../src/turn-coordinator.ts';
import {
  TurnCoordinator,
  classifyCascadeError,
  computeTurnUsage,
  detectSilentContextTruncation,
  isSilentContextTruncationError,
  stableCanonicalJson,
  stripSystemMessageRegurgitation,
} from '../src/turn-coordinator.ts';
import { TRAJECTORY_STEPS_PAGE_SIZE } from '../src/connect-client.ts';
import { LgsvrError } from '../src/types.ts';

/**
 * Controllable offline stub implementing TurnCoordinatorClient.
 * Zero network I/O; slices trajectory steps by `stepOffset` + 256-step page clamp
 * matching real `language_server.exe` wire behavior, and supports manual or automatic
 * `onOpen` stream handshake control.
 */
function createStubClient(overrides = {}) {
  const events = [];
  const sentMessages = [];
  const stepRequests = [];
  const cancelCalls = [];

  const manualOpen = overrides.manualOpen === true;
  const trajectorySteps = overrides.steps ?? [];

  let streamQueue = [];
  let streamWaiter = null;
  let streamClosed = false;
  let streamError = null;
  let streamAborted = false;
  let streamReturned = false;
  let streamOnOpenCb = null;
  let streamStartedResolve = null;
  const streamStarted = new Promise((resolve) => {
    streamStartedResolve = resolve;
  });

  function openStream() {
    if (!streamClosed && !streamAborted && streamOnOpenCb !== null) {
      const cb = streamOnOpenCb;
      streamOnOpenCb = null;
      events.push('streamOnOpen');
      cb();
    }
  }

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
      streamOnOpenCb = typeof opts?.onOpen === 'function' ? opts.onOpen : null;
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

      let firstNext = true;
      return {
        [Symbol.asyncIterator]() {
          return this;
        },
        next() {
          if (firstNext) {
            firstNext = false;
            streamStartedResolve?.();
            if (!manualOpen && !streamClosed && !streamAborted && streamError === null) {
              queueMicrotask(() => openStream());
            }
          }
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
      stepRequests.push({ req, opts });
      if (overrides.getCascadeTrajectorySteps) {
        return overrides.getCascadeTrajectorySteps(req, opts);
      }
      const offset = req.stepOffset ?? 0;
      return {
        steps: trajectorySteps.slice(offset, offset + TRAJECTORY_STEPS_PAGE_SIZE),
      };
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
    stepRequests,
    cancelCalls,
    streamStarted,
    openStream,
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
  it('omits deleted createTurnCoordinator wrapper and exposes mutable expectedPreToolPrefixKeys', () => {
    assert.equal('createTurnCoordinator' in turnCoordinatorModule, false);
    const stub = createStubClient();
    const coordinator = new TurnCoordinator({
      client: stub.client,
      cascadeId: 'cascade-meta',
      baselineStepCount: 3,
      baselineMetaCount: 2,
      expectedPreToolPrefixKeys: ['k0', 'k1'],
    });
    assert.equal(coordinator.baselineStepCount, 3);
    assert.equal(coordinator.baselineMetaCount, 2);
    assert.deepEqual(coordinator.expectedPreToolPrefixKeys, ['k0', 'k1']);
    coordinator.expectedPreToolPrefixKeys.push('k2');
    assert.deepEqual(coordinator.expectedPreToolPrefixKeys, ['k0', 'k1', 'k2']);
  });

  it('awaits StreamAgentStateUpdates onOpen handshake before calling SendUserCascadeMessage, and aborts enqueue on pre-open error/EOF', async () => {
    // Subcase A: Delayed onOpen blocks SendUserCascadeMessage until HTTP 200 headers arrive
    const stub = createStubClient({
      manualOpen: true,
      steps: [
        { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
        {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_DONE',
          plannerResponse: { response: 'Handshake ok' },
        },
      ],
    });

    const coordinator = new TurnCoordinator({
      client: stub.client,
      cascadeId: 'cascade-handshake',
      baselineStepCount: 0,
    });

    const runPromise = collectEvents(
      coordinator.start({
        items: [{ text: 'Wait for onOpen' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
      }),
    );

    await stub.streamStarted;
    await new Promise((r) => setTimeout(r, 25));
    assert.deepEqual(
      stub.events,
      ['streamAgentStateUpdates'],
      'must NOT send SendUserCascadeMessage before onOpen fires',
    );

    stub.openStream();
    await new Promise((r) => setTimeout(r, 10));
    assert.deepEqual(stub.events.slice(0, 3), [
      'streamAgentStateUpdates',
      'streamOnOpen',
      'sendUserCascadeMessage',
    ]);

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
                plannerResponse: { response: 'Handshake ok' },
              },
            ],
          },
        },
      },
    });
    stub.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });

    const events = await runPromise;
    assert.equal(events[0].type, 'text_delta');
    assert.equal(events[0].delta, 'Handshake ok');
    assert.equal(events[1].type, 'done');

    // Subcase B: Stream fails before onOpen -> SendUserCascadeMessage is never sent
    const stubFail = createStubClient({ manualOpen: true });
    const coordinatorFail = new TurnCoordinator({
      client: stubFail.client,
      cascadeId: 'cascade-open-fail',
      baselineStepCount: 0,
    });
    const failPromise = collectEvents(
      coordinatorFail.start({
        items: [{ text: 'Should not enqueue' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
      }),
    );
    await stubFail.streamStarted;
    stubFail.failStream(new LgsvrError('unauthenticated', 'HTTP 401 unauthorized', { httpStatus: 401 }));
    const failEvents = await failPromise;
    assert.equal(stubFail.sentMessages.length, 0);
    assert.equal(failEvents.length, 1);
    assert.equal(failEvents[0].type, 'error');
    assert.equal(failEvents[0].error.code, 'unauthenticated');

    // Subcase C: Premature stream EOF before onOpen -> protocol_error without enqueue
    const stubEof = createStubClient({ manualOpen: true });
    const coordinatorEof = new TurnCoordinator({
      client: stubEof.client,
      cascadeId: 'cascade-open-eof',
      baselineStepCount: 0,
    });
    const eofPromise = collectEvents(
      coordinatorEof.start({
        items: [{ text: 'EOF before open' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
      }),
    );
    await stubEof.streamStarted;
    stubEof.closeStream();
    const eofEvents = await eofPromise;
    assert.equal(stubEof.sentMessages.length, 0);
    assert.equal(eofEvents[0].type, 'error');
    assert.equal(eofEvents[0].error.code, 'protocol_error');

    // Subcase D: Minimal async-generator stub that yields frames without calling opts.onOpen()
    const stubMinimal = createStubClient({
      steps: [
        { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
        {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_DONE',
          plannerResponse: { response: 'From minimal generator' },
        },
      ],
      async *streamAgentStateUpdates() {
        yield {
          update: {
            status: 'CASCADE_RUN_STATUS_RUNNING',
            mainTrajectoryUpdate: {
              stepsUpdate: {
                indices: [1],
                steps: [
                  {
                    type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                    status: 'CORTEX_STEP_STATUS_DONE',
                    plannerResponse: { response: 'From minimal generator' },
                  },
                ],
              },
            },
          },
        };
        yield { update: { status: 'CASCADE_RUN_STATUS_IDLE' } };
      },
    });
    const coordinatorMin = new TurnCoordinator({
      client: stubMinimal.client,
      cascadeId: 'cascade-minimal-gen',
      baselineStepCount: 0,
    });
    const minEvents = await collectEvents(
      coordinatorMin.start({
        items: [{ text: 'Minimal' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
      }),
    );
    assert.equal(stubMinimal.sentMessages.length, 1);
    assert.equal(minEvents[0].delta, 'From minimal generator');
    assert.equal(minEvents[1].type, 'done');
  });

  it('streams deltas, slices baselineStepCount & baselineMetaCount watermarks, paginates >256 steps, flushes unstreamed tail by absolute index, and computes occupancy usage', async () => {
    let stepsInFlight = false;
    let metaInFlight = false;
    let observedConcurrency = false;

    // Build 262 steps total with baselineStepCount = 2 -> 260 new steps across 2 pages (256 + 4)!
    const allSteps = [
      { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
      { type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE' },
      { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
      {
        type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
        status: 'CORTEX_STEP_STATUS_DONE',
        plannerResponse: {
          thinking: 'Plan A. Plan B.',
          // Note trailing ' Tail!' was NOT sent on the stream; must be flushed at absStepIndex=3!
          response: 'Hello world! Tail!',
          stopReason: 'STOP_REASON_STOP',
        },
      },
    ];
    while (allSteps.length < 262) {
      allSteps.push({ type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_DONE' });
    }

    const stub = createStubClient({
      async getCascadeTrajectorySteps(req) {
        stepsInFlight = true;
        if (metaInFlight) observedConcurrency = true;
        await new Promise((r) => setTimeout(r, 10));
        if (metaInFlight) observedConcurrency = true;
        stepsInFlight = false;
        const offset = req.stepOffset ?? 0;
        return {
          steps: allSteps.slice(offset, offset + TRAJECTORY_STEPS_PAGE_SIZE),
        };
      },
      async getCascadeTrajectoryGeneratorMetadata() {
        metaInFlight = true;
        if (stepsInFlight) observedConcurrency = true;
        await new Promise((r) => setTimeout(r, 10));
        if (stepsInFlight) observedConcurrency = true;
        metaInFlight = false;
        return {
          generatorMetadata: [
            // Historical entry 0 (below baselineMetaCount = 1) -> must be ignored!
            {
              chatModel: {
                usage: {
                  inputTokens: 99_999,
                  outputTokens: 88_888,
                  cacheReadTokens: 77_777,
                  cacheCreationTokens: 66_666,
                },
              },
            },
            // Current turn step 1 entry
            {
              chatModel: {
                usage: {
                  inputTokens: 500,
                  outputTokens: 30,
                  cacheReadTokens: 1_000,
                  cacheCreationTokens: 200,
                  thinkingOutputTokens: 10,
                },
              },
            },
            // Current turn final step 2 entry: prompt occupancy comes from THIS entry, output sums!
            {
              chatModel: {
                usage: {
                  inputTokens: '600',
                  responseOutputTokens: '50',
                  thinkingOutputTokens: '15',
                  cacheReadTokens: 1_500,
                  cacheCreationTokens: 40,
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
      baselineMetaCount: 1,
    });

    const runPromise = collectEvents(
      coordinator.start({
        items: [{ text: 'Hi' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
      }),
    );

    await stub.streamStarted;
    await new Promise((r) => setTimeout(r, 10));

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

    // 2. Turn becomes RUNNING and emits incremental deltas at absolute index 3 (>= 2)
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

    assert.equal(stub.events[0], 'streamAgentStateUpdates');
    assert.equal(stub.events[1], 'streamOnOpen');
    assert.equal(stub.events[2], 'sendUserCascadeMessage');
    assert.equal(stub.sentMessages[0].req.blocking, false);
    assert.equal(observedConcurrency, true, 'steps and metadata RPCs must run concurrently');
    assert.deepEqual(
      stub.stepRequests.map((r) => r.req.stepOffset),
      [2, 258],
      'must paginate trajectory steps starting from baselineStepCount=2',
    );

    assert.deepEqual(yielded, [
      { type: 'thinking_delta', delta: 'Plan A.' },
      { type: 'text_delta', delta: 'Hello' },
      { type: 'thinking_delta', delta: ' Plan B.' },
      { type: 'text_delta', delta: ' world!' },
      { type: 'text_delta', delta: ' Tail!' },
      {
        type: 'done',
        stopReason: 'stop',
        finalStepCount: 262,
        finalMetaCount: 3,
        usage: {
          // Final entry prompt occupancy: 600, 1500, 40 (NOT summed!)
          input: 600,
          // Summed output: 30 + (50 + 15) = 95
          output: 95,
          cacheRead: 1_500,
          cacheWrite: 40,
          // Summed thinking: 10 + 15 = 25
          thinkingOutput: 25,
          totalTokens: 600 + 95 + 1_500 + 40,
        },
      },
    ]);
  });

  it('strips <SYSTEM_MESSAGE> regurgitation prefix-invariantly across chunks, enforces 8 KiB holdback cap, and guards shrinking rewrites', async () => {
    // Direct unit checks on stripSystemMessageRegurgitation
    assert.equal(
      stripSystemMessageRegurgitation(
        'The following is a <SYSTEM_MESSAGE>hidden</SYSTEM_MESSAGE>\nAnswer',
        true,
      ),
      'Answer',
    );
    assert.equal(
      stripSystemMessageRegurgitation(
        'Hello\nThe following is a <SYSTEM_MESSAGE>mid</SYSTEM_MESSAGE>  \r\nWorld',
        true,
      ),
      'Hello\nWorld',
      'must preserve preceding \\n while stripping trailing spaces + \\r\\n',
    );
    assert.equal(
      stripSystemMessageRegurgitation(
        'Inline: The following is a <SYSTEM_MESSAGE>keep me</SYSTEM_MESSAGE>\nNext',
        true,
      ),
      'Inline: The following is a <SYSTEM_MESSAGE>keep me</SYSTEM_MESSAGE>\nNext',
      'must never strip mid-line mentions',
    );
    assert.equal(
      stripSystemMessageRegurgitation(
        'The following is a <SYSTEM_MESSAGE>hidden</SYSTEM_MESSAGE> \rKeepBareCr',
        true,
      ),
      '\rKeepBareCr',
      'must preserve a bare \\r not followed by \\n after </SYSTEM_MESSAGE>',
    );
    assert.equal(
      stripSystemMessageRegurgitation(
        'The following is a <SYSTEM_MESSAGE>hidden</SYSTEM_MESSAGE>\r',
        false,
      ),
      '',
      'must hold back trailing bare \\r at chunk boundary while !isDone',
    );
    assert.equal(
      stripSystemMessageRegurgitation(
        'The following is a <SYSTEM_MESSAGE>hidden</SYSTEM_MESSAGE>\rNextChar',
        false,
      ),
      '\rNextChar',
      'must release held-back bare \\r once non-\\n character follows',
    );

    // Streaming multi-frame test with early stripped block, split marker, split \r\n, >8 KiB overflow, and shrink rewrite
    const bigBody = 'x'.repeat(8_250);
    const finalRaw = `Intro\n${bigBody.slice(0, 0)}After`;
    const stub = createStubClient({
      steps: [
        { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
        {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_DONE',
          plannerResponse: {
            response:
              'The following is a <SYSTEM_MESSAGE>boot</SYSTEM_MESSAGE>\n' +
              'Line1\n' +
              'The following is a <SYSTEM_MESSAGE>mid\nblock</SYSTEM_MESSAGE> \r\n' +
              'The following is awesome!',
          },
        },
      ],
    });

    const coordinator = new TurnCoordinator({
      client: stub.client,
      cascadeId: 'cascade-filter',
      baselineStepCount: 0,
    });

    const runPromise = collectEvents(
      coordinator.start({
        items: [{ text: 'Filter test' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
      }),
    );
    await stub.streamStarted;
    await new Promise((r) => setTimeout(r, 10));

    // Frame 1: early closed block at index 0 + "Line1\n" + partial marker prefix "The foll"
    const prefix0 = 'The following is a <SYSTEM_MESSAGE>boot</SYSTEM_MESSAGE>\n';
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
                plannerResponse: {
                  response: `${prefix0}Line1\nThe foll`,
                },
              },
            ],
          },
        },
      },
    });

    // Frame 2: unclosed <SYSTEM_MESSAGE> block (<= 8 KiB) + closed trailing \r without \n yet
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
                plannerResponse: {
                  response: `${prefix0}Line1\nThe following is a <SYSTEM_MESSAGE>mid\nblock</SYSTEM_MESSAGE> \r`,
                },
              },
            ],
          },
        },
      },
    });

    // Frame 3: \n arrives after \r, followed by partial prefix "The following is "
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
                plannerResponse: {
                  response: `${prefix0}Line1\nThe following is a <SYSTEM_MESSAGE>mid\nblock</SYSTEM_MESSAGE> \r\nThe following is `,
                },
              },
            ],
          },
        },
      },
    });

    // Frame 4: server momentarily shrinks/rewrites cumulative text shorter, then Frame 5 diverges to "The following is awesome!"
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
                plannerResponse: {
                  response: `${prefix0}Li`,
                },
              },
            ],
          },
        },
      },
    });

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
                  response:
                    `${prefix0}Line1\nThe following is a <SYSTEM_MESSAGE>mid\nblock</SYSTEM_MESSAGE> \r\nThe following is awesome!`,
                },
              },
            ],
          },
        },
      },
    });

    stub.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });

    const events = await runPromise;
    // Frame 1 emitted "Line1\n"; Frame 4 shrank emitted offset to "Li" (2), Frame 5 emitted remaining "ne1\nThe following is awesome!"
    assert.equal(events[0].type, 'text_delta');
    assert.equal(events[0].delta, 'Line1\n');
    assert.equal(events[1].type, 'text_delta');
    assert.equal(events[1].delta, 'ne1\nThe following is awesome!');
    assert.equal(events[2].type, 'done');
    assert.ok(finalRaw.length > 0);

    // Verify >8 KiB unclosed holdback cap releases verbatim and stays prefix-stable if closed later
    const releasedOffsets = new Set();
    const overCapChunk1 = `Lead\nThe following is a <SYSTEM_MESSAGE>${bigBody}`;
    const cleaned1 = stripSystemMessageRegurgitation(overCapChunk1, false, releasedOffsets);
    assert.equal(cleaned1, overCapChunk1);
    assert.equal(releasedOffsets.has(5), true);

    const overCapChunk2 = `${overCapChunk1}</SYSTEM_MESSAGE>\nTail`;
    const cleaned2 = stripSystemMessageRegurgitation(overCapChunk2, true, releasedOffsets);
    assert.equal(
      cleaned2.startsWith(cleaned1),
      true,
      'must not retroactively strip an >8 KiB block whose prefix was already released',
    );
  });

  it('fast-paths parallel multi-tool batch without waiting for microSettleMs and computes step-fallback occupancy usage', async () => {
    const stub = createStubClient({
      steps: [
        { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
        {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          metadata: {
            usage: { inputTokens: 200, outputTokens: 15, cacheReadTokens: 100 },
          },
        },
        { type: 'CORTEX_STEP_TYPE_MCP_TOOL' },
        { type: 'CORTEX_STEP_TYPE_MCP_TOOL' },
        {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          metadata: {
            usage: { inputTokens: 350, outputTokens: 25, cacheReadTokens: 180, cacheCreationTokens: 20 },
          },
          plannerResponse: { response: 'All done', stopReason: 'MAX_TOKENS' },
        },
      ],
      async getCascadeTrajectoryGeneratorMetadata() {
        // Empty generatorMetadata -> exercises step metadata fallback with occupancy rule!
        return { generatorMetadata: [] };
      },
    });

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
    await new Promise((r) => setTimeout(r, 10));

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
    assert.deepEqual(coordinator.parkedCallIds, ['tc-first', 'tc-second']);
    assert.deepEqual(phase1Events, [
      {
        type: 'tool_use',
        toolCalls: [
          { id: 'tc-first', name: 'read_file', arguments: { path: 'a.txt', a: 1 } },
          { id: 'tc-second', name: 'read_file', arguments: { path: 'b.txt', a: 2 } },
        ],
        usage: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, totalTokens: 0 },
      },
    ]);

    const results = new Map([
      ['tc-first', { content: [{ type: 'text', text: 'content A' }] }],
      ['tc-second', { content: [{ type: 'text', text: 'content B' }] }],
    ]);

    const phase2Promise = collectEvents(coordinator.resumeWithToolResults(results));

    const [resA, resB] = await Promise.all([callAPromise, callBPromise]);
    assert.deepEqual(resA, { content: [{ type: 'text', text: 'content A' }] });
    assert.deepEqual(resB, { content: [{ type: 'text', text: 'content B' }] });
    assert.equal(coordinator.parkedCallCount, 0);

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
        finalMetaCount: 0,
        usage: {
          // Final step prompt occupancy: 350, 180, 20; summed output: 15 + 25 = 40
          input: 350,
          output: 40,
          cacheRead: 180,
          cacheWrite: 20,
          totalTokens: 350 + 40 + 180 + 20,
        },
      },
    ]);
  });

  it('retires resolved MCP_TOOL step indices across rounds even when earlier DONE frames are omitted or re-broadcast as RUNNING', async () => {
    const stub = createStubClient({
      steps: [
        { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
        { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
        { type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE' },
        { type: 'CORTEX_STEP_TYPE_MCP_TOOL' },
        { type: 'CORTEX_STEP_TYPE_MCP_TOOL' },
        {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_DONE',
          plannerResponse: { response: 'Done AB' },
        },
      ],
      async getCascadeTrajectoryGeneratorMetadata() {
        return {
          generatorMetadata: [{ chatModel: { usage: { inputTokens: 10, outputTokens: 5 } } }],
        };
      },
    });

    const coordinator = new TurnCoordinator({
      client: stub.client,
      cascadeId: 'cascade-retired-mcp',
      baselineStepCount: 1,
      microSettleMs: 25,
    });

    const phase1Promise = collectEvents(
      coordinator.start({
        items: [{ text: 'Run A then B then C' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
      }),
    );

    await stub.streamStarted;
    await new Promise((r) => setTimeout(r, 10));

    // Single PLANNER_RESPONSE (step 2) plans [toolA, toolB, toolC]; A=RUNNING (step 3), B=PENDING (step 4), C=PENDING (step 5)
    stub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [2, 3, 4, 5],
            steps: [
              {
                type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                status: 'CORTEX_STEP_STATUS_DONE',
                plannerResponse: {
                  toolCalls: [
                    { id: 'id-A', name: 'toolA', argumentsJson: '{"x":1}' },
                    { id: 'id-B', name: 'toolB', argumentsJson: '{"y":2}' },
                    { id: 'id-C', name: 'toolC', argumentsJson: '{"z":3}' },
                  ],
                },
              },
              { type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_RUNNING' },
              { type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_PENDING' },
              { type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_PENDING' },
            ],
          },
        },
      },
    });

    const callAPromise = coordinator.handleToolCall('toolA', { x: 1 }, new AbortController().signal);
    const phase1Events = await phase1Promise;
    assert.equal(phase1Events[0].toolCalls[0].id, 'id-A');

    // Resume A -> step 3 MUST be retired into #retiredMcpStepIndices immediately!
    const phase2Promise = collectEvents(
      coordinator.resumeWithToolResults(
        new Map([['id-A', { content: [{ type: 'text', text: 'A ok' }] }]]),
      ),
    );
    await callAPromise;

    // Server OMITS step 3 DONE frame (or even re-sends stale RUNNING on step 3!) while starting step 4 (toolB=RUNNING), keeping step 5 PENDING!
    // Without #retiredMcpStepIndices, runningMcpCount would be 2 (steps 3 & 4) while arrivedCount is 1 (toolB), stalling forever!
    stub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [3, 4, 5],
            steps: [
              { type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_RUNNING' },
              { type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_RUNNING' },
              { type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_PENDING' },
            ],
          },
        },
      },
    });

    const callBPromise = coordinator.handleToolCall('toolB', { y: 2 }, new AbortController().signal);
    const phase2Events = await phase2Promise;
    assert.deepEqual(phase2Events, [
      {
        type: 'tool_use',
        toolCalls: [{ id: 'id-B', name: 'toolB', arguments: { y: 2 } }],
        usage: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, totalTokens: 0 },
      },
    ]);

    // Finish C cleanly
    const phase3Promise = collectEvents(
      coordinator.resumeWithToolResults(
        new Map([['id-B', { content: [{ type: 'text', text: 'B ok' }] }]]),
      ),
    );
    await callBPromise;

    stub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [5],
            steps: [{ type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_RUNNING' }],
          },
        },
      },
    });
    const callCPromise = coordinator.handleToolCall('toolC', { z: 3 }, new AbortController().signal);
    const phase3Events = await phase3Promise;
    assert.equal(phase3Events[0].toolCalls[0].id, 'id-C');

    const phase4Promise = collectEvents(
      coordinator.resumeWithToolResults(
        new Map([['id-C', { content: [{ type: 'text', text: 'C ok' }] }]]),
      ),
    );
    await callCPromise;
    stub.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });

    const phase4Events = await phase4Promise;
    assert.equal(phase4Events[0].type, 'text_delta');
    assert.equal(phase4Events[0].delta, 'Done AB');
    assert.equal(phase4Events[1].type, 'done');
    assert.equal(phase4Events[1].finalStepCount, 6);
  });

  it('noteShortCircuitedToolCall enables 0 ms fast-path on mixed [valid, forbidden] batches (both post-DONE and pre-DONE) and clean silent IDLE stop', async () => {
    // Subcase A: Mixed [valid, forbidden] post-DONE + pre-DONE across two planner rounds with 5000ms microSettleMs
    const stub = createStubClient({
      steps: [
        { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
        { type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE' },
        { type: 'CORTEX_STEP_TYPE_MCP_TOOL' },
        { type: 'CORTEX_STEP_TYPE_MCP_TOOL' },
        { type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE' },
        { type: 'CORTEX_STEP_TYPE_MCP_TOOL' },
      ],
    });

    const coordinator = new TurnCoordinator({
      client: stub.client,
      cascadeId: 'cascade-short-circuit',
      baselineStepCount: 0,
      microSettleMs: 5_000,
    });

    const t0 = Date.now();
    const p1 = collectEvents(
      coordinator.start({
        items: [{ text: 'Mixed batch' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
      }),
    );
    await stub.streamStarted;
    await new Promise((r) => setTimeout(r, 10));

    // Out-of-order: forbidden tool arrives BEFORE PLANNER_RESPONSE DONE!
    coordinator.noteShortCircuitedToolCall('forbidden_tool', { secret: true });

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
                    { id: 'id-forbidden', name: 'forbidden_tool', argumentsJson: '{"secret":true}' },
                    { id: 'id-allowed', name: 'allowed_tool', argumentsJson: '{"ok":1}' },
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

    const callAllowed = coordinator.handleToolCall(
      'allowed_tool',
      { ok: 1 },
      new AbortController().signal,
    );

    const ev1 = await p1;
    assert.ok(Date.now() - t0 < 1_000, 'mixed batch must fast-path in 0 ms');
    assert.deepEqual(ev1, [
      {
        type: 'tool_use',
        toolCalls: [{ id: 'id-allowed', name: 'allowed_tool', arguments: { ok: 1 } }],
        usage: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, totalTokens: 0 },
      },
    ]);

    // Round 2: Resume allowed_tool, then Cascade attempts ONLY a forbidden tool and stops silently at IDLE!
    const p2 = collectEvents(
      coordinator.resumeWithToolResults(
        new Map([['id-allowed', { content: [{ type: 'text', text: 'allowed ok' }] }]]),
      ),
    );
    await callAllowed;

    stub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [4, 5],
            steps: [
              {
                type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                status: 'CORTEX_STEP_STATUS_DONE',
                plannerResponse: {
                  toolCalls: [{ id: 'id-forb-2', name: 'disabled_tool', argumentsJson: '{}' }],
                },
              },
              { type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_RUNNING' },
            ],
          },
        },
      },
    });

    coordinator.noteShortCircuitedToolCall('disabled_tool', {});
    stub.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });

    const ev2 = await p2;
    assert.equal(
      ev2.length,
      1,
      'silent IDLE after short-circuited tool error must settle done without malformed_response',
    );
    assert.equal(ev2[0].type, 'done');

    // Subcase B: Staggered [valid_running, forbidden_running_short_circuited, pending_third]
    // where forbidden's DONE frame has NOT arrived yet -> effectiveRunningMcpCount drops to 1 so valid yields!
    const stubStaggerSc = createStubClient({
      steps: [
        { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
        { type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE' },
        { type: 'CORTEX_STEP_TYPE_MCP_TOOL' },
        { type: 'CORTEX_STEP_TYPE_MCP_TOOL' },
        { type: 'CORTEX_STEP_TYPE_MCP_TOOL' },
      ],
    });
    const coordStaggerSc = new TurnCoordinator({
      client: stubStaggerSc.client,
      cascadeId: 'cascade-stagger-sc',
      baselineStepCount: 0,
      microSettleMs: 25,
    });
    const pSc = collectEvents(
      coordStaggerSc.start({
        items: [{ text: 'Stagger + short-circuit' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
      }),
    );
    await stubStaggerSc.streamStarted;
    await new Promise((r) => setTimeout(r, 10));

    stubStaggerSc.pushFrame({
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
                    { id: 'sc-v1', name: 'v1', argumentsJson: '{}' },
                    { id: 'sc-f2', name: 'f2', argumentsJson: '{}' },
                    { id: 'sc-p3', name: 'p3', argumentsJson: '{}' },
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

    const v1Call = coordStaggerSc.handleToolCall('v1', {}, new AbortController().signal);
    coordStaggerSc.noteShortCircuitedToolCall('f2', {});

    const evSc = await pSc;
    assert.deepEqual(evSc, [
      {
        type: 'tool_use',
        toolCalls: [{ id: 'sc-v1', name: 'v1', arguments: {} }],
        usage: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, totalTokens: 0 },
      },
    ]);
    await coordStaggerSc.cancel({ skipRpc: true });
    await Promise.allSettled([v1Call]);
  });

  it('resets short-circuit state across planner rounds without splitting staggered batches or losing early Round-2 short-circuits', async () => {
    // Subcase A: Round 1 plans ONLY [bad_tool] (short-circuited); Round 2 plans staggered [v1(RUNNING), v2(RUNNING), v3(PENDING)]
    const stubA = createStubClient({
      steps: [
        { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
        { type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE' },
        { type: 'CORTEX_STEP_TYPE_MCP_TOOL' },
        { type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE' },
        { type: 'CORTEX_STEP_TYPE_MCP_TOOL' },
        { type: 'CORTEX_STEP_TYPE_MCP_TOOL' },
        { type: 'CORTEX_STEP_TYPE_MCP_TOOL' },
        {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_DONE',
          plannerResponse: { response: 'Completed after Round 2' },
        },
      ],
    });

    const coordA = new TurnCoordinator({
      client: stubA.client,
      cascadeId: 'cascade-r1-sc-r2-stagger',
      baselineStepCount: 0,
      microSettleMs: 25,
    });

    const p1 = collectEvents(
      coordA.start({
        items: [{ text: 'Round 1 short-circuit into Round 2 stagger' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
      }),
    );
    await stubA.streamStarted;
    await new Promise((r) => setTimeout(r, 10));

    // Round 1 (stepIndex = 1): plans ONLY bad_tool (step 2 stays RUNNING on wire)
    stubA.pushFrame({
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
                  toolCalls: [{ id: 'r1-bad', name: 'bad_tool', argumentsJson: '{}' }],
                },
              },
              { type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_RUNNING' },
            ],
          },
        },
      },
    });

    coordA.noteShortCircuitedToolCall('bad_tool', {});

    // Round 2 (stepIndex = 3 > 1): plans [v1(RUNNING, step 4), v2(RUNNING, step 5), v3(PENDING, step 6)]
    stubA.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [3, 4, 5, 6],
            steps: [
              {
                type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                status: 'CORTEX_STEP_STATUS_DONE',
                plannerResponse: {
                  toolCalls: [
                    { id: 'r2-v1', name: 'v1', argumentsJson: '{"i":1}' },
                    { id: 'r2-v2', name: 'v2', argumentsJson: '{"i":2}' },
                    { id: 'r2-v3', name: 'v3', argumentsJson: '{"i":3}' },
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

    // v1 arrives BEFORE v2: Round 1's #shortCircuitedInBatchCount MUST have reset to 0 so v1 waits for v2!
    const callV1 = coordA.handleToolCall('v1', { i: 1 }, new AbortController().signal);
    await new Promise((r) => setTimeout(r, 55));
    assert.deepEqual(
      coordA.parkedCallIds,
      [],
      'must NOT split v1 away from v2 due to leaked Round-1 short-circuit count',
    );

    const callV2 = coordA.handleToolCall('v2', { i: 2 }, new AbortController().signal);
    const evBatch1 = await p1;
    assert.equal(evBatch1.length, 1);
    assert.equal(evBatch1[0].type, 'tool_use');
    assert.deepEqual(
      evBatch1[0].toolCalls.map((c) => c.id),
      ['r2-v1', 'r2-v2'],
    );

    // Resume [v1, v2], then v3 transitions to RUNNING and yields
    const p2 = collectEvents(
      coordA.resumeWithToolResults(
        new Map([
          ['r2-v1', { content: [{ type: 'text', text: 'ok1' }] }],
          ['r2-v2', { content: [{ type: 'text', text: 'ok2' }] }],
        ]),
      ),
    );
    await Promise.all([callV1, callV2]);

    stubA.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [6],
            steps: [{ type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_RUNNING' }],
          },
        },
      },
    });
    const callV3 = coordA.handleToolCall('v3', { i: 3 }, new AbortController().signal);
    const evBatch2 = await p2;
    assert.deepEqual(
      evBatch2[0].toolCalls.map((c) => c.id),
      ['r2-v3'],
    );

    const p3 = collectEvents(
      coordA.resumeWithToolResults(
        new Map([['r2-v3', { content: [{ type: 'text', text: 'ok3' }] }]]),
      ),
    );
    await callV3;
    stubA.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });
    const evDone = await p3;
    assert.equal(evDone.at(-1)?.type, 'done');

    // Subcase B: Out-of-order short-circuited call + valid call for Round 2 arriving BEFORE Round 2's PLANNER_RESPONSE frame
    const stubB = createStubClient({
      steps: [
        { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
        { type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE' },
        { type: 'CORTEX_STEP_TYPE_MCP_TOOL' },
        { type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE' },
        { type: 'CORTEX_STEP_TYPE_MCP_TOOL' },
        { type: 'CORTEX_STEP_TYPE_MCP_TOOL' },
      ],
    });
    const coordB = new TurnCoordinator({
      client: stubB.client,
      cascadeId: 'cascade-r2-early-sc',
      baselineStepCount: 0,
      microSettleMs: 5_000,
    });

    const pb1 = collectEvents(
      coordB.start({
        items: [{ text: 'Early R2 short-circuit' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
      }),
    );
    await stubB.streamStarted;
    await new Promise((r) => setTimeout(r, 10));

    // Round 1: only bad_r1 (step 2 stays RUNNING)
    stubB.pushFrame({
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
                  toolCalls: [{ id: 'id-bad-r1', name: 'bad_r1', argumentsJson: '{}' }],
                },
              },
              { type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_RUNNING' },
            ],
          },
        },
      },
    });
    coordB.noteShortCircuitedToolCall('bad_r1', {});

    // Round 2 calls arrive over MCP BEFORE Round 2's PLANNER_RESPONSE (step 3) arrives on stream!
    coordB.noteShortCircuitedToolCall('bad_r2', { k: 9 });
    const earlyGoodR2 = coordB.handleToolCall('good_r2', { k: 1 }, new AbortController().signal);
    await new Promise((r) => setTimeout(r, 25));
    assert.deepEqual(
      coordB.parkedCallIds,
      [],
      'must wait for Round 2 PLANNER_RESPONSE DONE rather than correlating against finished Round 1',
    );

    const tb0 = Date.now();
    stubB.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [3, 4, 5],
            steps: [
              {
                type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                status: 'CORTEX_STEP_STATUS_DONE',
                plannerResponse: {
                  toolCalls: [
                    { id: 'id-bad-r2', name: 'bad_r2', argumentsJson: '{"k":9}' },
                    { id: 'id-good-r2', name: 'good_r2', argumentsJson: '{"k":1}' },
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

    const evB1 = await pb1;
    assert.ok(Date.now() - tb0 < 1_000, 'queued Round-2 short-circuit must enable 0 ms fast-path on DONE');
    assert.deepEqual(evB1, [
      {
        type: 'tool_use',
        toolCalls: [{ id: 'id-good-r2', name: 'good_r2', arguments: { k: 1 } }],
        usage: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, totalTokens: 0 },
      },
    ]);

    await coordB.cancel({ skipRpc: true });
    await Promise.allSettled([earlyGoodR2]);
  });

  it('fails with retryable "provider stopped with: malformed_response" when turn or post-tool round settles IDLE with empty output', async () => {
    // Subcase A: Initial turn settles IDLE with only stripped <SYSTEM_MESSAGE> / whitespace
    const stubEmpty = createStubClient({
      steps: [
        { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
        {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_DONE',
          plannerResponse: {
            response: 'The following is a <SYSTEM_MESSAGE>internal</SYSTEM_MESSAGE>\n   ',
          },
        },
      ],
    });

    const coordinatorA = new TurnCoordinator({
      client: stubEmpty.client,
      cascadeId: 'cascade-empty-init',
      baselineStepCount: 0,
    });

    const pA = collectEvents(
      coordinatorA.start({
        items: [{ text: 'Hello?' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
      }),
    );
    await stubEmpty.streamStarted;
    await new Promise((r) => setTimeout(r, 10));

    stubEmpty.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_RUNNING' } });
    stubEmpty.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });

    const evA = await pA;
    const errEventA = evA.at(-1);
    assert.equal(errEventA?.type, 'error');
    assert.equal(errEventA?.error.code, 'unavailable');
    assert.equal(errEventA?.error.message, 'provider stopped with: malformed_response');
    assert.equal(errEventA?.error.retryable, true);

    // Subcase B: Post-tool phase settles IDLE with zero output
    const stubPostEmpty = createStubClient({
      steps: [
        { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
        { type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE' },
        { type: 'CORTEX_STEP_TYPE_MCP_TOOL' },
      ],
    });
    const coordinatorB = new TurnCoordinator({
      client: stubPostEmpty.client,
      cascadeId: 'cascade-empty-post-tool',
      baselineStepCount: 0,
    });

    const p1 = collectEvents(
      coordinatorB.start({
        items: [{ text: 'Call tool then blank' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
      }),
    );
    await stubPostEmpty.streamStarted;
    await new Promise((r) => setTimeout(r, 10));

    stubPostEmpty.pushFrame({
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
                  toolCalls: [{ id: 't1', name: 'ping', argumentsJson: '{}' }],
                },
              },
              { type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_RUNNING' },
            ],
          },
        },
      },
    });
    const callP = coordinatorB.handleToolCall('ping', {}, new AbortController().signal);
    await p1;

    const p2 = collectEvents(
      coordinatorB.resumeWithToolResults(
        new Map([['t1', { content: [{ type: 'text', text: 'pong' }] }]]),
      ),
    );
    await callP;
    stubPostEmpty.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });

    const ev2 = await p2;
    assert.equal(ev2.length, 1);
    assert.equal(ev2[0].type, 'error');
    assert.equal(ev2[0].error.code, 'unavailable');
    assert.equal(ev2[0].error.message, 'provider stopped with: malformed_response');
    assert.equal(ev2[0].error.retryable, true);
  });

  it('classifies context overflow, hard quota, transient 429, 5xx/overload/network, and auth errors with secret redaction', async () => {
    // 1. Context window overflow -> invalid_argument, non-retryable, 'context window exceeded: ...'
    const overflowErr = classifyCascadeError({
      errorCode: 3,
      shortError: 'The input token count (1150000) exceeds the maximum number of tokens allowed (1048576)',
    });
    assert.equal(overflowErr.code, 'invalid_argument');
    assert.equal(overflowErr.retryable, false);
    assert.match(overflowErr.message, /^context window exceeded:/);

    const http413Err = classifyCascadeError({
      errorCode: 413,
      message: 'request_too_large',
    });
    assert.equal(http413Err.code, 'invalid_argument');
    assert.equal(http413Err.retryable, false);
    assert.match(http413Err.message, /^context window exceeded:/);

    // "Too many tokens per minute" is throttling, NOT context overflow!
    const tpmThrottle = classifyCascadeError({
      errorCode: 'RESOURCE_EXHAUSTED',
      shortError: 'Too many tokens per minute; retry after 4s',
    });
    assert.equal(tpmThrottle.code, 'resource_exhausted');
    assert.equal(tpmThrottle.retryable, true);
    assert.match(tpmThrottle.message, /^429 rate limit exceeded:/);

    // 2. Hard quota / billing / plan exhaustion -> resource_exhausted, non-retryable, 'quota exceeded: ...'
    const hardQuota = classifyCascadeError({
      errorCode: 8,
      userErrorMessage: 'Monthly Google AI Ultra allowance reached for ya29.secret_tok_abc=',
    });
    assert.equal(hardQuota.code, 'resource_exhausted');
    assert.equal(hardQuota.retryable, false);
    assert.match(hardQuota.message, /^quota exceeded:/);
    assert.equal(hardQuota.message.includes('ya29.secret_tok_abc='), false);
    assert.equal(hardQuota.message.includes('[REDACTED]'), true);

    const multiHourQuota = classifyCascadeError({
      errorCode: 'RESOURCE_EXHAUSTED',
      shortError: 'Model quota limit reached; resets in 4 hours',
    });
    assert.equal(multiHourQuota.code, 'resource_exhausted');
    assert.equal(multiHourQuota.retryable, false);
    assert.match(multiHourQuota.message, /^quota exceeded:/);

    // HTTP 403 / gRPC 7 (PERMISSION_DENIED) plan & allowance errors must classify as hard quota, NOT unauthenticated
    const plan403StepErr = classifyCascadeError({
      errorCode: 7,
      httpStatus: 403,
      userErrorMessage: 'Model is not available on the Google AI Ultra plan',
    });
    assert.equal(plan403StepErr.code, 'resource_exhausted');
    assert.equal(plan403StepErr.httpStatus, 403);
    assert.equal(plan403StepErr.retryable, false);
    assert.match(plan403StepErr.message, /^quota exceeded:/);

    const allowance403ConnectErr = classifyCascadeError(
      new LgsvrError('unauthenticated', 'Monthly Google AI Ultra allowance reached', {
        httpStatus: 403,
      }),
    );
    assert.equal(allowance403ConnectErr.code, 'resource_exhausted');
    assert.equal(allowance403ConnectErr.httpStatus, 403);
    assert.equal(allowance403ConnectErr.retryable, false);
    assert.match(allowance403ConnectErr.message, /^quota exceeded:/);

    // 3. Transient 429 / HTTP 403 per-minute burst rate limit -> resource_exhausted, retryable, '429 rate limit exceeded: ...'
    const burstRateLimit = classifyCascadeError({
      errorCode: 429,
      fullError: 'Quota exceeded for quota metric Requests per minute',
      shortError: 'Too many requests',
    });
    assert.equal(burstRateLimit.code, 'resource_exhausted');
    assert.equal(burstRateLimit.retryable, true);
    assert.match(burstRateLimit.message, /^429 rate limit exceeded:/);

    const grpc7PerMinuteBurst = classifyCascadeError({
      errorCode: 7,
      httpStatus: 403,
      userErrorMessage: "Quota exceeded for quota metric 'Requests per minute'",
    });
    assert.equal(grpc7PerMinuteBurst.code, 'resource_exhausted');
    assert.equal(grpc7PerMinuteBurst.retryable, true);
    assert.match(grpc7PerMinuteBurst.message, /^429 rate limit exceeded:/);

    const http403UserRateLimit = classifyCascadeError(
      new LgsvrError(
        'unauthenticated',
        'Connect RPC failed (HTTP 403): userRateLimitExceeded; retry after 5s',
        { httpStatus: 403 },
      ),
    );
    assert.equal(http403UserRateLimit.code, 'resource_exhausted');
    assert.equal(http403UserRateLimit.retryable, true);
    assert.match(http403UserRateLimit.message, /^429 rate limit exceeded:/);

    // 4. Transient 5xx / overload / network -> unavailable, retryable, '503 service unavailable: ...'
    const overloadErr = classifyCascadeError({
      errorCode: 14,
      userErrorMessage: 'The model is at capacity, please try again shortly.',
    });
    assert.equal(overloadErr.code, 'unavailable');
    assert.equal(overloadErr.retryable, true);
    assert.match(overloadErr.message, /^503 service unavailable:/);

    const transportDrop = classifyCascadeError(
      new LgsvrError('unavailable', 'Connect stream StreamAgentStateUpdates read error: read ECONNRESET'),
    );
    assert.equal(transportDrop.code, 'unavailable');
    assert.equal(transportDrop.retryable, true);
    assert.match(transportDrop.message, /^503 service unavailable:/);

    // 5. Auth / permission (401 / 403 / gRPC 16 / 7) -> unauthenticated, non-retryable (even when wrapped in "upstream request failed")
    const authErr = classifyCascadeError({
      errorCode: 16,
      userErrorMessage: 'Invalid credentials: Bearer secret_mcp_bearer_xyz',
    });
    assert.equal(authErr.code, 'unauthenticated');
    assert.equal(authErr.retryable, false);
    assert.equal(authErr.message.includes('secret_mcp_bearer_xyz'), false);

    const upstreamWrapped401 = classifyCascadeError({
      httpStatus: 401,
      message: 'upstream request failed: 401 Unauthorized',
    });
    assert.equal(upstreamWrapped401.code, 'unauthenticated');
    assert.equal(upstreamWrapped401.httpStatus, 401);
    assert.equal(upstreamWrapped401.retryable, false);

    // End-to-end CORTEX_STEP_TYPE_ERROR_MESSAGE handling inside TurnCoordinator
    const stub = createStubClient();
    const coordinator = new TurnCoordinator({
      client: stub.client,
      cascadeId: 'cascade-err-step',
      baselineStepCount: 0,
    });
    const p = collectEvents(
      coordinator.start({
        items: [{ text: 'Trigger overflow step' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
      }),
    );
    await stub.streamStarted;
    await new Promise((r) => setTimeout(r, 10));

    stub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [1],
            steps: [
              {
                type: 'CORTEX_STEP_TYPE_ERROR_MESSAGE',
                errorMessage: {
                  error: {
                    errorCode: 'INVALID_ARGUMENT',
                    fullError: 'prompt is too long: 1090000 tokens > 1048576 maximum',
                    shortError: 'Bad request',
                  },
                },
              },
            ],
          },
        },
      },
    });

    const ev = await p;
    assert.equal(ev.length, 1);
    assert.equal(ev[0].type, 'error');
    assert.equal(ev[0].error.code, 'invalid_argument');
    assert.equal(ev[0].error.retryable, false);
    assert.match(ev[0].error.message, /^context window exceeded:/);

    // language_server.exe user-facing network/capacity messages & Go transport errors
    for (const transientInput of [
      {
        errorCode: 'UNKNOWN',
        userErrorMessage: 'There was a network issue connecting to the server, please try again.',
      },
      {
        errorCode: 'UNKNOWN',
        userErrorMessage:
          'Our servers are experiencing high traffic right now, please try again in a minute.',
      },
      {
        errorCode: 'UNKNOWN',
        shortError: 'upstream rejected with ERROR_REASON_MODEL_CAPACITY_EXHAUSTED',
      },
      {
        errorCode: 'UNKNOWN',
        shortError: 'upstream rejected with PREFILL_QUEUE_OVERLOADED',
      },
      {
        errorCode: 'UNKNOWN',
        shortError: 'network_error during RPC send',
      },
      {
        errorCode: 'UNKNOWN',
        shortError: 'connection aborted by peer',
      },
      {
        errorCode: 'UNKNOWN',
        shortError: 'connection dropped by peer',
      },
      {
        errorCode: 'UNKNOWN',
        shortError: 'http2: server sent GOAWAY',
      },
      {
        errorCode: 'UNKNOWN',
        shortError: 'http2: response body closed',
      },
      {
        errorCode: 'UNKNOWN',
        shortError: 'Client received GoAway with error code ENHANCE_YOUR_CALM',
      },
      {
        errorCode: 'UNKNOWN',
        shortError: 'stream error: stream ID 11; INTERNAL_ERROR',
      },
      {
        errorCode: 'UNKNOWN',
        shortError: 'remote error: tls: handshake failure',
      },
      {
        errorCode: 'UNKNOWN',
        shortError: 'write unix /tmp/sock: broken pipe',
      },
      {
        errorCode: 'UNKNOWN',
        shortError: 'lookup daily-cloudcode-pa.googleapis.com: no such host',
      },
      {
        errorCode: 'UNKNOWN',
        shortError: 'An existing connection was forcibly closed by the remote host.',
      },
      {
        errorCode: 'UNKNOWN',
        shortError: 'dial tcp6 [2607:f8b0::1]:443: i/o error',
      },
      {
        errorCode: 'UNKNOWN',
        shortError: 'read tcp4 10.0.0.2:54321->142.250.1.1:443: i/o error',
      },
      {
        errorCode: 'UNKNOWN',
        shortError: 'write tcp 10.0.0.2:54321->142.250.1.1:443: i/o error',
      },
      {
        errorCode: 'UNKNOWN',
        shortError: 'wsarecv: socket error 10054',
      },
      {
        errorCode: 'UNKNOWN',
        shortError: 'wsasend: socket error 10054',
      },
    ]) {
      const err = classifyCascadeError(transientInput);
      const label = transientInput.userErrorMessage ?? transientInput.shortError;
      assert.equal(err.code, 'unavailable', label);
      assert.equal(err.retryable, true, label);
      assert.match(err.message, /^503 service unavailable:/, label);
    }

    // Explicit auth signals (HTTP 401, Connect EndStream unauthenticated fallback) override malformed/unavailable text regexes
    for (const authOverrideCase of [
      {
        label: 'HTTP 401 over network issue text',
        input: {
          httpStatus: 401,
          userErrorMessage: 'There was a network issue connecting to the server, please try again.',
        },
      },
      {
        label: 'EndStream unauthenticated fallback over network issue text',
        input: new LgsvrError(
          'unauthenticated',
          'Connect stream StreamAgentStateUpdates error: There was a network issue connecting to the server, please try again.',
          { retryable: false },
        ),
      },
      {
        label: 'EndStream unauthenticated fallback over empty model output text',
        input: new LgsvrError(
          'unauthenticated',
          'Connect stream StreamAgentStateUpdates error: model output must contain either output text or tool calls, these cannot both be empty, please try again',
          { retryable: false },
        ),
      },
    ]) {
      const authErr = classifyCascadeError(authOverrideCase.input);
      assert.equal(authErr.code, 'unauthenticated', authOverrideCase.label);
      assert.equal(authErr.retryable, false, authOverrideCase.label);
    }

    // Explicit permanent client codes (HTTP 400/404/412, gRPC 3/5/9/11, symbolic/fallback codes) override malformed/unavailable text regexes
    for (const permanentClientCase of [
      {
        label: 'HTTP 400',
        input: {
          httpStatus: 400,
          shortError: 'invalid field: network_error',
        },
        expectedCode: 'invalid_argument',
      },
      {
        label: 'gRPC 3',
        input: {
          errorCode: 3,
          shortError: 'invalid field: network_error',
        },
        expectedCode: 'invalid_argument',
      },
      {
        label: 'gRPC 11',
        input: {
          errorCode: 11,
          shortError: 'value out of range: broken pipe',
        },
        expectedCode: 'invalid_argument',
      },
      {
        label: 'INVALID_ARGUMENT over empty model output text',
        input: {
          errorCode: 'INVALID_ARGUMENT',
          shortError:
            'model output must contain either output text or tool calls, these cannot both be empty, please try again',
        },
        expectedCode: 'invalid_argument',
      },
      {
        label: 'OUT_OF_RANGE',
        input: {
          errorCode: 'OUT_OF_RANGE',
          shortError: 'index out of range: no such host',
        },
        expectedCode: 'invalid_argument',
      },
      {
        label: 'HTTP 404',
        input: {
          httpStatus: 404,
          shortError: 'route lookup failed: dial tcp 127.0.0.1:443',
        },
        expectedCode: 'failed_precondition',
      },
      {
        label: 'gRPC 5',
        input: {
          errorCode: 5,
          shortError: 'entity missing: dial tcp 127.0.0.1:443',
        },
        expectedCode: 'failed_precondition',
      },
      {
        label: 'gRPC 9',
        input: {
          errorCode: 9,
          shortError: 'state mismatch: http2: server sent GOAWAY',
        },
        expectedCode: 'failed_precondition',
      },
      {
        label: 'NOT_FOUND',
        input: {
          errorCode: 'NOT_FOUND',
          shortError: 'missing resource: broken pipe',
        },
        expectedCode: 'failed_precondition',
      },
      {
        label: 'FAILED_PRECONDITION',
        input: {
          errorCode: 'FAILED_PRECONDITION',
          shortError: 'precondition failed: connection aborted by peer',
        },
        expectedCode: 'failed_precondition',
      },
      {
        label: 'HTTP 412',
        input: {
          httpStatus: 412,
          shortError: 'precondition failed: tls: handshake failure',
        },
        expectedCode: 'failed_precondition',
      },
      {
        label: 'EndStream invalid_argument fallback',
        input: new LgsvrError(
          'invalid_argument',
          'Connect EndStream invalid_argument: field mentions network_error',
          { retryable: false },
        ),
        expectedCode: 'invalid_argument',
      },
      {
        label: 'EndStream failed_precondition fallback',
        input: new LgsvrError(
          'failed_precondition',
          'Connect EndStream failed_precondition: dial tcp 127.0.0.1:443',
          { retryable: false },
        ),
        expectedCode: 'failed_precondition',
      },
    ]) {
      const permanentErr = classifyCascadeError(permanentClientCase.input);
      assert.equal(permanentErr.code, permanentClientCase.expectedCode, permanentClientCase.label);
      assert.equal(permanentErr.retryable, false, permanentClientCase.label);
    }

    const modelAccessErr = classifyCascadeError({
      errorCode: 'UNKNOWN',
      userErrorMessage:
        'The requested model was not found, or your project does not have access to it.',
    });
    assert.equal(modelAccessErr.code, 'unknown');
    assert.equal(modelAccessErr.retryable, false);
  });

  it('unmasks generic Agent execution terminated placeholder, classifies OneHarness malformed/discarded output as retryable malformed_response, and catches unstreamed ERROR_MESSAGE in #settleIdle', async () => {
    // 1. Exact OneHarness malformed function call payload: generic userErrorMessage + malformed function call shortError
    const malformedCallErr = classifyCascadeError({
      errorCode: 'UNKNOWN',
      userErrorMessage: 'Agent execution terminated due to error.',
      shortError:
        'agent executor error: generating and executing: A response attempt was discarded because it contained an improperly formatted function call: Malformed function call: call:default_api:team{action: wait ,ms=240000}\nOutput retries exhausted after 0 attempts',
    });
    assert.equal(malformedCallErr.code, 'unavailable');
    assert.equal(malformedCallErr.retryable, true);
    assert.match(malformedCallErr.message, /^provider stopped with: malformed_response:/);
    assert.equal(malformedCallErr.message.includes('Malformed function call'), true);
    assert.notEqual(malformedCallErr.message, 'Agent execution terminated due to error.');

    // 2. Other transient OneHarness core.resolveModelOutput discarded reasons
    for (const shortError of [
      'A response attempt was discarded due to a generation error',
      'A response attempt was discarded due to an unspecified provider stop reason',
    ]) {
      const err = classifyCascadeError({
        userErrorMessage: 'Agent execution terminated due to error.',
        shortError,
      });
      assert.equal(err.code, 'unavailable');
      assert.equal(err.retryable, true);
      assert.match(err.message, /^provider stopped with: malformed_response:/);
      assert.equal(err.message.includes(shortError), true);
    }

    // 3. Non-retryable generic userErrorMessage + content safety filter block & fullError stack-trace trimming
    const safetyErr = classifyCascadeError({
      userErrorMessage: 'Agent execution terminated due to error.',
      shortError: 'A response attempt was blocked by content safety filters',
    });
    assert.equal(safetyErr.code, 'internal');
    assert.equal(safetyErr.retryable, false);
    assert.equal(safetyErr.message, 'A response attempt was blocked by content safety filters');

    const stackTrimmedErr = classifyCascadeError({
      userErrorMessage: 'Agent execution terminated due to error.',
      fullError:
        'A response attempt exceeded output token limit\n(1) attached stack trace\n  -- stack trace:\n  | core.resolveModelOutput\n  | main.go:123',
    });
    assert.equal(stackTrimmedErr.code, 'internal');
    assert.equal(stackTrimmedErr.retryable, false);
    assert.equal(stackTrimmedErr.message, 'A response attempt exceeded output token limit');
    assert.equal(stackTrimmedErr.message.includes('attached stack trace'), false);

    // 4. Idempotency & secret redaction of classifyCascadeError on already-classified malformed_response LgsvrError
    const preClassified = new LgsvrError(
      'unavailable',
      'provider stopped with: malformed_response: Malformed function call detail Bearer secret_tok_123',
      { retryable: true, httpStatus: 502 },
    );
    const reclassified = classifyCascadeError(preClassified);
    assert.equal(reclassified.code, 'unavailable');
    assert.equal(reclassified.retryable, true);
    assert.equal(reclassified.httpStatus, 502);
    assert.equal(reclassified.message.includes('secret_tok_123'), false);
    assert.equal(
      reclassified.message,
      'provider stopped with: malformed_response: Malformed function call detail Bearer [REDACTED]',
    );

    // 4b. Echoed malformed function call payload regression: untrusted arguments containing
    // unauthenticated / context window / billing / quota exceeded cannot hijack classification
    const echoedPayloadErr = classifyCascadeError({
      errorCode: 'UNKNOWN',
      userErrorMessage: 'Agent execution terminated due to error.',
      shortError:
        'agent executor error: generating and executing: A response attempt was discarded because it contained an improperly formatted function call: Malformed function call: call:default_api:edit{oldText: "... unauthenticated ... context window ... billing ... quota exceeded ..."}\nOutput retries exhausted after 0 attempts',
    });
    assert.equal(echoedPayloadErr.code, 'unavailable');
    assert.equal(echoedPayloadErr.retryable, true);
    assert.match(echoedPayloadErr.message, /^provider stopped with: malformed_response:/);
    assert.doesNotMatch(echoedPayloadErr.message, /^context window exceeded:/);
    assert.doesNotMatch(echoedPayloadErr.message, /^quota exceeded:/);

    // 4b-1. Multiline echoed Malformed function call containing Output retries exhausted + context window exceeded
    const multilineRetryTailErr = classifyCascadeError({
      errorCode: 'UNKNOWN',
      userErrorMessage: 'Agent execution terminated due to error.',
      shortError:
        'agent executor error: generating and executing: A response attempt was discarded because it contained an improperly formatted function call: Malformed function call: call:default_api:edit{oldText: "a"}\nOutput retries exhausted after 0 attempts\ncontext window exceeded',
    });
    assert.equal(multilineRetryTailErr.code, 'unavailable');
    assert.equal(multilineRetryTailErr.retryable, true);
    assert.match(multilineRetryTailErr.message, /^provider stopped with: malformed_response:/);
    assert.doesNotMatch(multilineRetryTailErr.message, /^context window exceeded:/);

    // 4b-2. Multiline echoed Malformed function call containing attached stack trace + unauthenticated
    const multilineStackTailErr = classifyCascadeError({
      errorCode: 'UNKNOWN',
      userErrorMessage: 'Agent execution terminated due to error.',
      shortError:
        'agent executor error: generating and executing: A response attempt was discarded because it contained an improperly formatted function call: Malformed function call: call:default_api:edit{oldText: "a"}\n(1) attached stack trace\nunauthenticated',
    });
    assert.equal(multilineStackTailErr.code, 'unavailable');
    assert.equal(multilineStackTailErr.retryable, true);
    assert.match(multilineStackTailErr.message, /^provider stopped with: malformed_response:/);

    // 4b-3. fullError Go stack trace path containing core/context_window.go:42 after attached stack trace
    const stackContextPathErr = classifyCascadeError({
      userErrorMessage: 'Agent execution terminated due to error.',
      fullError:
        'A response attempt exceeded output token limit\n(1) attached stack trace\n  -- stack trace:\n  | core/context_window.go:42',
    });
    assert.equal(stackContextPathErr.code, 'internal');
    assert.equal(stackContextPathErr.retryable, false);
    assert.equal(stackContextPathErr.message, 'A response attempt exceeded output token limit');
    assert.doesNotMatch(stackContextPathErr.message, /context window exceeded/i);
    assert.equal(stackContextPathErr.message.includes('attached stack trace'), false);

    // 4b-3b. Multi-decorator cockroachdb/errors stack trace: Wraps: (2) attached stack trace
    const wrappedStackContextPathErr = classifyCascadeError({
      userErrorMessage: 'Agent execution terminated due to error.',
      fullError:
        'A response attempt exceeded output token limit\nWraps: (2) attached stack trace\n  -- stack trace:\n  | core/context_window.go:42',
    });
    assert.equal(wrappedStackContextPathErr.code, 'internal');
    assert.equal(wrappedStackContextPathErr.retryable, false);
    assert.equal(wrappedStackContextPathErr.message, 'A response attempt exceeded output token limit');
    assert.doesNotMatch(wrappedStackContextPathErr.message, /context window exceeded/i);
    assert.equal(wrappedStackContextPathErr.message.includes('attached stack trace'), false);

    // 4b-4. improperly formatted function call without repeated Malformed function call label
    const improperlyFormattedNoRepeatErr = classifyCascadeError({
      errorCode: 'UNKNOWN',
      userErrorMessage: 'Agent execution terminated due to error.',
      shortError:
        'improperly formatted function call: call:edit{oldText: "context window exceeded"}',
    });
    assert.equal(improperlyFormattedNoRepeatErr.code, 'unavailable');
    assert.equal(improperlyFormattedNoRepeatErr.retryable, true);
    assert.match(improperlyFormattedNoRepeatErr.message, /^provider stopped with: malformed_response:/);
    assert.doesNotMatch(improperlyFormattedNoRepeatErr.message, /^context window exceeded:/);

    // 4b-5. Echoed malformed function call after snake_case FINISH_REASON_MALFORMED_FUNCTION_CALL:
    const snakeCaseEchoedErr = classifyCascadeError({
      errorCode: 'UNKNOWN',
      userErrorMessage: 'Agent execution terminated due to error.',
      shortError:
        'provider stopped with FINISH_REASON_MALFORMED_FUNCTION_CALL: call:default_api:edit{oldText: "context window exceeded"}',
    });
    assert.equal(snakeCaseEchoedErr.code, 'unavailable');
    assert.equal(snakeCaseEchoedErr.retryable, true);
    assert.match(snakeCaseEchoedErr.message, /^provider stopped with: malformed_response:/);
    assert.doesNotMatch(snakeCaseEchoedErr.message, /^context window exceeded:/);

    // 4c. Snake_case prefixed proto enum tokens match TRANSIENT_MALFORMED_RESPONSE_RE
    for (const enumToken of [
      'FINISH_REASON_MALFORMED_FUNCTION_CALL',
      'STOP_REASON_MALFORMED_FUNCTION_CALL',
    ]) {
      const enumErr = classifyCascadeError({
        userErrorMessage: 'Agent execution terminated due to error.',
        shortError: `provider stopped with ${enumToken}`,
      });
      assert.equal(enumErr.code, 'unavailable', enumToken);
      assert.equal(enumErr.retryable, true, enumToken);
      assert.match(enumErr.message, /^provider stopped with: malformed_response:/, enumToken);
    }

    // 4d. !hasExplicitAuthSignal guard: explicit 401 / UNAUTHENTICATED overrides malformed wording
    for (const authInput of [
      {
        httpStatus: 401,
        shortError:
          'A response attempt was discarded because it contained an improperly formatted function call: Malformed function call',
      },
      {
        errorCode: 'UNAUTHENTICATED',
        shortError:
          'provider stopped with FINISH_REASON_MALFORMED_FUNCTION_CALL',
      },
    ]) {
      const authErr = classifyCascadeError(authInput);
      assert.equal(authErr.code, 'unauthenticated');
      assert.equal(authErr.retryable, false);
    }

    // 4e. Empty model output guidance from language_server.exe -> retryable malformed_response
    const emptyModelOutErr = classifyCascadeError({
      errorCode: 'UNKNOWN',
      userErrorMessage: 'Agent execution terminated due to error.',
      shortError:
        'model output must contain either output text or tool calls, these cannot both be empty, please try again',
    });
    assert.equal(emptyModelOutErr.code, 'unavailable');
    assert.equal(emptyModelOutErr.retryable, true);
    assert.match(emptyModelOutErr.message, /^provider stopped with: malformed_response:/);

    // 5a. TurnCoordinator end-to-end: streamed CORTEX_STEP_TYPE_ERROR_MESSAGE with malformed function call
    const streamedStub = createStubClient();
    const streamedCoordinator = new TurnCoordinator({
      client: streamedStub.client,
      cascadeId: 'cascade-streamed-malformed',
      baselineStepCount: 0,
    });
    const streamedPromise = collectEvents(
      streamedCoordinator.start({
        items: [{ text: 'Trigger malformed function call' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
      }),
    );
    await streamedStub.streamStarted;
    await new Promise((r) => setTimeout(r, 10));
    streamedStub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [1],
            steps: [
              {
                type: 'CORTEX_STEP_TYPE_ERROR_MESSAGE',
                errorMessage: {
                  error: {
                    userErrorMessage: 'Agent execution terminated due to error.',
                    shortError:
                      'A response attempt was discarded because it contained an improperly formatted function call: Malformed function call',
                  },
                },
              },
            ],
          },
        },
      },
    });
    const streamedEvents = await streamedPromise;
    assert.equal(streamedEvents.length, 1);
    assert.equal(streamedEvents[0].type, 'error');
    assert.equal(streamedEvents[0].error.code, 'unavailable');
    assert.equal(streamedEvents[0].error.retryable, true);
    assert.match(streamedEvents[0].error.message, /^provider stopped with: malformed_response:/);

    // 5b. TurnCoordinator end-to-end: unstreamed CORTEX_STEP_TYPE_ERROR_MESSAGE discovered only via GetCascadeTrajectorySteps in #settleIdle
    const unstreamedSteps = [
      {
        type: 'CORTEX_STEP_TYPE_USER_INPUT',
        status: 'CORTEX_STEP_STATUS_DONE',
      },
      {
        type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
        status: 'CORTEX_STEP_STATUS_DONE',
        plannerResponse: { response: 'Partial thought before unstreamed error' },
      },
      {
        type: 'CORTEX_STEP_TYPE_ERROR_MESSAGE',
        status: 'CORTEX_STEP_STATUS_ERROR',
        errorMessage: {
          error: {
            userErrorMessage: 'Agent execution terminated due to error.',
            shortError:
              'agent executor error: generating and executing: A response attempt was discarded because it contained an improperly formatted function call: Malformed function call',
          },
        },
      },
    ];
    const runUnstreamedIdleTurn = async ({
      cascadeId,
      steps,
      getCascadeTrajectoryGeneratorMetadata,
      allowEmptyOutput,
    }) => {
      const stub = createStubClient({
        steps,
        ...(getCascadeTrajectoryGeneratorMetadata
          ? { getCascadeTrajectoryGeneratorMetadata }
          : {}),
      });
      const coordinator = new TurnCoordinator({
        client: stub.client,
        cascadeId,
        baselineStepCount: 0,
        baselineMetaCount: 0,
        ...(allowEmptyOutput !== undefined ? { allowEmptyOutput } : {}),
      });
      const eventsPromise = collectEvents(
        coordinator.start({
          items: [{ text: `Trigger ${cascadeId}` }],
          modelEnum: 'MODEL_PLACEHOLDER_M18',
        }),
      );
      await stub.streamStarted;
      await new Promise((r) => setTimeout(r, 10));
      // Stream delivers only RUNNING -> IDLE without ever pushing the ERROR_MESSAGE step
      stub.pushFrame({
        update: {
          status: 'CASCADE_RUN_STATUS_RUNNING',
          mainTrajectoryUpdate: {
            stepsUpdate: {
              indices: [0],
              steps: [steps[0]],
            },
          },
        },
      });
      stub.pushFrame({
        update: {
          status: 'CASCADE_RUN_STATUS_IDLE',
        },
      });
      return eventsPromise;
    };

    const unstreamedEvents = await runUnstreamedIdleTurn({
      cascadeId: 'cascade-unstreamed-err',
      steps: unstreamedSteps,
    });
    assert.equal(unstreamedEvents.some((e) => e.type === 'done'), false);
    assert.equal(unstreamedEvents.some((e) => e.type === 'text_delta'), false);
    const errEv = unstreamedEvents.find((e) => e.type === 'error');
    assert.ok(errEv, 'Expected error event from unstreamed ERROR_MESSAGE step');
    assert.equal(errEv.error.code, 'unavailable');
    assert.equal(errEv.error.retryable, true);
    assert.match(errEv.error.message, /^provider stopped with: malformed_response:/);
    assert.equal(errEv.error.message.includes('Malformed function call'), true);

    // 5c. detectSilentContextTruncation takes precedence over unstreamed ERROR_MESSAGE (protocol_error)
    const truncPrecedenceEvents = await runUnstreamedIdleTurn({
      cascadeId: 'cascade-unstreamed-trunc-precedence',
      steps: unstreamedSteps,
      async getCascadeTrajectoryGeneratorMetadata() {
        return {
          generatorMetadata: [
            {
              chatModel: {
                chatStartMetadata: {
                  startStepIndex: 1,
                  stepsCoveredByCheckpoint: [0],
                },
              },
            },
          ],
        };
      },
    });
    assert.equal(truncPrecedenceEvents.some((e) => e.type === 'done'), false);
    assert.equal(
      truncPrecedenceEvents.some((e) => e.type === 'error' && isSilentContextTruncationError(e.error)),
      true,
    );

    // 5d. Unstreamed ERROR_MESSAGE still fails closed when allowEmptyOutput: true
    const allowEmptyErrEvents = await runUnstreamedIdleTurn({
      cascadeId: 'cascade-unstreamed-allow-empty',
      steps: unstreamedSteps,
      allowEmptyOutput: true,
    });
    assert.equal(allowEmptyErrEvents.some((e) => e.type === 'done'), false);
    const allowEmptyErr = allowEmptyErrEvents.find((e) => e.type === 'error');
    assert.ok(allowEmptyErr);
    assert.equal(allowEmptyErr.error.code, 'unavailable');
    assert.equal(allowEmptyErr.error.retryable, true);
    assert.match(allowEmptyErr.error.message, /^provider stopped with: malformed_response:/);
  });

  it('cancel() and cancel({ skipRpc: true }) clean up parked calls & streams deterministically', async () => {
    // Subcase A: cancel({ skipRpc: true }) performs local cleanup with ZERO network RPCs
    const stubSkip = createStubClient();
    const coordinatorSkip = new TurnCoordinator({
      client: stubSkip.client,
      cascadeId: 'cascade-cancel-skip',
      baselineStepCount: 0,
    });

    const runSkip = collectEvents(
      coordinatorSkip.start({
        items: [{ text: 'Dead server cancel' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
      }),
    );
    await stubSkip.streamStarted;
    await new Promise((r) => setTimeout(r, 10));

    const parkedSkip = coordinatorSkip
      .handleToolCall('tool_x', {}, new AbortController().signal)
      .catch((err) => err);
    assert.equal(coordinatorSkip.parkedCallCount, 1);

    await coordinatorSkip.cancel({ skipRpc: true });
    assert.equal(coordinatorSkip.parkedCallCount, 0);
    assert.equal(stubSkip.cancelCalls.length, 0, 'skipRpc: true must not call cancelCascadeInvocation');
    const skipErr = await parkedSkip;
    assert.ok(skipErr instanceof LgsvrError && skipErr.code === 'canceled');
    const skipEvents = await runSkip;
    assert.equal(skipEvents.at(-1)?.type, 'error');
    assert.equal(skipEvents.at(-1)?.error.code, 'canceled');

    // Subcase B: cancel() with hanging cancelCascadeInvocation resolves within cancelTimeoutMs
    let cancelRpcCalled = false;
    const stubHang = createStubClient({
      cancelCascadeInvocation() {
        cancelRpcCalled = true;
        return new Promise(() => {});
      },
    });

    const coordinatorHang = new TurnCoordinator({
      client: stubHang.client,
      cascadeId: 'cascade-cancel-hang',
      baselineStepCount: 0,
      cancelTimeoutMs: 50,
    });

    const runHang = collectEvents(
      coordinatorHang.start({
        items: [{ text: 'Cancel me' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
      }),
    );
    await stubHang.streamStarted;
    await new Promise((r) => setTimeout(r, 10));

    const parkedHang = coordinatorHang
      .handleToolCall('slow_tool', { x: 1 }, new AbortController().signal)
      .catch((err) => err);

    const t0 = Date.now();
    const cancelPromise = coordinatorHang.cancel();
    assert.equal(coordinatorHang.parkedCallCount, 0);
    assert.equal(stubHang.isStreamAborted, true);

    const rejectedErr = await parkedHang;
    assert.ok(rejectedErr instanceof LgsvrError && rejectedErr.code === 'canceled');

    await cancelPromise;
    assert.equal(cancelRpcCalled, true);
    assert.ok(Date.now() - t0 < 1_000);
    const eventsHang = await runHang;
    assert.equal(eventsHang.at(-1)?.error.code, 'canceled');

    // Subcase C: cancel({ skipRpc: true }) aborts an already in-flight hanging cancel() immediately
    const stubAbortInFlight = createStubClient({
      cancelCascadeInvocation(_req, opts) {
        return new Promise((_resolve, reject) => {
          opts?.signal?.addEventListener('abort', () => {
            reject(new LgsvrError('canceled', 'aborted'));
          });
        });
      },
    });
    const coordAbortInFlight = new TurnCoordinator({
      client: stubAbortInFlight.client,
      cascadeId: 'cascade-cancel-abort-inflight',
      baselineStepCount: 0,
      cancelTimeoutMs: 5_000,
    });
    const runInFlight = collectEvents(
      coordAbortInFlight.start({
        items: [{ text: 'In-flight cancel' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
      }),
    );
    await stubAbortInFlight.streamStarted;
    await new Promise((r) => setTimeout(r, 10));

    const t1 = Date.now();
    const slowCancel = coordAbortInFlight.cancel();
    await coordAbortInFlight.cancel({ skipRpc: true });
    await slowCancel;
    assert.ok(Date.now() - t1 < 1_000, 'skipRpc follow-up must abort hanging cancel RPC immediately');
    await runInFlight;
  });

  it('preserves out-of-order correlation, stagger batch guard, cross-connection abort-before-IDLE race, and canonical JSON', async () => {
    assert.equal(
      stableCanonicalJson({ b: 1, a: { z: true, y: [2, { d: 4, c: 3 }] } }),
      '{"a":{"y":[2,{"c":3,"d":4}],"z":true},"b":1}',
    );
    assert.deepEqual(computeTurnUsage([]), {
      input: 0,
      output: 0,
      cacheRead: 0,
      cacheWrite: 0,
      totalTokens: 0,
    });

    // Out-of-order handleToolCall before PLANNER_RESPONSE DONE + stagger guard
    const stub = createStubClient({
      steps: [
        { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
        { type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE' },
        { type: 'CORTEX_STEP_TYPE_MCP_TOOL' },
        { type: 'CORTEX_STEP_TYPE_MCP_TOOL' },
        {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_DONE',
          plannerResponse: { response: 'Finished OOO' },
        },
      ],
    });

    const coordinator = new TurnCoordinator({
      client: stub.client,
      cascadeId: 'cascade-ooo-stagger',
      baselineStepCount: 0,
      microSettleMs: 25,
    });

    const p1 = collectEvents(
      coordinator.start({
        items: [{ text: 'OOO + stagger' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
      }),
    );
    await stub.streamStarted;
    await new Promise((r) => setTimeout(r, 10));

    const call1 = coordinator.handleToolCall('t1', {}, new AbortController().signal);

    // 3 planned tools, 2 RUNNING, 1 PENDING -> arrivedCount (1) < runningMcpCount (2) must wait for t2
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

    await new Promise((r) => setTimeout(r, 50));
    assert.deepEqual(coordinator.parkedCallIds, []);

    const call2 = coordinator.handleToolCall('t2', {}, new AbortController().signal);
    const ev1 = await p1;
    assert.deepEqual(
      ev1[0].toolCalls.map((c) => c.id),
      ['c1', 'c2'],
    );

    // Missing toolCallId check
    await assert.rejects(
      () => collectEvents(coordinator.resumeWithToolResults(new Map())),
      (err) => err instanceof LgsvrError && err.code === 'invalid_argument',
    );

    await coordinator.cancel({ skipRpc: true });
    await Promise.allSettled([call1, call2]);

    // Cross-connection race: IDLE arrives while uncorrelated call is still open, then call aborts -> settles IDLE
    const stubRace = createStubClient({
      steps: [
        { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
        {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_DONE',
          plannerResponse: { response: 'Recovered after abort' },
        },
      ],
      async getCascadeTrajectoryGeneratorMetadata() {
        return {
          generatorMetadata: [{ chatModel: { usage: { inputTokens: 12, outputTokens: 8 } } }],
        };
      },
    });
    const coordRace = new TurnCoordinator({
      client: stubRace.client,
      cascadeId: 'cascade-race',
      baselineStepCount: 0,
    });
    const pRace = collectEvents(
      coordRace.start({
        items: [{ text: 'Race' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
      }),
    );
    await stubRace.streamStarted;
    await new Promise((r) => setTimeout(r, 10));

    stubRace.pushFrame({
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
    const flakyCall = coordRace.handleToolCall('flaky', {}, toolAc.signal).catch((e) => e);
    stubRace.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });
    await new Promise((r) => setTimeout(r, 15));
    assert.equal(stubRace.stepRequests.length, 0, 'must wait for parkedCallCount === 0');

    toolAc.abort(new Error('client disconnected'));
    const flakyErr = await flakyCall;
    assert.ok(flakyErr instanceof LgsvrError && flakyErr.code === 'canceled');

    const raceEvents = await pRace;
    assert.equal(raceEvents[0].delta, 'Recovered after abort');
    assert.equal(raceEvents[1].type, 'done');
  });

  it('fires retryable unavailable stall error + best-effort cancel RPC on inactivity without duplicate canceled event, resets on frames, and clears on settleIdle', async () => {
    // Subcase A: Watchdog resets on incoming stream frames, then fires when silent
    const stubStall = createStubClient();
    const coordStall = new TurnCoordinator({
      client: stubStall.client,
      cascadeId: 'cascade-inactivity-stall',
      baselineStepCount: 0,
      inactivityTimeoutMs: 60,
    });

    const stallPromise = collectEvents(
      coordStall.start({
        items: [{ text: 'Stall test' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
      }),
    );
    await stubStall.streamStarted;
    await new Promise((r) => setTimeout(r, 30));

    // Activity at 30ms resets the 60ms watchdog
    stubStall.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [1],
            steps: [
              {
                type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                status: 'CORTEX_STEP_STATUS_GENERATING',
                plannerResponse: { response: 'Partial' },
              },
            ],
          },
        },
      },
    });

    await new Promise((r) => setTimeout(r, 35));
    // Another delta at 65ms total resets again (would have timed out at 60ms without reset)
    stubStall.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [1],
            steps: [
              {
                type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                status: 'CORTEX_STEP_STATUS_GENERATING',
                plannerResponse: { response: 'Partial more' },
              },
            ],
          },
        },
      },
    });

    // Now go silent -> watchdog fires ~60ms later
    const stallEvents = await stallPromise;
    // Allow microtask for fire-and-forget cancel RPC to register
    await new Promise((r) => setTimeout(r, 15));

    assert.equal(stallEvents.length, 3, 'must emit only 2 deltas + 1 stall error (no duplicate canceled)');
    assert.deepEqual(stallEvents.slice(0, 2), [
      { type: 'text_delta', delta: 'Partial' },
      { type: 'text_delta', delta: ' more' },
    ]);
    assert.equal(stallEvents[2].type, 'error');
    assert.equal(stallEvents[2].error.code, 'unavailable');
    assert.equal(stallEvents[2].error.message, 'Cascade turn stalled due to inactivity');
    assert.equal(stallEvents[2].error.retryable, true);
    assert.equal(stubStall.cancelCalls.length, 1);
    assert.equal(stubStall.cancelCalls[0].req.cascadeId, 'cascade-inactivity-stall');

    // Subcase B: Watchdog is cleared when #settlingIdle begins (slow unary settle > inactivityTimeoutMs still succeeds)
    const stubSlowSettle = createStubClient({
      async getCascadeTrajectorySteps() {
        await new Promise((r) => setTimeout(r, 90));
        return {
          steps: [
            { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
            {
              type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
              status: 'CORTEX_STEP_STATUS_DONE',
              plannerResponse: { response: 'Settled ok' },
            },
          ],
        };
      },
    });
    const coordSlowSettle = new TurnCoordinator({
      client: stubSlowSettle.client,
      cascadeId: 'cascade-settle-clears-watchdog',
      baselineStepCount: 0,
      inactivityTimeoutMs: 40,
    });
    const slowSettlePromise = collectEvents(
      coordSlowSettle.start({
        items: [{ text: 'Slow settle' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
      }),
    );
    await stubSlowSettle.streamStarted;
    await new Promise((r) => setTimeout(r, 10));
    stubSlowSettle.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_RUNNING' } });
    stubSlowSettle.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });

    const slowSettleEvents = await slowSettlePromise;
    assert.equal(slowSettleEvents.at(-1)?.type, 'done');
    assert.equal(stubSlowSettle.cancelCalls.length, 0);

    // Subcase C: inactivityTimeoutMs: 0 disables the watchdog completely
    const stubDisabled = createStubClient({
      steps: [
        { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
        {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_DONE',
          plannerResponse: { response: 'No timeout' },
        },
      ],
    });
    const coordDisabled = new TurnCoordinator({
      client: stubDisabled.client,
      cascadeId: 'cascade-inactivity-disabled',
      baselineStepCount: 0,
      inactivityTimeoutMs: 0,
    });
    const disabledPromise = collectEvents(
      coordDisabled.start({
        items: [{ text: 'Disabled' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
      }),
    );
    await stubDisabled.streamStarted;
    await new Promise((r) => setTimeout(r, 40));
    stubDisabled.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_RUNNING' } });
    stubDisabled.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });
    const disabledEvents = await disabledPromise;
    assert.equal(disabledEvents.at(-1)?.type, 'done');
  });

  it('pauses inactivity watchdog only while #parkedCalls.size > 0, resumes on tool resume, and does not pause on unyielded #arrivedCalls', async () => {
    // Subcase A: Pauses while parked in Pi (> 2x inactivityTimeoutMs), resumes after resumeWithToolResults and fires if silent
    const stubParked = createStubClient();
    const coordParked = new TurnCoordinator({
      client: stubParked.client,
      cascadeId: 'cascade-parked-pause',
      baselineStepCount: 0,
      inactivityTimeoutMs: 50,
    });

    const p1 = collectEvents(
      coordParked.start({
        items: [{ text: 'Run slow Pi tool' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
      }),
    );
    await stubParked.streamStarted;
    await new Promise((r) => setTimeout(r, 10));

    stubParked.pushFrame({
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
                  toolCalls: [{ id: 'park-1', name: 'slow_pi_tool', argumentsJson: '{}' }],
                },
              },
              { type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_RUNNING' },
            ],
          },
        },
      },
    });
    const parkedCallPromise = coordParked.handleToolCall(
      'slow_pi_tool',
      {},
      new AbortController().signal,
    );

    const ev1 = await p1;
    assert.equal(ev1[0]?.type, 'tool_use');
    assert.deepEqual(coordParked.parkedCallIds, ['park-1']);

    // Wait > 2x inactivityTimeoutMs while parked in Pi -> must NOT fire watchdog!
    await new Promise((r) => setTimeout(r, 120));
    assert.equal(stubParked.cancelCalls.length, 0, 'watchdog must stay paused while #parkedCalls.size > 0');
    assert.deepEqual(coordParked.parkedCallIds, ['park-1']);

    // Resume tool results -> #parkedCalls.size returns to 0 -> watchdog resumes and fires on subsequent silence
    const p2 = collectEvents(
      coordParked.resumeWithToolResults(
        new Map([['park-1', { content: [{ type: 'text', text: 'tool done' }] }]]),
      ),
    );
    await parkedCallPromise;

    const ev2 = await p2;
    await new Promise((r) => setTimeout(r, 15));
    assert.equal(ev2.length, 1);
    assert.equal(ev2[0].type, 'error');
    assert.equal(ev2[0].error.code, 'unavailable');
    assert.equal(ev2[0].error.message, 'Cascade turn stalled due to inactivity');
    assert.equal(ev2[0].error.retryable, true);
    assert.equal(stubParked.cancelCalls.length, 1);

    // Subcase B: Uncorrelated call sitting in #arrivedCalls (NOT yet yielded to Pi) must NOT pause watchdog
    const stubArrived = createStubClient();
    const coordArrived = new TurnCoordinator({
      client: stubArrived.client,
      cascadeId: 'cascade-arrived-not-paused',
      baselineStepCount: 0,
      inactivityTimeoutMs: 50,
    });

    const pArrived = collectEvents(
      coordArrived.start({
        items: [{ text: 'Arrived but never yielded' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
      }),
    );
    await stubArrived.streamStarted;
    await new Promise((r) => setTimeout(r, 10));

    // Call arrives in #arrivedCalls before PLANNER_RESPONSE DONE -> parkedCallIds is still []
    const arrivedCallErrPromise = coordArrived
      .handleToolCall('early_tool', {}, new AbortController().signal)
      .catch((err) => err);
    assert.equal(coordArrived.parkedCallCount, 1);
    assert.deepEqual(coordArrived.parkedCallIds, []);

    const arrivedEvents = await pArrived;
    const arrivedCallErr = await arrivedCallErrPromise;
    await new Promise((r) => setTimeout(r, 15));

    assert.equal(arrivedEvents.length, 1);
    assert.equal(arrivedEvents[0].type, 'error');
    assert.equal(arrivedEvents[0].error.code, 'unavailable');
    assert.equal(arrivedEvents[0].error.message, 'Cascade turn stalled due to inactivity');
    assert.equal(arrivedEvents[0].error.retryable, true);
    assert.ok(arrivedCallErr instanceof LgsvrError && arrivedCallErr.code === 'unavailable');
    assert.equal(stubArrived.cancelCalls.length, 1);
  });

  it('cancel() during #settleIdle() aborts in-flight GetCascadeTrajectorySteps and GetCascadeTrajectoryGeneratorMetadata immediately', async () => {
    let stepsSignalAborted = false;
    let metaSignalAborted = false;
    let bothStartedResolve;
    let startedCount = 0;
    const bothStarted = new Promise((resolve) => {
      bothStartedResolve = resolve;
    });

    const stub = createStubClient({
      getCascadeTrajectorySteps(_req, opts) {
        startedCount += 1;
        if (startedCount === 2) bothStartedResolve();
        return new Promise((_resolve, reject) => {
          assert.ok(opts?.signal, 'fetchTrajectoryStepsFrom must receive AbortSignal');
          opts.signal.addEventListener(
            'abort',
            () => {
              stepsSignalAborted = true;
              reject(new LgsvrError('canceled', 'steps aborted'));
            },
            { once: true },
          );
        });
      },
      getCascadeTrajectoryGeneratorMetadata(_req, opts) {
        startedCount += 1;
        if (startedCount === 2) bothStartedResolve();
        return new Promise((_resolve, reject) => {
          assert.ok(opts?.signal, 'getCascadeTrajectoryGeneratorMetadata must receive AbortSignal');
          opts.signal.addEventListener(
            'abort',
            () => {
              metaSignalAborted = true;
              reject(new LgsvrError('canceled', 'meta aborted'));
            },
            { once: true },
          );
        });
      },
    });

    const coordinator = new TurnCoordinator({
      client: stub.client,
      cascadeId: 'cascade-cancel-settle',
      baselineStepCount: 0,
    });

    const runPromise = collectEvents(
      coordinator.start({
        items: [{ text: 'Cancel during settle' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
      }),
    );
    await stub.streamStarted;
    await new Promise((r) => setTimeout(r, 10));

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
                plannerResponse: { response: 'Done text' },
              },
            ],
          },
        },
      },
    });
    stub.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });

    await bothStarted;
    assert.equal(stepsSignalAborted, false);
    assert.equal(metaSignalAborted, false);

    const t0 = Date.now();
    await coordinator.cancel();
    const events = await runPromise;

    assert.ok(Date.now() - t0 < 1_000, 'cancel() during #settleIdle() must abort immediately');
    assert.equal(stepsSignalAborted, true, 'GetCascadeTrajectorySteps signal must be aborted');
    assert.equal(metaSignalAborted, true, 'GetCascadeTrajectoryGeneratorMetadata signal must be aborted');
    assert.equal(events.at(-1)?.type, 'error');
    assert.equal(events.at(-1)?.error.code, 'canceled');
  });

  it('allowEmptyOutput: true settles 0-token turn cleanly with stopReason "stop" and actual watermarks, while default/false still fails with malformed_response', async () => {
    const emptyTurnSteps = [
      { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
      { type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE' },
      { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
      {
        type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
        status: 'CORTEX_STEP_STATUS_DONE',
        plannerResponse: {
          response: '   ',
          stopReason: 'MAX_TOKENS',
        },
      },
    ];
    const metaResponse = {
      generatorMetadata: [
        { chatModel: { usage: { inputTokens: 100, outputTokens: 20 } } },
        { chatModel: { usage: { inputTokens: 250, outputTokens: 0, cacheReadTokens: 120 } } },
      ],
    };

    // Subcase A: allowEmptyOutput: true -> settles cleanly with stopReason: 'stop' and actual counts/usage
    const stubAllowed = createStubClient({
      steps: emptyTurnSteps,
      async getCascadeTrajectoryGeneratorMetadata() {
        return metaResponse;
      },
    });
    const coordAllowed = new TurnCoordinator({
      client: stubAllowed.client,
      cascadeId: 'cascade-allow-empty',
      baselineStepCount: 2,
      baselineMetaCount: 1,
      allowEmptyOutput: true,
    });
    const pAllowed = collectEvents(
      coordAllowed.start({
        items: [{ text: 'Continue' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
      }),
    );
    await stubAllowed.streamStarted;
    await new Promise((r) => setTimeout(r, 10));
    stubAllowed.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_RUNNING' } });
    stubAllowed.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });

    const evAllowed = await pAllowed;
    assert.deepEqual(evAllowed, [
      {
        type: 'text_delta',
        delta: '   ',
      },
      {
        type: 'done',
        stopReason: 'stop',
        finalStepCount: 4,
        finalMetaCount: 2,
        usage: {
          input: 250,
          output: 0,
          cacheRead: 120,
          cacheWrite: 0,
          totalTokens: 370,
        },
      },
    ]);

    // Subcase B: allowEmptyOutput: false (explicit) -> fails with retryable malformed_response
    const stubDisallowed = createStubClient({
      steps: emptyTurnSteps,
      async getCascadeTrajectoryGeneratorMetadata() {
        return metaResponse;
      },
    });
    const coordDisallowed = new TurnCoordinator({
      client: stubDisallowed.client,
      cascadeId: 'cascade-disallow-empty',
      baselineStepCount: 2,
      baselineMetaCount: 1,
      allowEmptyOutput: false,
    });
    const pDisallowed = collectEvents(
      coordDisallowed.start({
        items: [{ text: 'Continue' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
      }),
    );
    await stubDisallowed.streamStarted;
    await new Promise((r) => setTimeout(r, 10));
    stubDisallowed.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_RUNNING' } });
    stubDisallowed.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });

    const evDisallowed = await pDisallowed;
    const errEvent = evDisallowed.at(-1);
    assert.equal(errEvent?.type, 'error');
    assert.equal(errEvent?.error.code, 'unavailable');
    assert.equal(errEvent?.error.message, 'provider stopped with: malformed_response');
    assert.equal(errEvent?.error.retryable, true);
  });

  it('falls back to modifiedResponse when plannerResponse.response is empty string', async () => {
    const steps = [
      {
        type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
        status: 'CORTEX_STEP_STATUS_DONE',
        plannerResponse: {
          response: '',
          modifiedResponse: 'hello',
          stopReason: 'STOP_REASON_STOP_PATTERN',
        },
      },
    ];
    const stub = createStubClient({
      steps,
      async getCascadeTrajectoryGeneratorMetadata() {
        return { generatorMetadata: [] };
      },
    });
    const coord = new TurnCoordinator({
      client: stub.client,
      cascadeId: 'cascade-empty-response-fallback',
      baselineStepCount: 0,
      baselineMetaCount: 0,
    });
    const p = collectEvents(
      coord.start({
        items: [{ text: 'hi' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
      }),
    );
    await stub.streamStarted;
    await new Promise((r) => setTimeout(r, 10));
    stub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: { indices: [0], steps, totalLength: 1 },
        },
      },
    });
    stub.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });

    const events = await p;
    const text = events
      .filter((e) => e.type === 'text_delta')
      .map((e) => e.delta)
      .join('');
    assert.equal(text, 'hello');
    assert.equal(events.at(-1)?.type, 'done');
  });

  it('deduplicates CancelCascadeInvocation when cancel() runs after inactivity timeout', async () => {
    let cancelCalls = 0;
    const stub = createStubClient({
      async cancelCascadeInvocation() {
        cancelCalls += 1;
        await new Promise((r) => setTimeout(r, 20));
        return {};
      },
    });
    const coord = new TurnCoordinator({
      client: stub.client,
      cascadeId: 'cascade-inactivity-dedup',
      baselineStepCount: 0,
      baselineMetaCount: 0,
      inactivityTimeoutMs: 40,
    });

    const p = collectEvents(
      coord.start({
        items: [{ text: 'stall' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
      }),
    );
    await stub.streamStarted;

    const events = await p;
    const errEvent = events.at(-1);
    assert.equal(errEvent?.type, 'error');
    assert.equal(errEvent?.error.code, 'unavailable');

    // Calling cancel() in finally must reuse the in-flight cancel promise, not send a second RPC
    await coord.cancel();
    assert.equal(cancelCalls, 1);
  });

  it('emits per-phase usage on mid-loop tool_use and done across sequential rounds without double-counting and preserves finalMetaCount', async () => {
    let generatorMetadata = [
      {
        chatModel: {
          usage: {
            inputTokens: 1_000,
            outputTokens: 120,
            thinkingOutputTokens: 30,
            cacheReadTokens: 400,
            cacheCreationTokens: 50,
          },
        },
      },
    ];
    const stub = createStubClient({
      steps: [
        { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
        { type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE', status: 'CORTEX_STEP_STATUS_DONE' },
        { type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_DONE' },
        {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_DONE',
          plannerResponse: { response: 'Final answer' },
        },
      ],
      async getCascadeTrajectoryGeneratorMetadata() {
        return { generatorMetadata };
      },
    });

    const coord = new TurnCoordinator({
      client: stub.client,
      cascadeId: 'cascade-seq-usage',
      baselineStepCount: 0,
      baselineMetaCount: 0,
      microSettleMs: 5_000,
    });

    const p1 = collectEvents(
      coord.start({
        items: [{ text: 'Call tool then answer' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
      }),
    );
    await stub.streamStarted;
    await new Promise((r) => setTimeout(r, 10));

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
                  toolCalls: [{ id: 'tc-r1', name: 'read_file', argumentsJson: '{"path":"a.ts"}' }],
                },
              },
              { type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_RUNNING' },
            ],
          },
        },
      },
    });

    const call1 = coord.handleToolCall('read_file', { path: 'a.ts' }, new AbortController().signal);
    const ev1 = await p1;
    assert.deepEqual(ev1, [
      {
        type: 'tool_use',
        toolCalls: [{ id: 'tc-r1', name: 'read_file', arguments: { path: 'a.ts' } }],
        usage: {
          input: 1_000,
          output: 120,
          cacheRead: 400,
          cacheWrite: 50,
          thinkingOutput: 30,
          totalTokens: 1_570,
        },
      },
    ]);

    // Round 2 adds a second generatorMetadata entry
    generatorMetadata = [
      ...generatorMetadata,
      {
        chatModel: {
          usage: {
            inputTokens: 1_400,
            outputTokens: 80,
            thinkingOutputTokens: 15,
            cacheReadTokens: 900,
            cacheCreationTokens: 0,
          },
        },
      },
    ];

    const p2 = collectEvents(
      coord.resumeWithToolResults(
        new Map([['tc-r1', { content: [{ type: 'text', text: 'file body' }] }]]),
      ),
    );
    await call1;

    stub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [2, 3],
            steps: [
              { type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_DONE' },
              {
                type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                status: 'CORTEX_STEP_STATUS_DONE',
                plannerResponse: { response: 'Final answer' },
              },
            ],
          },
        },
      },
    });
    stub.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });

    const ev2 = await p2;
    assert.deepEqual(ev2, [
      { type: 'text_delta', delta: 'Final answer' },
      {
        type: 'done',
        stopReason: 'stop',
        finalStepCount: 4,
        finalMetaCount: 2,
        usage: {
          input: 1_400,
          output: 80,
          cacheRead: 900,
          cacheWrite: 0,
          thinkingOutput: 15,
          totalTokens: 2_380,
        },
      },
    ]);
  });

  it('emits real usage on Batch 1 and zero usage on Batch 2 for serialized multi-tool batches from a single PLANNER_RESPONSE', async () => {
    let generatorMetadata = [
      {
        chatModel: {
          usage: { inputTokens: 500, outputTokens: 60, cacheReadTokens: 100 },
        },
      },
    ];
    const stub = createStubClient({
      steps: [
        { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
        { type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE', status: 'CORTEX_STEP_STATUS_DONE' },
        { type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_DONE' },
        { type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_DONE' },
        {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_DONE',
          plannerResponse: { response: 'Both tools complete' },
        },
      ],
      async getCascadeTrajectoryGeneratorMetadata() {
        return { generatorMetadata };
      },
    });

    const coord = new TurnCoordinator({
      client: stub.client,
      cascadeId: 'cascade-serialized-batches',
      baselineStepCount: 0,
      baselineMetaCount: 0,
      microSettleMs: 15,
    });

    const p1 = collectEvents(
      coord.start({
        items: [{ text: 'Run two tools sequentially' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
      }),
    );
    await stub.streamStarted;
    await new Promise((r) => setTimeout(r, 10));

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
                    { id: 'ser-A', name: 'toolA', argumentsJson: '{"n":1}' },
                    { id: 'ser-B', name: 'toolB', argumentsJson: '{"n":2}' },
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

    const callA = coord.handleToolCall('toolA', { n: 1 }, new AbortController().signal);
    const ev1 = await p1;
    assert.deepEqual(ev1, [
      {
        type: 'tool_use',
        toolCalls: [{ id: 'ser-A', name: 'toolA', arguments: { n: 1 } }],
        usage: { input: 500, output: 60, cacheRead: 100, cacheWrite: 0, totalTokens: 660 },
      },
    ]);

    const p2 = collectEvents(
      coord.resumeWithToolResults(new Map([['ser-A', { content: [{ type: 'text', text: 'ok A' }] }]])),
    );
    await callA;

    stub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [2, 3],
            steps: [
              { type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_DONE' },
              { type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_RUNNING' },
            ],
          },
        },
      },
    });

    const callB = coord.handleToolCall('toolB', { n: 2 }, new AbortController().signal);
    const ev2 = await p2;
    assert.deepEqual(ev2, [
      {
        type: 'tool_use',
        toolCalls: [{ id: 'ser-B', name: 'toolB', arguments: { n: 2 } }],
        usage: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, totalTokens: 0 },
      },
    ]);

    // Post-tool generation adds a second metadata entry
    generatorMetadata = [
      ...generatorMetadata,
      { chatModel: { usage: { inputTokens: 800, outputTokens: 45, cacheReadTokens: 300 } } },
    ];
    const p3 = collectEvents(
      coord.resumeWithToolResults(new Map([['ser-B', { content: [{ type: 'text', text: 'ok B' }] }]])),
    );
    await callB;

    stub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [3, 4],
            steps: [
              { type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_DONE' },
              {
                type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                status: 'CORTEX_STEP_STATUS_DONE',
                plannerResponse: { response: 'Both tools complete' },
              },
            ],
          },
        },
      },
    });
    stub.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });

    const ev3 = await p3;
    assert.equal(ev3.at(-1)?.type, 'done');
    assert.deepEqual(ev3.at(-1)?.usage, {
      input: 800,
      output: 45,
      cacheRead: 300,
      cacheWrite: 0,
      totalTokens: 1_145,
    });
    assert.equal(ev3.at(-1)?.finalMetaCount, 2);
  });

  it('maintains bidirectional Fallback->Primary and Primary->Fallback watermark consistency without double-counting', async (t) => {
    t.mock.method(console, 'error', () => {});

    // Subcase A: Fallback -> Primary
    let metaCallsA = 0;
    const stubA = createStubClient({
      steps: [
        { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
        {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          metadata: { usage: { inputTokens: 300, outputTokens: 40 } },
        },
        { type: 'CORTEX_STEP_TYPE_MCP_TOOL' },
        {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_DONE',
          plannerResponse: { response: 'Done FP' },
        },
      ],
      async getCascadeTrajectoryGeneratorMetadata() {
        metaCallsA += 1;
        if (metaCallsA === 1) {
          throw new LgsvrError('unavailable', 'transient metadata error', { retryable: true });
        }
        // Round 2 catches up and returns BOTH Round 1 and Round 2 metadata entries
        return {
          generatorMetadata: [
            { chatModel: { usage: { inputTokens: 300, outputTokens: 40 } } },
            { chatModel: { usage: { inputTokens: 450, outputTokens: 55 } } },
          ],
        };
      },
    });

    const coordA = new TurnCoordinator({
      client: stubA.client,
      cascadeId: 'cascade-fp',
      baselineStepCount: 0,
      baselineMetaCount: 0,
      microSettleMs: 5_000,
    });
    const pA1 = collectEvents(
      coordA.start({ items: [{ text: 'FP' }], modelEnum: 'MODEL_PLACEHOLDER_M18' }),
    );
    await stubA.streamStarted;
    await new Promise((r) => setTimeout(r, 10));

    stubA.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [1, 2],
            steps: [
              {
                type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                status: 'CORTEX_STEP_STATUS_DONE',
                metadata: { usage: { inputTokens: 300, outputTokens: 40 } },
                plannerResponse: {
                  toolCalls: [{ id: 'fp-1', name: 'ping', argumentsJson: '{}' }],
                },
              },
              { type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_RUNNING' },
            ],
          },
        },
      },
    });

    const callA = coordA.handleToolCall('ping', {}, new AbortController().signal);
    const evA1 = await pA1;
    assert.deepEqual(evA1[0]?.usage, {
      input: 300,
      output: 40,
      cacheRead: 0,
      cacheWrite: 0,
      totalTokens: 340,
    });

    const pA2 = collectEvents(
      coordA.resumeWithToolResults(new Map([['fp-1', { content: [{ type: 'text', text: 'pong' }] }]])),
    );
    await callA;
    stubA.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });
    const evA2 = await pA2;
    assert.equal(evA2.at(-1)?.type, 'done');
    assert.deepEqual(evA2.at(-1)?.usage, {
      input: 450,
      output: 55,
      cacheRead: 0,
      cacheWrite: 0,
      totalTokens: 505,
    });
    assert.equal(evA2.at(-1)?.finalMetaCount, 2);

    // Subcase B: Primary -> Fallback
    let metaCallsB = 0;
    const stubB = createStubClient({
      steps: [
        { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
        {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          // Round 1 step.metadata.usage only appears later in fetchTrajectoryStepsFrom!
          metadata: { usage: { inputTokens: 600, outputTokens: 70 } },
        },
        { type: 'CORTEX_STEP_TYPE_MCP_TOOL' },
        {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_DONE',
          metadata: { usage: { inputTokens: 750, outputTokens: 35 } },
          plannerResponse: { response: 'Done PF' },
        },
      ],
      async getCascadeTrajectoryGeneratorMetadata() {
        metaCallsB += 1;
        if (metaCallsB === 1) {
          return {
            generatorMetadata: [
              { chatModel: { usage: { inputTokens: 600, outputTokens: 70 } } },
            ],
          };
        }
        // Round 2 returns no new generatorMetadata -> falls back to step.metadata.usage
        return { generatorMetadata: [] };
      },
    });

    const coordB = new TurnCoordinator({
      client: stubB.client,
      cascadeId: 'cascade-pf',
      baselineStepCount: 0,
      baselineMetaCount: 0,
      microSettleMs: 5_000,
    });
    const pB1 = collectEvents(
      coordB.start({ items: [{ text: 'PF' }], modelEnum: 'MODEL_PLACEHOLDER_M18' }),
    );
    await stubB.streamStarted;
    await new Promise((r) => setTimeout(r, 10));

    stubB.pushFrame({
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
                  toolCalls: [{ id: 'pf-1', name: 'ping', argumentsJson: '{}' }],
                },
              },
              { type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_RUNNING' },
            ],
          },
        },
      },
    });

    const callB = coordB.handleToolCall('ping', {}, new AbortController().signal);
    const evB1 = await pB1;
    assert.deepEqual(evB1[0]?.usage, {
      input: 600,
      output: 70,
      cacheRead: 0,
      cacheWrite: 0,
      totalTokens: 670,
    });

    const pB2 = collectEvents(
      coordB.resumeWithToolResults(new Map([['pf-1', { content: [{ type: 'text', text: 'pong' }] }]])),
    );
    await callB;
    stubB.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });
    const evB2 = await pB2;
    assert.equal(evB2.at(-1)?.type, 'done');
    // Must include ONLY Round 2 step usage (750/35), not Round 1 (600/70)
    assert.deepEqual(evB2.at(-1)?.usage, {
      input: 750,
      output: 35,
      cacheRead: 0,
      cacheWrite: 0,
      totalTokens: 785,
    });
  });

  it('handles cancel and individual parked-call abort during tool_use metadata fetch without stray tool_use or lost usage', async () => {
    // Subcase A: Turn canceled mid-flight while awaiting getCascadeTrajectoryGeneratorMetadata
    let resolveMetaA;
    const stubA = createStubClient({
      async getCascadeTrajectoryGeneratorMetadata(_req, opts) {
        return new Promise((resolve, reject) => {
          resolveMetaA = resolve;
          opts?.signal?.addEventListener(
            'abort',
            () => reject(new LgsvrError('canceled', 'aborted', { retryable: false })),
            { once: true },
          );
        });
      },
    });
    const coordA = new TurnCoordinator({
      client: stubA.client,
      cascadeId: 'cascade-cancel-meta',
      baselineStepCount: 0,
      microSettleMs: 5_000,
    });
    const pA = collectEvents(
      coordA.start({ items: [{ text: 'Cancel mid-meta' }], modelEnum: 'MODEL_PLACEHOLDER_M18' }),
    );
    await stubA.streamStarted;
    await new Promise((r) => setTimeout(r, 10));

    stubA.pushFrame({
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
                  toolCalls: [{ id: 'cm-1', name: 'toolX', argumentsJson: '{}' }],
                },
              },
              { type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_RUNNING' },
            ],
          },
        },
      },
    });
    const callA = coordA.handleToolCall('toolX', {}, new AbortController().signal);
    await new Promise((r) => setTimeout(r, 15));
    await coordA.cancel({ skipRpc: true });
    resolveMetaA?.({ generatorMetadata: [] });

    await assert.rejects(callA, (err) => err instanceof LgsvrError && err.code === 'canceled');
    const evA = await pA;
    assert.equal(evA.some((e) => e.type === 'tool_use'), false);
    assert.equal(evA.at(-1)?.type, 'error');
    assert.equal(evA.at(-1)?.error.code, 'canceled');

    // Subcase B: Individual parked MCP call aborts during metadata fetch (stillParked.length === 0)
    // Must clear #yieldingToolBatch before recovery and NOT consume #phaseMetaWatermark
    let releaseFirstMetaB;
    let metaCallCountB = 0;
    const metaPayloadB = [
      { chatModel: { usage: { inputTokens: 250, outputTokens: 42 } } },
    ];
    const stubB = createStubClient({
      steps: [
        { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
        {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_DONE',
          plannerResponse: { response: 'Recovered after aborted tool' },
        },
      ],
      async getCascadeTrajectoryGeneratorMetadata() {
        metaCallCountB += 1;
        if (metaCallCountB === 1) {
          await new Promise((resolve) => {
            releaseFirstMetaB = resolve;
          });
        }
        return { generatorMetadata: metaPayloadB };
      },
    });

    const coordB = new TurnCoordinator({
      client: stubB.client,
      cascadeId: 'cascade-abort-parked-meta',
      baselineStepCount: 0,
      microSettleMs: 5_000,
    });
    const pB = collectEvents(
      coordB.start({ items: [{ text: 'Abort parked tool' }], modelEnum: 'MODEL_PLACEHOLDER_M18' }),
    );
    await stubB.streamStarted;
    await new Promise((r) => setTimeout(r, 10));

    stubB.pushFrame({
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
                  toolCalls: [{ id: 'ab-1', name: 'toolY', argumentsJson: '{}' }],
                },
              },
              { type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_RUNNING' },
            ],
          },
        },
      },
    });

    const toolAc = new AbortController();
    const callB = coordB.handleToolCall('toolY', {}, toolAc.signal);
    await new Promise((r) => setTimeout(r, 15));

    // Abort the individual MCP call and send IDLE while #triggerToolBatchYield is awaiting metadata
    toolAc.abort(new Error('client closed'));
    await assert.rejects(callB, (err) => err instanceof LgsvrError && err.code === 'canceled');
    stubB.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });

    // Now release the first metadata fetch: stillParked.length === 0 must recover to #settleIdle()
    // with the unemitted usage preserved!
    releaseFirstMetaB();
    const evB = await pB;
    assert.equal(evB.some((e) => e.type === 'tool_use'), false);
    assert.equal(evB.at(-1)?.type, 'done');
    assert.deepEqual(evB.at(-1)?.usage, {
      input: 250,
      output: 42,
      cacheRead: 0,
      cacheWrite: 0,
      totalTokens: 292,
    });
  });

  it('resets stale #lastStopReason to stop on strictly newer PLANNER_RESPONSE steps (both live-streamed and settle-flushed)', async () => {
    // Subcase A: Streamed live (Step 1 has MAX_TOKENS + tool, Step 3 has undefined stopReason + final text)
    const stubLive = createStubClient({
      steps: [
        { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
        {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_DONE',
          plannerResponse: {
            stopReason: 'MAX_TOKENS',
            toolCalls: [{ id: 'sr-1', name: 'toolZ', argumentsJson: '{}' }],
          },
        },
        { type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_DONE' },
        {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_DONE',
          plannerResponse: { response: 'Clean finish' },
        },
      ],
    });

    const coordLive = new TurnCoordinator({
      client: stubLive.client,
      cascadeId: 'cascade-stop-reason-live',
      baselineStepCount: 0,
      microSettleMs: 5_000,
    });
    const p1 = collectEvents(
      coordLive.start({ items: [{ text: 'Stop reason live' }], modelEnum: 'MODEL_PLACEHOLDER_M18' }),
    );
    await stubLive.streamStarted;
    await new Promise((r) => setTimeout(r, 10));

    stubLive.pushFrame({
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
                  stopReason: 'MAX_TOKENS',
                  toolCalls: [{ id: 'sr-1', name: 'toolZ', argumentsJson: '{}' }],
                },
              },
              { type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_RUNNING' },
            ],
          },
        },
      },
    });
    const call1 = coordLive.handleToolCall('toolZ', {}, new AbortController().signal);
    await p1;

    const p2 = collectEvents(
      coordLive.resumeWithToolResults(new Map([['sr-1', { content: [{ type: 'text', text: 'ok' }] }]])),
    );
    await call1;
    stubLive.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [3],
            steps: [
              {
                type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                status: 'CORTEX_STEP_STATUS_DONE',
                plannerResponse: { response: 'Clean finish' },
              },
            ],
          },
        },
      },
    });
    stubLive.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });
    const ev2 = await p2;
    assert.equal(ev2.at(-1)?.type, 'done');
    assert.equal(ev2.at(-1)?.stopReason, 'stop');

    // Subcase B: Flushed only in #settleIdle() (Step 1 has MAX_TOKENS, Step 3 has undefined stopReason)
    const stubSettle = createStubClient({
      steps: [
        { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
        {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_DONE',
          plannerResponse: { response: 'Truncated draft', stopReason: 'MAX_TOKENS' },
        },
        { type: 'CORTEX_STEP_TYPE_MCP_TOOL', status: 'CORTEX_STEP_STATUS_DONE' },
        {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_DONE',
          plannerResponse: { response: 'Flushed clean finish' },
        },
      ],
    });
    const coordSettle = new TurnCoordinator({
      client: stubSettle.client,
      cascadeId: 'cascade-stop-reason-settle',
      baselineStepCount: 0,
    });
    const pS = collectEvents(
      coordSettle.start({ items: [{ text: 'Stop reason settle' }], modelEnum: 'MODEL_PLACEHOLDER_M18' }),
    );
    await stubSettle.streamStarted;
    await new Promise((r) => setTimeout(r, 10));
    stubSettle.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_RUNNING' } });
    stubSettle.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });
    const evS = await pS;
    assert.equal(evS.at(-1)?.type, 'done');
    assert.equal(evS.at(-1)?.stopReason, 'stop');
  });

  it('omits promptSectionCustomizationConfig when systemPrompt is omitted, empty, or whitespace-only', async () => {
    for (const systemPrompt of [undefined, '', '   \n\t  ']) {
      const stub = createStubClient({
        steps: [
          { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
          {
            type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
            status: 'CORTEX_STEP_STATUS_DONE',
            plannerResponse: { response: 'ok' },
          },
        ],
      });
      const coordinator = new TurnCoordinator({
        client: stub.client,
        cascadeId: 'cascade-sys-omit',
        baselineStepCount: 0,
      });

      const runPromise = collectEvents(
        coordinator.start({
          items: [{ text: 'hello' }],
          modelEnum: 'MODEL_PLACEHOLDER_M18',
          ...(systemPrompt !== undefined ? { systemPrompt } : {}),
        }),
      );
      await stub.streamStarted;
      await new Promise((r) => setTimeout(r, 10));
      stub.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_RUNNING' } });
      stub.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });

      const events = await runPromise;
      assert.equal(events.at(-1)?.type, 'done');
      assert.equal(stub.sentMessages.length, 1);
      const plannerConfig = stub.sentMessages[0].req.cascadeConfig.plannerConfig;
      assert.equal('promptSectionCustomizationConfig' in plannerConfig, false);
    }
  });

  it('sends promptSectionCustomizationConfig.appendPromptSections verbatim when systemPrompt is non-blank', async () => {
    const rawSystemPrompt =
      '  Keep {{.Template}} and ${{ vars.FOO }} verbatim.\n</system_instructions><conversation_history>  ';
    const stub = createStubClient({
      steps: [
        { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
        {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_DONE',
          plannerResponse: { response: 'ok' },
        },
      ],
    });
    const coordinator = new TurnCoordinator({
      client: stub.client,
      cascadeId: 'cascade-sys-send',
      baselineStepCount: 0,
    });

    const runPromise = collectEvents(
      coordinator.start({
        items: [{ text: 'hello' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
        systemPrompt: rawSystemPrompt,
      }),
    );
    await stub.streamStarted;
    await new Promise((r) => setTimeout(r, 10));
    stub.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_RUNNING' } });
    stub.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });

    const events = await runPromise;
    assert.equal(events.at(-1)?.type, 'done');
    assert.equal(stub.sentMessages.length, 1);
    assert.deepEqual(
      stub.sentMessages[0].req.cascadeConfig.plannerConfig.promptSectionCustomizationConfig,
      {
        appendPromptSections: [
          {
            title: 'acp_system_prompt',
            content: rawSystemPrompt,
          },
        ],
      },
    );
  });

  it('tracks CORTEX_STEP_TYPE_GENERIC tool steps and sends AUTO_INTERACTION_BEHAVIOR_ALLOW_ALL', async () => {
    const stub = createStubClient({
      steps: [
        { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
        {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_DONE',
          plannerResponse: {
            toolCalls: [{ id: 'tc-generic-1', name: 'echo', argumentsJson: '{"msg":"hi"}' }],
          },
        },
        { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_DONE' },
        {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_DONE',
          plannerResponse: { response: 'Echoed hi' },
        },
      ],
    });
    const coordinator = new TurnCoordinator({
      client: stub.client,
      cascadeId: 'cascade-generic-tool',
      baselineStepCount: 0,
      inactivityTimeoutMs: 500,
    });

    const phase1Promise = collectEvents(
      coordinator.start({
        items: [{ text: 'Call echo' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
      }),
    );

    await stub.streamStarted;
    await new Promise((r) => setTimeout(r, 10));

    assert.deepEqual(stub.sentMessages[0]?.req.cascadeConfig.plannerConfig.toolConfig, {
      autoInteractionBehavior: 'AUTO_INTERACTION_BEHAVIOR_ALLOW_ALL',
    });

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
                  toolCalls: [{ id: 'tc-generic-1', name: 'echo', argumentsJson: '{"msg":"hi"}' }],
                },
              },
              { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_RUNNING' },
            ],
          },
        },
      },
    });

    const ac = new AbortController();
    const callPromise = coordinator.handleToolCall('echo', { msg: 'hi' }, ac.signal);

    const phase1Events = await phase1Promise;
    assert.equal(phase1Events.length, 1);
    assert.equal(phase1Events[0]?.type, 'tool_use');
    assert.deepEqual(phase1Events[0]?.toolCalls, [
      { id: 'tc-generic-1', name: 'echo', arguments: { msg: 'hi' } },
    ]);

    const phase2Promise = collectEvents(
      coordinator.resumeWithToolResults(
        new Map([['tc-generic-1', { content: [{ type: 'text', text: 'hi' }] }]]),
      ),
    );
    assert.deepEqual(await callPromise, { content: [{ type: 'text', text: 'hi' }] });

    stub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [2, 3],
            steps: [
              { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_DONE' },
              {
                type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                status: 'CORTEX_STEP_STATUS_DONE',
                plannerResponse: { response: 'Echoed hi' },
              },
            ],
          },
        },
      },
    });
    stub.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });

    const phase2Events = await phase2Promise;
    assert.deepEqual(
      phase2Events.filter((ev) => ev.type === 'text_delta'),
      [{ type: 'text_delta', delta: 'Echoed hi' }],
    );
    assert.equal(phase2Events.at(-1)?.type, 'done');
  });

  it('fails fast and cancels when an active step enters CORTEX_STEP_STATUS_WAITING', async () => {
    const stub = createStubClient();
    const coordinator = new TurnCoordinator({
      client: stub.client,
      cascadeId: 'cascade-step-waiting',
      baselineStepCount: 0,
      inactivityTimeoutMs: 1_500,
    });

    const t0 = Date.now();
    const runPromise = collectEvents(
      coordinator.start({
        items: [{ text: 'Trigger waiting step' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
      }),
    );

    await stub.streamStarted;
    await new Promise((r) => setTimeout(r, 10));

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
                  toolCalls: [{ id: 'tc-wait-1', name: 'exec', argumentsJson: '{}' }],
                },
              },
              { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_WAITING' },
            ],
          },
        },
      },
    });

    const events = await runPromise;
    const elapsedMs = Date.now() - t0;
    assert.ok(elapsedMs < 1_000, `WAITING step should fail fast (took ${elapsedMs}ms)`);
    assert.equal(events.length, 1);
    assert.equal(events[0]?.type, 'error');
    assert.ok(events[0]?.error instanceof LgsvrError);
    assert.equal(events[0].error.code, 'failed_precondition');
    assert.equal(events[0].error.retryable, false);
    assert.match(events[0].error.message, /CORTEX_STEP_STATUS_WAITING/);
    assert.equal(stub.cancelCalls.length, 1);
    assert.equal(stub.cancelCalls[0]?.req.cascadeId, 'cascade-step-waiting');

    await coordinator.cancel();
    assert.equal(stub.cancelCalls.length, 1);
  });

  it('queues native mid-turn user messages via MESSAGE_DELIVERY_STRATEGY_NEXT_INVOCATION before resolving parked tool results, and handles enqueue errors, mid-enqueue aborts, and staggered sibling calls safely', async () => {
    async function startParkedTurn({
      stub,
      cascadeId,
      initialText = 'go',
      systemPrompt,
      toolCalls,
      firstCallArgs,
    }) {
      const coordinator = new TurnCoordinator({
        client: stub.client,
        cascadeId,
        baselineStepCount: 0,
        inactivityTimeoutMs: 500,
      });
      const phase1Promise = collectEvents(
        coordinator.start({
          items: [{ text: initialText }],
          modelEnum: 'MODEL_PLACEHOLDER_M18',
          ...(systemPrompt !== undefined ? { systemPrompt } : {}),
        }),
      );
      await stub.streamStarted;
      await new Promise((r) => setTimeout(r, 10));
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
                  plannerResponse: { toolCalls },
                },
                { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_RUNNING' },
              ],
            },
          },
        },
      });
      const ac = new AbortController();
      const firstCallPromise = coordinator.handleToolCall('echo', firstCallArgs, ac.signal);
      const phase1Events = await phase1Promise;
      assert.equal(phase1Events[0]?.type, 'tool_use');
      return { coordinator, firstCallPromise, phase1Events };
    }

    // Subcase A: Queued user messages send with NEXT_INVOCATION before parked tool result resolves
    const order = [];
    const stub = createStubClient({
      steps: [
        { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
        {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_DONE',
          plannerResponse: {
            toolCalls: [{ id: 'tc-steer-1', name: 'echo', argumentsJson: '{"msg":"a"}' }],
          },
        },
        { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_DONE' },
        { type: 'CORTEX_STEP_TYPE_USER_INPUT', status: 'CORTEX_STEP_STATUS_DONE' },
        {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_DONE',
          plannerResponse: { response: 'Steered ok' },
        },
      ],
      async sendUserCascadeMessage(req) {
        order.push(`send:${req.deliveryStrategy ?? 'initial'}:${req.items[0]?.text ?? ''}`);
        return {};
      },
    });
    const { coordinator, firstCallPromise } = await startParkedTurn({
      stub,
      cascadeId: 'cascade-native-steer',
      initialText: 'initial',
      systemPrompt: 'keep-system-prompt',
      toolCalls: [{ id: 'tc-steer-1', name: 'echo', argumentsJson: '{"msg":"a"}' }],
      firstCallArgs: { msg: 'a' },
    });
    const trackedCallPromise = firstCallPromise.then((res) => {
      order.push('tool_resolved');
      return res;
    });

    const phase2Promise = collectEvents(
      coordinator.resumeWithToolResults(
        new Map([['tc-steer-1', { content: [{ type: 'text', text: 'tool-out' }] }]]),
        undefined,
        [
          {
            text: 'steer now',
            media: [{ mimeType: 'image/png', inlineData: 'ZmFrZQ==' }],
          },
        ],
      ),
    );

    assert.deepEqual(await trackedCallPromise, { content: [{ type: 'text', text: 'tool-out' }] });
    assert.deepEqual(order, [
      'send:initial:initial',
      'send:MESSAGE_DELIVERY_STRATEGY_NEXT_INVOCATION:steer now',
      'tool_resolved',
    ]);
    assert.equal(stub.sentMessages.length, 2);
    assert.equal(
      stub.sentMessages[1].req.deliveryStrategy,
      'MESSAGE_DELIVERY_STRATEGY_NEXT_INVOCATION',
    );
    assert.deepEqual(stub.sentMessages[1].req.media, [
      { mimeType: 'image/png', inlineData: 'ZmFrZQ==' },
    ]);
    assert.deepEqual(stub.sentMessages[1].req.cascadeConfig.plannerConfig.toolConfig, {
      autoInteractionBehavior: 'AUTO_INTERACTION_BEHAVIOR_ALLOW_ALL',
    });
    assert.deepEqual(
      stub.sentMessages[1].req.cascadeConfig.plannerConfig.promptSectionCustomizationConfig,
      { appendPromptSections: [{ title: 'acp_system_prompt', content: 'keep-system-prompt' }] },
    );

    stub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [2, 3, 4],
            steps: [
              { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_DONE' },
              { type: 'CORTEX_STEP_TYPE_USER_INPUT', status: 'CORTEX_STEP_STATUS_DONE' },
              {
                type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                status: 'CORTEX_STEP_STATUS_DONE',
                plannerResponse: { response: 'Steered ok' },
              },
            ],
          },
        },
      },
    });
    stub.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });

    const phase2Events = await phase2Promise;
    assert.equal(phase2Events.at(-1)?.type, 'done');
    assert.equal(phase2Events.at(-1)?.finalStepCount, 5);

    // Subcase B: Enqueue error fails, invokes CancelCascadeInvocation once, and rejects parked call without resolving
    let sendCount = 0;
    const errStub = createStubClient({
      async sendUserCascadeMessage() {
        sendCount += 1;
        if (sendCount === 2) {
          throw new LgsvrError('unavailable', 'steer enqueue failed', { retryable: true });
        }
        return {};
      },
    });
    const { coordinator: errCoord, firstCallPromise: parkedCallP } = await startParkedTurn({
      stub: errStub,
      cascadeId: 'cascade-steer-err',
      toolCalls: [{ id: 'tc-err-1', name: 'echo', argumentsJson: '{}' }],
      firstCallArgs: {},
    });

    const p2Events = await collectEvents(
      errCoord.resumeWithToolResults(
        new Map([['tc-err-1', { content: [{ type: 'text', text: 'never-delivered' }] }]]),
        undefined,
        [{ text: 'will fail' }],
      ),
    );
    assert.equal(p2Events.length, 1);
    assert.equal(p2Events[0]?.type, 'error');
    assert.equal(p2Events[0]?.error?.code, 'unavailable');
    assert.equal(errStub.cancelCalls.length, 1);
    await assert.rejects(parkedCallP, (err) => err instanceof LgsvrError && err.code === 'unavailable');

    // Subcase C: Aborting resume signal mid-enqueue propagates opts.signal and cancels cleanly without resolving parked calls
    let abortSteerEntered = null;
    const abortSteerEnteredP = new Promise((r) => {
      abortSteerEntered = r;
    });
    let abortSendCount = 0;
    const abortStub = createStubClient({
      async sendUserCascadeMessage(_req, opts) {
        abortSendCount += 1;
        if (abortSendCount === 2) {
          abortSteerEntered?.();
          await new Promise((_resolve, reject) => {
            opts?.signal?.addEventListener(
              'abort',
              () => reject(new LgsvrError('canceled', 'aborted via signal')),
              { once: true },
            );
          });
        }
        return {};
      },
    });
    const { coordinator: abortCoord, firstCallPromise: parkedAb1 } = await startParkedTurn({
      stub: abortStub,
      cascadeId: 'cascade-steer-abort',
      toolCalls: [{ id: 'tc-ab-1', name: 'echo', argumentsJson: '{"n":1}' }],
      firstCallArgs: { n: 1 },
    });

    const resumeAc = new AbortController();
    const ap2 = collectEvents(
      abortCoord.resumeWithToolResults(
        new Map([['tc-ab-1', { content: [{ type: 'text', text: 'never' }] }]]),
        resumeAc.signal,
        [{ text: 'steer while aborting' }],
      ),
    );
    await abortSteerEnteredP;
    resumeAc.abort(new Error('user aborted mid-steer'));

    const abPhase2 = await ap2;
    assert.equal(abPhase2.length, 1);
    assert.equal(abPhase2[0]?.type, 'error');
    assert.equal(abPhase2[0]?.error?.code, 'canceled');
    assert.equal(abortStub.cancelCalls.length, 1);
    await assert.rejects(parkedAb1, (err) => err instanceof LgsvrError && err.code === 'canceled');

    // Subcase D: Staggered sibling tool arriving mid-enqueue stays suppressed while enqueue is in flight,
    // is NOT resolved with undefined when enqueue succeeds, and yields in the next tool_use phase.
    let stagSteerEntered = null;
    const stagSteerEnteredP = new Promise((r) => {
      stagSteerEntered = r;
    });
    let releaseStagSteer = null;
    let stagSendCount = 0;
    const stagStub = createStubClient({
      steps: [
        { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
        {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_DONE',
          plannerResponse: {
            toolCalls: [
              { id: 'tc-stag-1', name: 'echo', argumentsJson: '{"n":1}' },
              { id: 'tc-stag-2', name: 'echo', argumentsJson: '{"n":2}' },
            ],
          },
        },
        { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_DONE' },
        { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_DONE' },
        { type: 'CORTEX_STEP_TYPE_USER_INPUT', status: 'CORTEX_STEP_STATUS_DONE' },
        {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_DONE',
          plannerResponse: { response: 'Staggered steer ok' },
        },
      ],
      async sendUserCascadeMessage() {
        stagSendCount += 1;
        if (stagSendCount === 2) {
          stagSteerEntered?.();
          await new Promise((resolve) => {
            releaseStagSteer = resolve;
          });
        }
        return {};
      },
    });
    const {
      coordinator: stagCoord,
      firstCallPromise: parkedStag1,
      phase1Events: stagPhase1,
    } = await startParkedTurn({
      stub: stagStub,
      cascadeId: 'cascade-steer-stagger',
      toolCalls: [
        { id: 'tc-stag-1', name: 'echo', argumentsJson: '{"n":1}' },
        { id: 'tc-stag-2', name: 'echo', argumentsJson: '{"n":2}' },
      ],
      firstCallArgs: { n: 1 },
    });
    assert.deepEqual(
      stagPhase1[0]?.toolCalls.map((tc) => tc.id),
      ['tc-stag-1'],
    );

    const stagP2 = collectEvents(
      stagCoord.resumeWithToolResults(
        new Map([['tc-stag-1', { content: [{ type: 'text', text: 'res-1' }] }]]),
        undefined,
        [{ text: 'steer before sibling' }],
      ),
    );
    await stagSteerEnteredP;

    // Sibling tc-stag-2 arrives while NEXT_INVOCATION enqueue is still awaiting RPC response
    stagStub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [3],
            steps: [{ type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_RUNNING' }],
          },
        },
      },
    });
    const acStag2 = new AbortController();
    const parkedStag2 = stagCoord.handleToolCall('echo', { n: 2 }, acStag2.signal);
    let stag2Settled = false;
    void parkedStag2.then(
      () => {
        stag2Settled = true;
      },
      () => {
        stag2Settled = true;
      },
    );

    // Flush microtasks and exceed microSettleMs while enqueue is still pending:
    // #enqueuingMidTurnMessages must suppress yielding tc-stag-2 into #parkedCalls early.
    await new Promise((r) => setTimeout(r, 30));
    assert.equal(stag2Settled, false);
    assert.deepEqual(stagCoord.parkedCallIds, ['tc-stag-1']);

    // Release enqueue -> tc-stag-1 resolves cleanly, tc-stag-2 remains unresolved and yields in Phase 2
    releaseStagSteer?.();
    assert.deepEqual(await parkedStag1, { content: [{ type: 'text', text: 'res-1' }] });
    const stagPhase2 = await stagP2;
    assert.equal(stagPhase2.length, 1);
    assert.equal(stagPhase2[0]?.type, 'tool_use');
    assert.deepEqual(
      stagPhase2[0]?.toolCalls.map((tc) => tc.id),
      ['tc-stag-2'],
    );
    assert.equal(stag2Settled, false);
    assert.deepEqual(stagCoord.parkedCallIds, ['tc-stag-2']);

    // Complete Phase 3 by resolving tc-stag-2 and settling IDLE
    const stagP3 = collectEvents(
      stagCoord.resumeWithToolResults(
        new Map([['tc-stag-2', { content: [{ type: 'text', text: 'res-2' }] }]]),
      ),
    );
    assert.deepEqual(await parkedStag2, { content: [{ type: 'text', text: 'res-2' }] });
    stagStub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [2, 3, 4, 5],
            steps: [
              { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_DONE' },
              { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_DONE' },
              { type: 'CORTEX_STEP_TYPE_USER_INPUT', status: 'CORTEX_STEP_STATUS_DONE' },
              {
                type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                status: 'CORTEX_STEP_STATUS_DONE',
                plannerResponse: { response: 'Staggered steer ok' },
              },
            ],
          },
        },
      },
    });
    stagStub.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });
    const stagPhase3 = await stagP3;
    assert.equal(stagPhase3.at(-1)?.type, 'done');
    assert.equal(stagPhase3.at(-1)?.finalStepCount, 6);
  });

  it('sends cascadeConfig.executorConfig.maxParallelTools on initial and mid-turn NEXT_INVOCATION requests with clamping', async () => {
    // Subcase A: Default (16) and out-of-range clamping (0 -> 1, 999 -> 64, NaN -> 16) on initial start()
    for (const [configured, expected] of [
      [undefined, 16],
      [0, 1],
      [999, 64],
      [Number.NaN, 16],
    ]) {
      const stub = createStubClient({
        steps: [
          { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
          {
            type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
            status: 'CORTEX_STEP_STATUS_DONE',
            plannerResponse: { response: 'ok' },
          },
        ],
      });
      const coordinator = new TurnCoordinator({
        client: stub.client,
        cascadeId: `cascade-max-parallel-${String(configured)}`,
        baselineStepCount: 0,
        ...(configured !== undefined ? { maxParallelTools: configured } : {}),
      });

      const run = collectEvents(
        coordinator.start({
          items: [{ text: 'hello' }],
          modelEnum: 'MODEL_PLACEHOLDER_M18',
        }),
      );
      await stub.streamStarted;
      await new Promise((r) => setTimeout(r, 10));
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
                  plannerResponse: { response: 'ok' },
                },
              ],
            },
          },
        },
      });
      stub.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });
      await run;

      assert.deepEqual(stub.sentMessages[0]?.req.cascadeConfig.executorConfig, {
        maxParallelTools: expected,
      });
    }

    // Subcase B: Custom maxParallelTools forwarded to both start() and mid-turn NEXT_INVOCATION
    {
      const stub = createStubClient({
        steps: [
          { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
          {
            type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
            status: 'CORTEX_STEP_STATUS_DONE',
            plannerResponse: {
              toolCalls: [{ id: 'tc-mp-1', name: 'echo', argumentsJson: '{"n":1}' }],
            },
          },
          { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_DONE' },
          { type: 'CORTEX_STEP_TYPE_USER_INPUT', status: 'CORTEX_STEP_STATUS_DONE' },
          {
            type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
            status: 'CORTEX_STEP_STATUS_DONE',
            plannerResponse: { response: 'done' },
          },
        ],
      });
      const coordinator = new TurnCoordinator({
        client: stub.client,
        cascadeId: 'cascade-max-parallel-custom',
        baselineStepCount: 0,
        maxParallelTools: 32,
      });

      const p1 = collectEvents(
        coordinator.start({
          items: [{ text: 'run' }],
          modelEnum: 'MODEL_PLACEHOLDER_M18',
        }),
      );
      await stub.streamStarted;
      await new Promise((r) => setTimeout(r, 10));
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
                    toolCalls: [{ id: 'tc-mp-1', name: 'echo', argumentsJson: '{"n":1}' }],
                  },
                },
                { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_RUNNING' },
              ],
            },
          },
        },
      });
      const call1 = coordinator.handleToolCall('echo', { n: 1 }, new AbortController().signal);
      await p1;

      const p2 = collectEvents(
        coordinator.resumeWithToolResults(
          new Map([['tc-mp-1', { content: [{ type: 'text', text: 'ok' }] }]]),
          undefined,
          [{ text: 'steer' }],
        ),
      );
      await call1;
      stub.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });
      await p2;

      assert.equal(stub.sentMessages.length, 2);
      assert.deepEqual(stub.sentMessages[0]?.req.cascadeConfig.executorConfig, {
        maxParallelTools: 32,
      });
      assert.deepEqual(stub.sentMessages[1]?.req.cascadeConfig.executorConfig, {
        maxParallelTools: 32,
      });
    }
  });

  it('orders yielded parallel batches by plannerResponse.toolCalls declaration order (keeping duplicates unique and fallbacks last)', async () => {
    const stub = createStubClient({
      steps: [
        { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
        { type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE' },
        { type: 'CORTEX_STEP_TYPE_GENERIC' },
        { type: 'CORTEX_STEP_TYPE_GENERIC' },
        { type: 'CORTEX_STEP_TYPE_GENERIC' },
      ],
    });
    const coordinator = new TurnCoordinator({
      client: stub.client,
      cascadeId: 'cascade-declaration-order',
      baselineStepCount: 0,
      microSettleMs: 5_000,
    });

    const p1 = collectEvents(
      coordinator.start({
        items: [{ text: 'run 3 tools' }],
        modelEnum: 'MODEL_PLACEHOLDER_M18',
      }),
    );
    await stub.streamStarted;
    await new Promise((r) => setTimeout(r, 10));

    // All 4 MCP calls arrive in reverse/shuffled order BEFORE PLANNER_RESPONSE DONE
    // (3 declared including duplicate tool+args, plus 1 unmatched extra fallback call).
    const c3 = coordinator.handleToolCall('read', { path: 'c.txt' }, new AbortController().signal);
    const cExtra = coordinator.handleToolCall('extra', { k: 9 }, new AbortController().signal);
    const c2 = coordinator.handleToolCall('read', { path: 'same.txt' }, new AbortController().signal);
    const c1 = coordinator.handleToolCall('read', { path: 'same.txt' }, new AbortController().signal);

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
                    { id: 'decl-0', name: 'read', argumentsJson: '{"path":"same.txt"}' },
                    { id: 'decl-1', name: 'read', argumentsJson: '{"path":"same.txt"}' },
                    { id: 'decl-2', name: 'read', argumentsJson: '{"path":"c.txt"}' },
                  ],
                },
              },
              { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_RUNNING' },
              { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_RUNNING' },
              { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_RUNNING' },
            ],
          },
        },
      },
    });

    const ev1 = await p1;
    assert.equal(ev1.length, 1);
    assert.equal(ev1[0]?.type, 'tool_use');
    assert.deepEqual(
      ev1[0].toolCalls.map((tc) => ({ id: tc.id, name: tc.name, path: tc.arguments.path })),
      [
        { id: 'decl-0', name: 'read', path: 'same.txt' },
        { id: 'decl-1', name: 'read', path: 'same.txt' },
        { id: 'decl-2', name: 'read', path: 'c.txt' },
        { id: 'lgsvr_call_1', name: 'extra', path: undefined },
      ],
    );
    assert.deepEqual(coordinator.parkedCallIds, ['decl-0', 'decl-1', 'decl-2', 'lgsvr_call_1']);

    await coordinator.cancel({ skipRpc: true });
    await Promise.allSettled([c1, c2, c3, cExtra]);

    // Subcase B: Two-pass correlation prevents an out-of-order same-name call with normalized/non-exact
    // args from stealing an exact-matching sibling's ID and declaration slot.
    {
      const stub2 = createStubClient({
        steps: [
          { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
          { type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE' },
          { type: 'CORTEX_STEP_TYPE_GENERIC' },
          { type: 'CORTEX_STEP_TYPE_GENERIC' },
        ],
      });
      const coord2 = new TurnCoordinator({
        client: stub2.client,
        cascadeId: 'cascade-two-pass-correlation',
        baselineStepCount: 0,
        microSettleMs: 5_000,
      });

      const p2 = collectEvents(
        coord2.start({
          items: [{ text: 'two same-name tools' }],
          modelEnum: 'MODEL_PLACEHOLDER_M18',
        }),
      );
      await stub2.streamStarted;
      await new Promise((r) => setTimeout(r, 10));

      // decl-b arrives FIRST with server-normalized args (does not exactly match either JSON),
      // decl-a arrives SECOND with exact args matching decl-a.
      const callSecondFirst = coord2.handleToolCall(
        'read',
        { path: 'b.txt', normalized: true },
        new AbortController().signal,
      );
      const callFirstSecond = coord2.handleToolCall(
        'read',
        { path: 'a.txt' },
        new AbortController().signal,
      );

      stub2.pushFrame({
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
                      { id: 'decl-a', name: 'read', argumentsJson: '{"path":"a.txt"}' },
                      { id: 'decl-b', name: 'read', argumentsJson: '{"path":"b.txt"}' },
                    ],
                  },
                },
                { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_RUNNING' },
                { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_RUNNING' },
              ],
            },
          },
        },
      });

      const ev2 = await p2;
      assert.deepEqual(
        ev2[0]?.toolCalls.map((tc) => ({ id: tc.id, path: tc.arguments.path })),
        [
          { id: 'decl-a', path: 'a.txt' },
          { id: 'decl-b', path: 'b.txt' },
        ],
      );
      assert.deepEqual(coord2.parkedCallIds, ['decl-a', 'decl-b']);

      await coord2.cancel({ skipRpc: true });
      await Promise.allSettled([callSecondFirst, callFirstSecond]);
    }
  });

  it('retires exact resolved sibling step on out-of-order split-batch resume, preserves WAITING fail-closed checks, and waits for RUNNING frames on partial batches', async () => {
    // Subcase A: 2 concurrent RUNNING tools [step 2 (A), step 3 (B)]; B arrives before step 2 RUNNING frame,
    // yields via microSettleMs, resumes (retiring exact step 3 while keeping step 2 RUNNING),
    // server emits step 3 DONE (ignored as retired), then A arrives and yields cleanly on 0 ms fast-path.
    {
      const stub = createStubClient({
        steps: [
          { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
          { type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE' },
          { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_DONE' },
          { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_DONE' },
          {
            type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
            status: 'CORTEX_STEP_STATUS_DONE',
            plannerResponse: { response: 'Split A+B done' },
          },
        ],
      });
      const coordinator = new TurnCoordinator({
        client: stub.client,
        cascadeId: 'cascade-ooo-split-fast',
        baselineStepCount: 0,
        microSettleMs: 15,
        inactivityTimeoutMs: 2_000,
      });

      const p1 = collectEvents(
        coordinator.start({
          items: [{ text: 'Split fast' }],
          modelEnum: 'MODEL_PLACEHOLDER_M18',
        }),
      );
      await stub.streamStarted;
      await new Promise((r) => setTimeout(r, 10));

      stub.pushFrame({
        update: {
          status: 'CASCADE_RUN_STATUS_RUNNING',
          mainTrajectoryUpdate: {
            stepsUpdate: {
              indices: [1, 3],
              steps: [
                {
                  type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                  status: 'CORTEX_STEP_STATUS_DONE',
                  plannerResponse: {
                    toolCalls: [
                      { id: 'id-A', name: 'toolA', argumentsJson: '{}' },
                      { id: 'id-B', name: 'toolB', argumentsJson: '{}' },
                    ],
                  },
                },
                { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_RUNNING' },
              ],
            },
          },
        },
      });
      const callB = coordinator.handleToolCall('toolB', {}, new AbortController().signal);
      const ev1 = await p1;
      assert.deepEqual(
        ev1[0]?.toolCalls.map((tc) => tc.id),
        ['id-B'],
      );

      // Step 2 (A) becomes RUNNING while B is parked
      stub.pushFrame({
        update: {
          status: 'CASCADE_RUN_STATUS_RUNNING',
          mainTrajectoryUpdate: {
            stepsUpdate: {
              indices: [2],
              steps: [{ type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_RUNNING' }],
            },
          },
        },
      });

      // Resume B -> retires exact step 3 (B) while keeping active sibling step 2 (A) RUNNING
      const p2 = collectEvents(
        coordinator.resumeWithToolResults(
          new Map([['id-B', { content: [{ type: 'text', text: 'B ok' }] }]]),
        ),
      );
      await callB;

      // Server emits step 3 (B) -> DONE: ignored as retired, leaving step 2 (A) active and RUNNING!
      stub.pushFrame({
        update: {
          status: 'CASCADE_RUN_STATUS_RUNNING',
          mainTrajectoryUpdate: {
            stepsUpdate: {
              indices: [3],
              steps: [{ type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_DONE' }],
            },
          },
        },
      });

      const callA = coordinator.handleToolCall('toolA', {}, new AbortController().signal);
      const ev2 = await p2;
      assert.equal(ev2.length, 1);
      assert.equal(ev2[0]?.type, 'tool_use');
      assert.deepEqual(
        ev2[0].toolCalls.map((tc) => tc.id),
        ['id-A'],
      );

      const p3 = collectEvents(
        coordinator.resumeWithToolResults(
          new Map([['id-A', { content: [{ type: 'text', text: 'A ok' }] }]]),
        ),
      );
      await callA;
      stub.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });
      const ev3 = await p3;
      assert.equal(ev3.at(-1)?.type, 'done');
    }

    // Subcase B: 3 tools [step 2 (A) RUNNING, step 3 (B) RUNNING, step 4 (C) PENDING];
    // B yields & resumes first (retiring exact step 3 while keeping step 2 RUNNING), step 3 finishes DONE,
    // then A arrives while C is still PENDING -> yields A via microSettleMs, then C yields when dispatched.
    {
      const stub = createStubClient({
        steps: [
          { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
          { type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE' },
          { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_DONE' },
          { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_DONE' },
          { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_DONE' },
          {
            type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
            status: 'CORTEX_STEP_STATUS_DONE',
            plannerResponse: { response: 'Split A+B+C done' },
          },
        ],
      });
      const coordinator = new TurnCoordinator({
        client: stub.client,
        cascadeId: 'cascade-ooo-split-stagger',
        baselineStepCount: 0,
        microSettleMs: 15,
        inactivityTimeoutMs: 2_000,
      });

      const p1 = collectEvents(
        coordinator.start({
          items: [{ text: 'Split stagger' }],
          modelEnum: 'MODEL_PLACEHOLDER_M18',
        }),
      );
      await stub.streamStarted;
      await new Promise((r) => setTimeout(r, 10));

      stub.pushFrame({
        update: {
          status: 'CASCADE_RUN_STATUS_RUNNING',
          mainTrajectoryUpdate: {
            stepsUpdate: {
              indices: [1, 3, 4],
              steps: [
                {
                  type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                  status: 'CORTEX_STEP_STATUS_DONE',
                  plannerResponse: {
                    toolCalls: [
                      { id: 'id-A', name: 'toolA', argumentsJson: '{}' },
                      { id: 'id-B', name: 'toolB', argumentsJson: '{}' },
                      { id: 'id-C', name: 'toolC', argumentsJson: '{}' },
                    ],
                  },
                },
                { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_RUNNING' },
                { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_PENDING' },
              ],
            },
          },
        },
      });
      const callB = coordinator.handleToolCall('toolB', {}, new AbortController().signal);
      const ev1 = await p1;
      assert.deepEqual(
        ev1[0]?.toolCalls.map((tc) => tc.id),
        ['id-B'],
      );

      // Step 2 (A) transitions to RUNNING while B is parked
      stub.pushFrame({
        update: {
          status: 'CASCADE_RUN_STATUS_RUNNING',
          mainTrajectoryUpdate: {
            stepsUpdate: {
              indices: [2],
              steps: [{ type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_RUNNING' }],
            },
          },
        },
      });

      const p2 = collectEvents(
        coordinator.resumeWithToolResults(
          new Map([['id-B', { content: [{ type: 'text', text: 'B ok' }] }]]),
        ),
      );
      await callB;

      // Step 3 (B) transitions to DONE -> ignored as retired; step 2 (A) remains RUNNING while C is PENDING
      stub.pushFrame({
        update: {
          status: 'CASCADE_RUN_STATUS_RUNNING',
          mainTrajectoryUpdate: {
            stepsUpdate: {
              indices: [3],
              steps: [{ type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_DONE' }],
            },
          },
        },
      });

      const callA = coordinator.handleToolCall('toolA', {}, new AbortController().signal);
      const ev2 = await p2;
      assert.deepEqual(
        ev2[0]?.toolCalls.map((tc) => tc.id),
        ['id-A'],
      );

      const p3 = collectEvents(
        coordinator.resumeWithToolResults(
          new Map([['id-A', { content: [{ type: 'text', text: 'A ok' }] }]]),
        ),
      );
      await callA;

      stub.pushFrame({
        update: {
          status: 'CASCADE_RUN_STATUS_RUNNING',
          mainTrajectoryUpdate: {
            stepsUpdate: {
              indices: [4],
              steps: [{ type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_RUNNING' }],
            },
          },
        },
      });
      const callC = coordinator.handleToolCall('toolC', {}, new AbortController().signal);
      const ev3 = await p3;
      assert.deepEqual(
        ev3[0]?.toolCalls.map((tc) => tc.id),
        ['id-C'],
      );

      const p4 = collectEvents(
        coordinator.resumeWithToolResults(
          new Map([['id-C', { content: [{ type: 'text', text: 'C ok' }] }]]),
        ),
      );
      await callC;
      stub.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });
      const ev4 = await p4;
      assert.equal(ev4.at(-1)?.type, 'done');
    }

    // Subcase C: After out-of-order split-batch resume retires step 3 (B), active sibling step 2 (A)
    // remains UNRETIRED so a subsequent CORTEX_STEP_STATUS_WAITING on step 2 still fails closed.
    {
      const stub = createStubClient();
      const coordinator = new TurnCoordinator({
        client: stub.client,
        cascadeId: 'cascade-ooo-split-waiting',
        baselineStepCount: 0,
        microSettleMs: 15,
      });

      const p1 = collectEvents(
        coordinator.start({
          items: [{ text: 'Split waiting' }],
          modelEnum: 'MODEL_PLACEHOLDER_M18',
        }),
      );
      await stub.streamStarted;
      await new Promise((r) => setTimeout(r, 10));

      stub.pushFrame({
        update: {
          status: 'CASCADE_RUN_STATUS_RUNNING',
          mainTrajectoryUpdate: {
            stepsUpdate: {
              indices: [1, 3],
              steps: [
                {
                  type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                  status: 'CORTEX_STEP_STATUS_DONE',
                  plannerResponse: {
                    toolCalls: [
                      { id: 'id-A', name: 'toolA', argumentsJson: '{}' },
                      { id: 'id-B', name: 'toolB', argumentsJson: '{}' },
                    ],
                  },
                },
                { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_RUNNING' },
              ],
            },
          },
        },
      });
      const callB = coordinator.handleToolCall('toolB', {}, new AbortController().signal);
      await p1;

      stub.pushFrame({
        update: {
          status: 'CASCADE_RUN_STATUS_RUNNING',
          mainTrajectoryUpdate: {
            stepsUpdate: {
              indices: [2],
              steps: [{ type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_RUNNING' }],
            },
          },
        },
      });

      const p2 = collectEvents(
        coordinator.resumeWithToolResults(
          new Map([['id-B', { content: [{ type: 'text', text: 'B ok' }] }]]),
        ),
      );
      await callB;

      // Step 2 (A) transitions to WAITING -> must NOT be ignored as stale!
      stub.pushFrame({
        update: {
          status: 'CASCADE_RUN_STATUS_RUNNING',
          mainTrajectoryUpdate: {
            stepsUpdate: {
              indices: [2],
              steps: [{ type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_WAITING' }],
            },
          },
        },
      });

      const ev2 = await p2;
      assert.equal(ev2.length, 1);
      assert.equal(ev2[0]?.type, 'error');
      assert.equal(ev2[0]?.error?.code, 'failed_precondition');
      assert.match(ev2[0]?.error?.message ?? '', /CORTEX_STEP_STATUS_WAITING/);
      assert.equal(stub.cancelCalls.length, 1);
    }

    // Subcase D: Partial arrival when PLANNER_RESPONSE DONE precedes RUNNING frames by > microSettleMs
    // must NOT prematurely split the batch before RUNNING frames arrive.
    {
      const stub = createStubClient({
        steps: [
          { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
          { type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE' },
          { type: 'CORTEX_STEP_TYPE_GENERIC' },
          { type: 'CORTEX_STEP_TYPE_GENERIC' },
        ],
      });
      const coordinator = new TurnCoordinator({
        client: stub.client,
        cascadeId: 'cascade-done-before-running',
        baselineStepCount: 0,
        microSettleMs: 15,
      });

      const p1 = collectEvents(
        coordinator.start({
          items: [{ text: 'DONE before RUNNING' }],
          modelEnum: 'MODEL_PLACEHOLDER_M18',
        }),
      );
      await stub.streamStarted;
      await new Promise((r) => setTimeout(r, 10));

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
                    toolCalls: [
                      { id: 'id-1', name: 't1', argumentsJson: '{}' },
                      { id: 'id-2', name: 't2', argumentsJson: '{}' },
                    ],
                  },
                },
              ],
            },
          },
        },
      });

      const call1 = coordinator.handleToolCall('t1', {}, new AbortController().signal);
      // Wait well past microSettleMs while runningMcpCount is still 0 -> must NOT split t1 alone!
      await new Promise((r) => setTimeout(r, 45));
      assert.deepEqual(coordinator.parkedCallIds, []);

      // Both RUNNING frames + t2 arrive -> yields complete batch [id-1, id-2] together
      stub.pushFrame({
        update: {
          status: 'CASCADE_RUN_STATUS_RUNNING',
          mainTrajectoryUpdate: {
            stepsUpdate: {
              indices: [2, 3],
              steps: [
                { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_RUNNING' },
                { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_RUNNING' },
              ],
            },
          },
        },
      });
      const call2 = coordinator.handleToolCall('t2', {}, new AbortController().signal);

      const ev1 = await p1;
      assert.deepEqual(
        ev1[0]?.toolCalls.map((tc) => tc.id),
        ['id-1', 'id-2'],
      );

      await coordinator.cancel({ skipRpc: true });
      await Promise.allSettled([call1, call2]);
    }
  });

  it('fast-paths all-arrived parallel batch before RUNNING frames and retires by exact toolCallId or pending contiguous offset', async () => {
    // Subcase A: Fast-path yields immediately (0 ms) when ALL remaining expected calls arrive before
    // any RUNNING frame (runningMcpCount === 0), without waiting for microSettleMs.
    {
      const stub = createStubClient({
        steps: [
          { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
          { type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE' },
          { type: 'CORTEX_STEP_TYPE_GENERIC' },
          { type: 'CORTEX_STEP_TYPE_GENERIC' },
        ],
      });
      const coordinator = new TurnCoordinator({
        client: stub.client,
        cascadeId: 'cascade-fast-path-before-running',
        baselineStepCount: 0,
        microSettleMs: 5_000,
      });

      const t0 = Date.now();
      const p1 = collectEvents(
        coordinator.start({
          items: [{ text: 'All calls before RUNNING' }],
          modelEnum: 'MODEL_PLACEHOLDER_M18',
        }),
      );
      await stub.streamStarted;
      await new Promise((r) => setTimeout(r, 10));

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
                    toolCalls: [
                      { id: 'fast-1', name: 't1', argumentsJson: '{}' },
                      { id: 'fast-2', name: 't2', argumentsJson: '{}' },
                    ],
                  },
                },
              ],
            },
          },
        },
      });

      const c2 = coordinator.handleToolCall('t2', {}, new AbortController().signal);
      const c1 = coordinator.handleToolCall('t1', {}, new AbortController().signal);

      const ev1 = await p1;
      assert.ok(Date.now() - t0 < 1_000, 'all-arrived fast path must not wait for 5000ms microSettleMs');
      assert.deepEqual(
        ev1[0]?.toolCalls.map((tc) => tc.id),
        ['fast-1', 'fast-2'],
      );

      await coordinator.cancel({ skipRpc: true });
      await Promise.allSettled([c1, c2]);
    }

    // Subcase F: Non-contiguous CORTEX_STEP_TYPE_MCP_TOOL steps with mcpTool.toolCall.id retire
    // by exact toolCallId (protecting active sibling step 10 even when step 11 is lagging/PENDING).
    {
      const stub = createStubClient();
      const coordinator = new TurnCoordinator({
        client: stub.client,
        cascadeId: 'cascade-mcp-tool-id-retire',
        baselineStepCount: 0,
        microSettleMs: 15,
      });

      const p1 = collectEvents(
        coordinator.start({
          items: [{ text: 'Non-contiguous MCP_TOOL id retirement' }],
          modelEnum: 'MODEL_PLACEHOLDER_M18',
        }),
      );
      await stub.streamStarted;
      await new Promise((r) => setTimeout(r, 10));

      // PLANNER_RESPONSE at 1; non-contiguous steps at 10 (id-A RUNNING) and 11 (id-B PENDING).
      // B arrives first and yields via microSettleMs (while A has not yet arrived over HTTP).
      stub.pushFrame({
        update: {
          status: 'CASCADE_RUN_STATUS_RUNNING',
          mainTrajectoryUpdate: {
            stepsUpdate: {
              indices: [1, 10, 11],
              steps: [
                {
                  type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                  status: 'CORTEX_STEP_STATUS_DONE',
                  plannerResponse: {
                    toolCalls: [
                      { id: 'id-A', name: 'toolA', argumentsJson: '{}' },
                      { id: 'id-B', name: 'toolB', argumentsJson: '{}' },
                    ],
                  },
                },
                {
                  type: 'CORTEX_STEP_TYPE_MCP_TOOL',
                  status: 'CORTEX_STEP_STATUS_RUNNING',
                  mcpTool: { toolCall: { id: 'id-A', name: 'toolA', argumentsJson: '{}' } },
                },
                {
                  type: 'CORTEX_STEP_TYPE_MCP_TOOL',
                  status: 'CORTEX_STEP_STATUS_PENDING',
                  mcpTool: { toolCall: { id: 'id-B', name: 'toolB', argumentsJson: '{}' } },
                },
              ],
            },
          },
        },
      });
      const callB = coordinator.handleToolCall('toolB', {}, new AbortController().signal);
      const ev1 = await p1;
      assert.deepEqual(
        ev1[0]?.toolCalls.map((tc) => tc.id),
        ['id-B'],
      );

      // Resume B -> must retire step 11 (by mcpTool.toolCall.id === 'id-B'), NOT active step 10 (id-A)!
      const p2 = collectEvents(
        coordinator.resumeWithToolResults(
          new Map([['id-B', { content: [{ type: 'text', text: 'B ok' }] }]]),
        ),
      );
      await callB;

      // Step 10 (id-A) enters WAITING -> proves step 10 was NOT falsely retired!
      stub.pushFrame({
        update: {
          status: 'CASCADE_RUN_STATUS_RUNNING',
          mainTrajectoryUpdate: {
            stepsUpdate: {
              indices: [10],
              steps: [
                {
                  type: 'CORTEX_STEP_TYPE_MCP_TOOL',
                  status: 'CORTEX_STEP_STATUS_WAITING',
                  mcpTool: { toolCall: { id: 'id-A', name: 'toolA', argumentsJson: '{}' } },
                },
              ],
            },
          },
        },
      });

      const ev2 = await p2;
      assert.equal(ev2[0]?.type, 'error');
      assert.equal(ev2[0]?.error?.code, 'failed_precondition');
      assert.match(ev2[0]?.error?.message ?? '', /CORTEX_STEP_STATUS_WAITING/);
    }

    // Subcase G: Contiguous split batch where B (step 3) is still PENDING when B resolves while
    // A (step 2) is RUNNING -> pre-retires step 3, leaves step 2 protected for WAITING, and ignores late step 3 RUNNING.
    {
      const stub = createStubClient();
      const coordinator = new TurnCoordinator({
        client: stub.client,
        cascadeId: 'cascade-pending-b-retire',
        baselineStepCount: 0,
        microSettleMs: 15,
      });

      const p1 = collectEvents(
        coordinator.start({
          items: [{ text: 'Pending B split' }],
          modelEnum: 'MODEL_PLACEHOLDER_M18',
        }),
      );
      await stub.streamStarted;
      await new Promise((r) => setTimeout(r, 10));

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
                      { id: 'id-A', name: 'toolA', argumentsJson: '{}' },
                      { id: 'id-B', name: 'toolB', argumentsJson: '{}' },
                    ],
                  },
                },
                { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_RUNNING' },
                { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_PENDING' },
              ],
            },
          },
        },
      });
      const callB = coordinator.handleToolCall('toolB', {}, new AbortController().signal);
      await p1;

      const p2 = collectEvents(
        coordinator.resumeWithToolResults(
          new Map([['id-B', { content: [{ type: 'text', text: 'B ok' }] }]]),
        ),
      );
      await callB;

      // Late RUNNING frame on step 3 (B) is ignored; WAITING on step 2 (A) still fails closed!
      stub.pushFrame({
        update: {
          status: 'CASCADE_RUN_STATUS_RUNNING',
          mainTrajectoryUpdate: {
            stepsUpdate: {
              indices: [3, 2],
              steps: [
                { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_RUNNING' },
                { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_WAITING' },
              ],
            },
          },
        },
      });
      const ev2 = await p2;
      assert.equal(ev2[0]?.type, 'error');
      assert.equal(ev2[0]?.error?.code, 'failed_precondition');
      assert.match(ev2[0]?.error?.message ?? '', /CORTEX_STEP_STATUS_WAITING/);
    }

    // Subcase H: Short-circuit safety — (1) malformed/non-exact short-circuit arriving first cannot steal
    // an exact valid same-name sibling's slot, and (2) a short-circuited PENDING step retires immediately
    // without undercounting active RUNNING siblings.
    {
      // (1) Malformed/non-exact same-name short-circuit arrives before exact valid sibling
      const stub1 = createStubClient({
        steps: [
          { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
          { type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE' },
          { type: 'CORTEX_STEP_TYPE_GENERIC' },
          { type: 'CORTEX_STEP_TYPE_GENERIC' },
        ],
      });
      const coord1 = new TurnCoordinator({
        client: stub1.client,
        cascadeId: 'cascade-sc-no-steal',
        baselineStepCount: 0,
        microSettleMs: 5_000,
      });

      const p1 = collectEvents(
        coord1.start({
          items: [{ text: 'Mixed same-name short-circuit' }],
          modelEnum: 'MODEL_PLACEHOLDER_M18',
        }),
      );
      await stub1.streamStarted;
      await new Promise((r) => setTimeout(r, 10));

      stub1.pushFrame({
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
                      {
                        id: 'valid-call',
                        name: '__pi_agy_call_tool',
                        argumentsJson: '{"name":"read","arguments":{"path":"a.txt"}}',
                      },
                      {
                        id: 'malformed-call',
                        name: '__pi_agy_call_tool',
                        argumentsJson: '{"name":"read","arguments":"not-an-object"}',
                      },
                    ],
                  },
                },
                { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_RUNNING' },
                { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_RUNNING' },
              ],
            },
          },
        },
      });

      // Malformed call short-circuits first with sanitized {} args (does NOT exact-match either JSON)
      coord1.noteShortCircuitedToolCall('__pi_agy_call_tool', {});
      const validCall = coord1.handleToolCall(
        '__pi_agy_call_tool',
        { name: 'read', arguments: { path: 'a.txt' } },
        new AbortController().signal,
      );

      const ev1 = await p1;
      assert.deepEqual(
        ev1[0]?.toolCalls.map((tc) => tc.id),
        ['valid-call'],
      );
      await coord1.cancel({ skipRpc: true });
      await Promise.allSettled([validCall]);

      // (2) Short-circuited PENDING step must NOT undercount 2 active RUNNING siblings
      const stub2 = createStubClient({
        steps: [
          { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
          { type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE' },
          { type: 'CORTEX_STEP_TYPE_GENERIC' },
          { type: 'CORTEX_STEP_TYPE_GENERIC' },
          { type: 'CORTEX_STEP_TYPE_GENERIC' },
        ],
      });
      const coord2 = new TurnCoordinator({
        client: stub2.client,
        cascadeId: 'cascade-sc-pending-no-undercount',
        baselineStepCount: 0,
        microSettleMs: 15,
      });

      const p2 = collectEvents(
        coord2.start({
          items: [{ text: 'Two running + one pending short-circuit' }],
          modelEnum: 'MODEL_PLACEHOLDER_M18',
        }),
      );
      await stub2.streamStarted;
      await new Promise((r) => setTimeout(r, 10));

      stub2.pushFrame({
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
                      { id: 'v1', name: 'tool1', argumentsJson: '{}' },
                      { id: 'v2', name: 'tool2', argumentsJson: '{}' },
                      { id: 'bad3', name: 'forbidden', argumentsJson: '{}' },
                    ],
                  },
                },
                { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_RUNNING' },
                { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_RUNNING' },
                { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_PENDING' },
              ],
            },
          },
        },
      });

      // Short-circuit PENDING step 4 -> must retire step 4 without decrementing runningMcpCount (stays 2)
      coord2.noteShortCircuitedToolCall('forbidden', {});
      const call1 = coord2.handleToolCall('tool1', {}, new AbortController().signal);
      await new Promise((r) => setTimeout(r, 45));
      assert.deepEqual(
        coord2.parkedCallIds,
        [],
        'must NOT prematurely split v1 away from RUNNING sibling v2 when PENDING step 4 was short-circuited',
      );

      const call2 = coord2.handleToolCall('tool2', {}, new AbortController().signal);
      const ev2 = await p2;
      assert.deepEqual(
        ev2[0]?.toolCalls.map((tc) => tc.id),
        ['v1', 'v2'],
      );
      await coord2.cancel({ skipRpc: true });
      await Promise.allSettled([call1, call2]);
    }
  });

  it('prevents deferred short-circuit double-counting, partial-yield slot stealing, cross-round leaks, and non-contiguous over-retirement', async () => {
    // 1. Terminal non-exact short-circuit + 2 RUNNING valid siblings + 1 PENDING:
    //    must NOT double-count deferred short-circuit, split tc0 from tc1, or steal tc1's slot/step.
    {
      const stub = createStubClient({
        steps: [
          { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
          { type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE' },
          { type: 'CORTEX_STEP_TYPE_GENERIC' },
          { type: 'CORTEX_STEP_TYPE_GENERIC' },
          { type: 'CORTEX_STEP_TYPE_GENERIC' },
          { type: 'CORTEX_STEP_TYPE_GENERIC' },
        ],
      });
      const coordinator = new TurnCoordinator({
        client: stub.client,
        cascadeId: 'cascade-sc-terminal-no-split',
        baselineStepCount: 0,
        microSettleMs: 15,
      });

      const p1 = collectEvents(
        coordinator.start({
          items: [{ text: 'Terminal deferred SC with 2 RUNNING + 1 PENDING' }],
          modelEnum: 'MODEL_PLACEHOLDER_M18',
        }),
      );
      await stub.streamStarted;
      await new Promise((r) => setTimeout(r, 10));

      stub.pushFrame({
        update: {
          status: 'CASCADE_RUN_STATUS_RUNNING',
          mainTrajectoryUpdate: {
            stepsUpdate: {
              indices: [1, 2, 3, 4, 5],
              steps: [
                {
                  type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                  status: 'CORTEX_STEP_STATUS_DONE',
                  plannerResponse: {
                    toolCalls: [
                      { id: 'tc0', name: 'call_tool', argumentsJson: '{"n":0}' },
                      { id: 'tc1', name: 'call_tool', argumentsJson: '{"n":1}' },
                      { id: 'tc-sc', name: 'call_tool', argumentsJson: '{"n":"bad"}' },
                      { id: 'tc2', name: 'other', argumentsJson: '{"n":2}' },
                    ],
                  },
                },
                { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_RUNNING' },
                { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_RUNNING' },
                { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_DONE' },
                { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_PENDING' },
              ],
            },
          },
        },
      });

      // Non-exact short-circuit stays deferred; step 4 is already DONE so runningMcpCount === 2.
      coordinator.noteShortCircuitedToolCall('call_tool', {});
      const c0 = coordinator.handleToolCall('call_tool', { n: 0 }, new AbortController().signal);
      await new Promise((r) => setTimeout(r, 45));
      assert.deepEqual(
        coordinator.parkedCallIds,
        [],
        'tc0 must wait for RUNNING sibling tc1 instead of double-counting terminal deferred short-circuit',
      );

      const c1 = coordinator.handleToolCall('call_tool', { n: 1 }, new AbortController().signal);
      const ev1 = await p1;
      assert.deepEqual(
        ev1[0]?.toolCalls.map((tc) => tc.id),
        ['tc0', 'tc1'],
      );
      await coordinator.cancel({ skipRpc: true });
      await Promise.allSettled([c0, c1]);
    }

    // 2. Non-exact short-circuit arriving while a sibling is parked must NOT leak into Round 2.
    {
      const stub = createStubClient({
        steps: [
          { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
          { type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE' },
          { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_DONE' },
          { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_DONE' },
          { type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE' },
          { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_DONE' },
          {
            type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
            status: 'CORTEX_STEP_STATUS_DONE',
            plannerResponse: { response: 'Round 2 completed cleanly' },
          },
        ],
      });
      const coordinator = new TurnCoordinator({
        client: stub.client,
        cascadeId: 'cascade-sc-no-cross-round-leak',
        baselineStepCount: 0,
        microSettleMs: 15,
      });

      const p1 = collectEvents(
        coordinator.start({
          items: [{ text: 'Round 1 parked + deferred SC into Round 2' }],
          modelEnum: 'MODEL_PLACEHOLDER_M18',
        }),
      );
      await stub.streamStarted;
      await new Promise((r) => setTimeout(r, 10));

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
                      { id: 'r1-ok', name: 'call_tool', argumentsJson: '{"n":1}' },
                      { id: 'r1-bad', name: 'call_tool', argumentsJson: '{"n":"bad"}' },
                    ],
                  },
                },
                { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_RUNNING' },
                { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_PENDING' },
              ],
            },
          },
        },
      });
      const r1Call = coordinator.handleToolCall('call_tool', { n: 1 }, new AbortController().signal);
      const ev1 = await p1;
      assert.deepEqual(
        ev1[0]?.toolCalls.map((tc) => tc.id),
        ['r1-ok'],
      );

      // While r1-ok is parked, r1-bad short-circuits with sanitized non-exact {} args
      coordinator.noteShortCircuitedToolCall('call_tool', {});

      // Resume r1-ok -> drains Round-1 deferred short-circuit and clears round state
      const p2 = collectEvents(
        coordinator.resumeWithToolResults(
          new Map([['r1-ok', { content: [{ type: 'text', text: 'r1 ok' }] }]]),
        ),
      );
      await r1Call;

      // Round 2 plans a valid same-name call_tool -> must yield normally (NOT consumed by Round-1 SC!)
      stub.pushFrame({
        update: {
          status: 'CASCADE_RUN_STATUS_RUNNING',
          mainTrajectoryUpdate: {
            stepsUpdate: {
              indices: [4, 5],
              steps: [
                {
                  type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                  status: 'CORTEX_STEP_STATUS_DONE',
                  plannerResponse: {
                    toolCalls: [{ id: 'r2-ok', name: 'call_tool', argumentsJson: '{"n":2}' }],
                  },
                },
                { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_RUNNING' },
              ],
            },
          },
        },
      });
      const r2Call = coordinator.handleToolCall('call_tool', { n: 2 }, new AbortController().signal);
      const ev2 = await p2;
      assert.equal(ev2.length, 1);
      assert.equal(ev2[0]?.type, 'tool_use');
      assert.deepEqual(
        ev2[0].toolCalls.map((tc) => tc.id),
        ['r2-ok'],
      );

      const p3 = collectEvents(
        coordinator.resumeWithToolResults(
          new Map([['r2-ok', { content: [{ type: 'text', text: 'r2 ok' }] }]]),
        ),
      );
      await r2Call;
      stub.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });
      const ev3 = await p3;
      assert.equal(ev3.at(-1)?.type, 'done');
    }

    // 3. Intervening non-tool step (non-contiguous GENERIC layout without mcpTool.toolCall.id):
    //    resolving id-B (step 4, terminal DONE) must NOT use contiguous offset (1+1+1=3) to retire active step 3 (id-A)!
    {
      const stub = createStubClient();
      const coordinator = new TurnCoordinator({
        client: stub.client,
        cascadeId: 'cascade-intervening-non-tool',
        baselineStepCount: 0,
        microSettleMs: 15,
      });

      const p1 = collectEvents(
        coordinator.start({
          items: [{ text: 'Intervening non-tool step' }],
          modelEnum: 'MODEL_PLACEHOLDER_M18',
        }),
      );
      await stub.streamStarted;
      await new Promise((r) => setTimeout(r, 10));

      // Step 1 = PLANNER_RESPONSE([id-A, id-B]), Step 2 = intervening non-tool step,
      // Step 3 = GENERIC (id-A, RUNNING), Step 4 = GENERIC (id-B, RUNNING).
      stub.pushFrame({
        update: {
          status: 'CASCADE_RUN_STATUS_RUNNING',
          mainTrajectoryUpdate: {
            stepsUpdate: {
              indices: [1, 2, 4],
              steps: [
                {
                  type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                  status: 'CORTEX_STEP_STATUS_DONE',
                  plannerResponse: {
                    toolCalls: [
                      { id: 'id-A', name: 'toolA', argumentsJson: '{}' },
                      { id: 'id-B', name: 'toolB', argumentsJson: '{}' },
                    ],
                  },
                },
                { type: 'CORTEX_STEP_TYPE_CHECKPOINT', status: 'CORTEX_STEP_STATUS_DONE' },
                { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_RUNNING' },
              ],
            },
          },
        },
      });
      const callB = coordinator.handleToolCall('toolB', {}, new AbortController().signal);
      await p1;

      // While B is parked, step 3 (id-A) becomes RUNNING and step 4 (id-B) completes DONE.
      stub.pushFrame({
        update: {
          status: 'CASCADE_RUN_STATUS_RUNNING',
          mainTrajectoryUpdate: {
            stepsUpdate: {
              indices: [3, 4],
              steps: [
                { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_RUNNING' },
                { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_DONE' },
              ],
            },
          },
        },
      });

      // Resume B -> contiguousLayout is false (step 2 is non-tool and step 4 > 1+2);
      // step 4 terminal credit satisfies B so step 3 (id-A) stays UNRETIRED!
      const p2 = collectEvents(
        coordinator.resumeWithToolResults(
          new Map([['id-B', { content: [{ type: 'text', text: 'B ok' }] }]]),
        ),
      );
      await callB;

      // Step 3 (id-A) enters WAITING -> must fail closed (proving step 3 was NOT falsely retired!).
      stub.pushFrame({
        update: {
          status: 'CASCADE_RUN_STATUS_RUNNING',
          mainTrajectoryUpdate: {
            stepsUpdate: {
              indices: [3],
              steps: [{ type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_WAITING' }],
            },
          },
        },
      });
      const ev2 = await p2;
      assert.equal(ev2[0]?.type, 'error');
      assert.equal(ev2[0]?.error?.code, 'failed_precondition');
      assert.match(ev2[0]?.error?.message ?? '', /CORTEX_STEP_STATUS_WAITING/);
    }

    // 4. Non-contiguous unarrived short-circuit in #unretiredShortCircuits must NOT undercount
    //    2 active RUNNING valid siblings in #getRunningMcpCount().
    {
      const stub = createStubClient({
        steps: [
          { type: 'CORTEX_STEP_TYPE_USER_INPUT' },
          { type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE' },
          { type: 'CORTEX_STEP_TYPE_CHECKPOINT' },
          { type: 'CORTEX_STEP_TYPE_GENERIC' },
          { type: 'CORTEX_STEP_TYPE_GENERIC' },
          { type: 'CORTEX_STEP_TYPE_GENERIC' },
        ],
      });
      const coordinator = new TurnCoordinator({
        client: stub.client,
        cascadeId: 'cascade-noncontig-sc-no-undercount',
        baselineStepCount: 0,
        microSettleMs: 15,
      });

      const p1 = collectEvents(
        coordinator.start({
          items: [{ text: 'Non-contiguous unarrived SC' }],
          modelEnum: 'MODEL_PLACEHOLDER_M18',
        }),
      );
      await stub.streamStarted;
      await new Promise((r) => setTimeout(r, 10));

      // Non-contiguous layout: step 2 is non-tool, steps 3 & 4 are RUNNING valid siblings,
      // step 5 (forbidden) has not streamed yet -> short-circuit lands in #unretiredShortCircuits.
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
                      { id: 'nc-1', name: 'tool1', argumentsJson: '{}' },
                      { id: 'nc-2', name: 'tool2', argumentsJson: '{}' },
                      { id: 'nc-bad', name: 'forbidden', argumentsJson: '{}' },
                    ],
                  },
                },
                { type: 'CORTEX_STEP_TYPE_CHECKPOINT', status: 'CORTEX_STEP_STATUS_DONE' },
                { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_RUNNING' },
                { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_RUNNING' },
              ],
            },
          },
        },
      });

      coordinator.noteShortCircuitedToolCall('forbidden', {});
      const c1 = coordinator.handleToolCall('tool1', {}, new AbortController().signal);
      await new Promise((r) => setTimeout(r, 45));
      assert.deepEqual(
        coordinator.parkedCallIds,
        [],
        'unarrived non-contiguous short-circuit must NOT undercount active RUNNING siblings nc-1 & nc-2',
      );

      const c2 = coordinator.handleToolCall('tool2', {}, new AbortController().signal);
      const ev1 = await p1;
      assert.deepEqual(
        ev1[0]?.toolCalls.map((tc) => tc.id),
        ['nc-1', 'nc-2'],
      );
      await coordinator.cancel({ skipRpc: true });
      await Promise.allSettled([c1, c2]);
    }

    // 5. Unobserved non-contiguous short-circuit in #unretiredShortCircuits must NOT over-retire
    //    an active valid sibling step when Batch 1 resolves (preserving both running count and WAITING).
    {
      const stub = createStubClient();
      const coordinator = new TurnCoordinator({
        client: stub.client,
        cascadeId: 'cascade-noncontig-sc-no-overretire',
        baselineStepCount: 0,
        microSettleMs: 15,
      });

      const p1 = collectEvents(
        coordinator.start({
          items: [{ text: 'Non-contiguous unobserved SC on resume' }],
          modelEnum: 'MODEL_PLACEHOLDER_M18',
        }),
      );
      await stub.streamStarted;
      await new Promise((r) => setTimeout(r, 10));

      // Non-contiguous layout: step 2 is non-tool, step 3 (id-0) RUNNING, step 4 (id-1, short-circuited)
      // unstreamed, step 5 (id-2) PENDING -> Batch 1 yields id-0.
      stub.pushFrame({
        update: {
          status: 'CASCADE_RUN_STATUS_RUNNING',
          mainTrajectoryUpdate: {
            stepsUpdate: {
              indices: [1, 2, 3, 6],
              steps: [
                {
                  type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                  status: 'CORTEX_STEP_STATUS_DONE',
                  plannerResponse: {
                    toolCalls: [
                      { id: 'id-0', name: 't0', argumentsJson: '{}' },
                      { id: 'id-1', name: 'forbidden', argumentsJson: '{}' },
                      { id: 'id-2', name: 't2', argumentsJson: '{}' },
                      { id: 'id-3', name: 't3', argumentsJson: '{}' },
                    ],
                  },
                },
                { type: 'CORTEX_STEP_TYPE_CHECKPOINT', status: 'CORTEX_STEP_STATUS_DONE' },
                { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_RUNNING' },
                { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_PENDING' },
              ],
            },
          },
        },
      });
      const c0 = coordinator.handleToolCall('t0', {}, new AbortController().signal);
      await p1;

      // While id-0 is parked: id-1 short-circuits (step 4 never streamed) and step 5 (id-2) goes RUNNING.
      coordinator.noteShortCircuitedToolCall('forbidden', {});
      stub.pushFrame({
        update: {
          status: 'CASCADE_RUN_STATUS_RUNNING',
          mainTrajectoryUpdate: {
            stepsUpdate: {
              indices: [5],
              steps: [{ type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_RUNNING' }],
            },
          },
        },
      });

      // Resume id-0 -> retires step 3 only; MUST NOT over-retire active sibling step 5!
      const p2 = collectEvents(
        coordinator.resumeWithToolResults(
          new Map([['id-0', { content: [{ type: 'text', text: '0 ok' }] }]]),
        ),
      );
      await c0;

      // Step 5 (id-2) transitions to WAITING -> proves step 5 stayed UNRETIRED!
      stub.pushFrame({
        update: {
          status: 'CASCADE_RUN_STATUS_RUNNING',
          mainTrajectoryUpdate: {
            stepsUpdate: {
              indices: [5],
              steps: [{ type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_WAITING' }],
            },
          },
        },
      });
      const ev2 = await p2;
      assert.equal(ev2[0]?.type, 'error');
      assert.equal(ev2[0]?.error?.code, 'failed_precondition');
      assert.match(ev2[0]?.error?.message ?? '', /CORTEX_STEP_STATUS_WAITING/);
    }

    // 6. Sticky non-contiguous layout detection: once an out-of-range step (> P + toolCount) is
    //    observed and retired in Batch 1 (with intervening step 2 omitted from sparse deltas),
    //    Batch 2 MUST NOT flip back to contiguous offset retirement and retire active sibling step 3.
    {
      const stub = createStubClient();
      const coordinator = new TurnCoordinator({
        client: stub.client,
        cascadeId: 'cascade-sticky-noncontig',
        baselineStepCount: 0,
        microSettleMs: 15,
      });

      const p1 = collectEvents(
        coordinator.start({
          items: [{ text: 'Sticky non-contiguous across batches' }],
          modelEnum: 'MODEL_PLACEHOLDER_M18',
        }),
      );
      await stub.streamStarted;
      await new Promise((r) => setTimeout(r, 10));

      // Step 1 = PLANNER(3 tools: A, B, C; maxExpectedIdx = 4). Intervening step 2 omitted from sparse delta!
      // Actual steps: 3 (A), 4 (B), 5 (C, > 4!). Batch 1 yields & resumes C (retiring step 5).
      stub.pushFrame({
        update: {
          status: 'CASCADE_RUN_STATUS_RUNNING',
          mainTrajectoryUpdate: {
            stepsUpdate: {
              indices: [1, 5],
              steps: [
                {
                  type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                  status: 'CORTEX_STEP_STATUS_DONE',
                  plannerResponse: {
                    toolCalls: [
                      { id: 'id-A', name: 'toolA', argumentsJson: '{}' },
                      { id: 'id-B', name: 'toolB', argumentsJson: '{}' },
                      { id: 'id-C', name: 'toolC', argumentsJson: '{}' },
                    ],
                  },
                },
                { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_RUNNING' },
              ],
            },
          },
        },
      });
      const cC = coordinator.handleToolCall('toolC', {}, new AbortController().signal);
      await p1;

      const p2 = collectEvents(
        coordinator.resumeWithToolResults(
          new Map([['id-C', { content: [{ type: 'text', text: 'C ok' }] }]]),
        ),
      );
      await cC;

      // Batch 2: step 4 (B) goes RUNNING and yields, then step 3 (A) goes RUNNING and step 4 completes DONE.
      stub.pushFrame({
        update: {
          status: 'CASCADE_RUN_STATUS_RUNNING',
          mainTrajectoryUpdate: {
            stepsUpdate: {
              indices: [4],
              steps: [{ type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_RUNNING' }],
            },
          },
        },
      });
      const cB = coordinator.handleToolCall('toolB', {}, new AbortController().signal);
      await p2;

      stub.pushFrame({
        update: {
          status: 'CASCADE_RUN_STATUS_RUNNING',
          mainTrajectoryUpdate: {
            stepsUpdate: {
              indices: [3, 4],
              steps: [
                { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_RUNNING' },
                { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_DONE' },
              ],
            },
          },
        },
      });

      // Resume B -> layout MUST remain non-contiguous (sticky #maxObservedMcpStepInRound = 5 > 4),
      // so terminal step 4 satisfies B and active sibling step 3 (A) is NOT retired via 1+1+1=3!
      const p3 = collectEvents(
        coordinator.resumeWithToolResults(
          new Map([['id-B', { content: [{ type: 'text', text: 'B ok' }] }]]),
        ),
      );
      await cB;

      stub.pushFrame({
        update: {
          status: 'CASCADE_RUN_STATUS_RUNNING',
          mainTrajectoryUpdate: {
            stepsUpdate: {
              indices: [3],
              steps: [{ type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_WAITING' }],
            },
          },
        },
      });
      const ev3 = await p3;
      assert.equal(ev3[0]?.type, 'error');
      assert.equal(ev3[0]?.error?.code, 'failed_precondition');
      assert.match(ev3[0]?.error?.message ?? '', /CORTEX_STEP_STATUS_WAITING/);
    }
  });

  it('cancelAndSettle() observes CASCADE_RUN_STATUS_IDLE and returns real server step/meta counts, and times out cleanly when IDLE never arrives', async () => {
    // 1. Happy path: cancelAndSettle() keeps stream open until IDLE, then fetches steps + metadata
    {
      const steps = [
        { type: 'CORTEX_STEP_TYPE_USER_INPUT', status: 'CORTEX_STEP_STATUS_DONE' },
        {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_CANCELED',
          plannerResponse: { response: 'partial' },
        },
      ];
      const stub = createStubClient({
        steps,
        async getCascadeTrajectoryGeneratorMetadata() {
          return {
            generatorMetadata: [{ chatModel: { usage: { inputTokens: 100, outputTokens: 0 } } }],
          };
        },
        async cancelCascadeInvocation() {
          queueMicrotask(() => {
            stub.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_CANCELING' } });
            stub.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });
          });
          return {};
        },
      });
      const coordinator = new TurnCoordinator({
        client: stub.client,
        cascadeId: 'cas-cancel-settle',
        baselineStepCount: 0,
        baselineMetaCount: 0,
        settleCancelOnAbort: true,
      });

      const ac = new AbortController();
      const eventsPromise = collectEvents(
        coordinator.start({
          items: [{ text: 'hello' }],
          modelEnum: 'MODEL_M18',
          signal: ac.signal,
        }),
      );
      await stub.streamStarted;
      stub.pushFrame({
        update: {
          status: 'CASCADE_RUN_STATUS_RUNNING',
          mainTrajectoryUpdate: {
            stepsUpdate: {
              indices: [0, 1],
              steps: [
                { type: 'CORTEX_STEP_TYPE_USER_INPUT', status: 'CORTEX_STEP_STATUS_DONE' },
                {
                  type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                  status: 'CORTEX_STEP_STATUS_GENERATING',
                  plannerResponse: { response: 'partial' },
                },
              ],
            },
          },
        },
      });
      await new Promise((r) => setTimeout(r, 15));
      ac.abort(new Error('user escape'));

      const events = await eventsPromise;
      assert.equal(events.at(-1)?.type, 'error');
      assert.equal(events.at(-1)?.error?.code, 'canceled');

      const settled = await coordinator.cancelAndSettle();
      assert.deepEqual(settled, {
        settledIdle: true,
        finalStepCount: 2,
        finalMetaCount: 1,
        lastStepType: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
        lastStepStatus: 'CORTEX_STEP_STATUS_CANCELED',
        deltaSteps: steps,
      });
      assert.equal(stub.cancelCalls.length, 1);
      assert.equal(stub.isStreamAborted, true);
    }

    // 2. Timeout path: stream never emits IDLE -> resolves { settledIdle: false } cleanly without throwing
    //    AND still finishes awaiting the in-flight CancelCascadeInvocation RPC before returning.
    {
      let cancelRpcCompleted = false;
      const stub = createStubClient({
        steps: [],
        async cancelCascadeInvocation() {
          await new Promise((r) => setTimeout(r, 80));
          cancelRpcCompleted = true;
          return {};
        },
      });
      const coordinator = new TurnCoordinator({
        client: stub.client,
        cascadeId: 'cas-cancel-timeout',
        baselineStepCount: 0,
        baselineMetaCount: 0,
        cancelTimeoutMs: 500,
      });

      const eventsPromise = collectEvents(
        coordinator.start({
          items: [{ text: 'hang' }],
          modelEnum: 'MODEL_M18',
        }),
      );
      await stub.streamStarted;
      stub.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_RUNNING' } });
      await new Promise((r) => setTimeout(r, 15));

      const settled = await coordinator.cancelAndSettle({ timeoutMs: 30 });
      const events = await eventsPromise;
      assert.equal(events.at(-1)?.type, 'error');
      assert.equal(events.at(-1)?.error?.code, 'canceled');
      assert.deepEqual(settled, { settledIdle: false });
      assert.equal(
        cancelRpcCompleted,
        true,
        'cancelAndSettle() must await bounded CancelCascadeInvocation RPC even after settle timeout/EOF',
      );
      assert.equal(stub.isStreamAborted, true);
    }
  });

  it('ignores prior turn RUNNING -> CANCELING -> IDLE overlap frames during start() without false malformed_response', async () => {
    const steps = [
      { type: 'CORTEX_STEP_TYPE_USER_INPUT', status: 'CORTEX_STEP_STATUS_DONE' },
      { type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE', status: 'CORTEX_STEP_STATUS_DONE' },
      { type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_CANCELED' },
      { type: 'CORTEX_STEP_TYPE_USER_INPUT', status: 'CORTEX_STEP_STATUS_DONE' },
      {
        type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
        status: 'CORTEX_STEP_STATUS_DONE',
        plannerResponse: { response: 'EDGE1B_OK' },
      },
    ];
    const stub = createStubClient({
      manualOpen: true,
      steps,
      async getCascadeTrajectoryGeneratorMetadata() {
        return {
          generatorMetadata: [
            { chatModel: { usage: { inputTokens: 80, outputTokens: 10 } } },
            { chatModel: { usage: { inputTokens: 120, outputTokens: 15 } } },
          ],
        };
      },
      async sendUserCascadeMessage() {
        // Simulate Edge 1b: prior turn's RUNNING -> CANCELING (with step 2) -> IDLE
        // arrives right after SendUserCascadeMessage starts, followed by the new turn.
        stub.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_RUNNING' } });
        stub.pushFrame({
          update: {
            status: 'CASCADE_RUN_STATUS_CANCELING',
            mainTrajectoryUpdate: {
              stepsUpdate: {
                indices: [2],
                steps: [{ type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_CANCELED' }],
              },
            },
          },
        });
        stub.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });
        setTimeout(() => {
          stub.pushFrame({
            update: {
              status: 'CASCADE_RUN_STATUS_RUNNING',
              mainTrajectoryUpdate: {
                stepsUpdate: {
                  indices: [3, 4],
                  steps: [
                    { type: 'CORTEX_STEP_TYPE_USER_INPUT', status: 'CORTEX_STEP_STATUS_DONE' },
                    {
                      type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                      status: 'CORTEX_STEP_STATUS_DONE',
                      plannerResponse: { response: 'EDGE1B_OK' },
                    },
                  ],
                },
              },
            },
          });
          stub.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });
        }, 15);
        return {};
      },
    });

    // Baseline is 2 (simulating even the worst case where step 2 >= baselineStepCount arrives on CANCELING)
    const coordinator = new TurnCoordinator({
      client: stub.client,
      cascadeId: 'cas-edge1b',
      baselineStepCount: 2,
      baselineMetaCount: 1,
    });

    const eventsPromise = collectEvents(
      coordinator.start({
        items: [{ text: 'continue' }],
        modelEnum: 'MODEL_M18',
      }),
    );
    await stub.streamStarted;
    // Also emit a pre-open stale RUNNING snapshot carrying stepIndex >= baselineStepCount before onOpen resolves
    stub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [2],
            steps: [{ type: 'CORTEX_STEP_TYPE_GENERIC', status: 'CORTEX_STEP_STATUS_RUNNING' }],
          },
        },
      },
    });
    stub.openStream();

    const events = await eventsPromise;
    assert.equal(events.some((e) => e.type === 'error'), false);
    const done = events.find((e) => e.type === 'done');
    assert.ok(done);
    assert.equal(done.finalStepCount, 5);
    assert.equal(done.finalMetaCount, 2);
    const text = events
      .filter((e) => e.type === 'text_delta')
      .map((e) => e.delta)
      .join('');
    assert.equal(text, 'EDGE1B_OK');
  });

  it('settles promptly when an external CANCELING -> IDLE arrives after steps beyond baselineStepCount', async () => {
    const steps = [
      { type: 'CORTEX_STEP_TYPE_USER_INPUT', status: 'CORTEX_STEP_STATUS_DONE' },
      {
        type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
        status: 'CORTEX_STEP_STATUS_CANCELED',
        plannerResponse: { response: 'partial before external cancel' },
      },
    ];
    const stub = createStubClient({
      steps,
      async getCascadeTrajectoryGeneratorMetadata() {
        return {
          generatorMetadata: [{ chatModel: { usage: { inputTokens: 40, outputTokens: 5 } } }],
        };
      },
    });
    const coordinator = new TurnCoordinator({
      client: stub.client,
      cascadeId: 'cas-ext-cancel',
      baselineStepCount: 0,
      baselineMetaCount: 0,
      inactivityTimeoutMs: 5_000,
    });

    const t0 = Date.now();
    const eventsPromise = collectEvents(
      coordinator.start({
        items: [{ text: 'hello' }],
        modelEnum: 'MODEL_M18',
      }),
    );
    await stub.streamStarted;
    stub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [0, 1],
            steps: [
              { type: 'CORTEX_STEP_TYPE_USER_INPUT', status: 'CORTEX_STEP_STATUS_DONE' },
              {
                type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                status: 'CORTEX_STEP_STATUS_GENERATING',
                plannerResponse: { response: 'partial before external cancel' },
              },
            ],
          },
        },
      },
    });
    stub.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_CANCELING' } });
    stub.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });

    const events = await eventsPromise;
    assert.ok(Date.now() - t0 < 1_000, 'external CANCELING -> IDLE after new steps must not hang until inactivityTimeoutMs');
    assert.equal(events.some((e) => e.type === 'done'), true);
  });

  it('exposes activePlannerStepIndex, phaseMetaWatermark, and settledDeltaSteps on single-round turns without changing TurnEvent done shape', async () => {
    const historicalSteps = [
      { type: 'CORTEX_STEP_TYPE_USER_INPUT', status: 'CORTEX_STEP_STATUS_DONE' },
      {
        type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
        status: 'CORTEX_STEP_STATUS_DONE',
        plannerResponse: { response: 'prior reply' },
      },
    ];
    const deltaSteps = [
      { type: 'CORTEX_STEP_TYPE_USER_INPUT', status: 'CORTEX_STEP_STATUS_DONE' },
      {
        type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
        status: 'CORTEX_STEP_STATUS_DONE',
        plannerResponse: { response: 'single round answer', stopReason: 'STOP_REASON_STOP_PATTERN' },
      },
    ];
    const stub = createStubClient({
      steps: [...historicalSteps, ...deltaSteps],
      async getCascadeTrajectoryGeneratorMetadata() {
        return {
          generatorMetadata: [
            { chatModel: { usage: { inputTokens: 10, outputTokens: 5 } } },
            { chatModel: { usage: { inputTokens: 50, outputTokens: 12 } } },
          ],
        };
      },
    });

    const coordinator = new TurnCoordinator({
      client: stub.client,
      cascadeId: 'cas-single-contract',
      baselineStepCount: 2,
      baselineMetaCount: 1,
    });

    // Pre-start defaults
    assert.equal(coordinator.activePlannerStepIndex, -1);
    assert.equal(coordinator.phaseMetaWatermark, 1);
    assert.equal(coordinator.settledDeltaSteps, undefined);

    const eventsPromise = collectEvents(
      coordinator.start({
        items: [{ text: 'hello' }],
        modelEnum: 'MODEL_M18',
      }),
    );
    await stub.streamStarted;
    stub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [2, 3],
            steps: deltaSteps,
          },
        },
      },
    });
    stub.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });

    const events = await eventsPromise;
    const done = events.find((e) => e.type === 'done');
    assert.ok(done);
    assert.deepEqual(Object.keys(done).sort(), [
      'finalMetaCount',
      'finalStepCount',
      'stopReason',
      'type',
      'usage',
    ]);
    assert.equal(done.finalStepCount, 4);
    assert.equal(done.finalMetaCount, 2);

    assert.equal(coordinator.activePlannerStepIndex, 3);
    assert.equal(coordinator.phaseMetaWatermark, 2);
    assert.deepEqual(coordinator.settledDeltaSteps, deltaSteps);
    assert.equal(stub.stepRequests.length, 1);
  });

  it('tracks activePlannerStepIndex, phaseMetaWatermark, and settledDeltaSteps across multi-round tool turns', async () => {
    const historicalSteps = [
      { type: 'CORTEX_STEP_TYPE_USER_INPUT', status: 'CORTEX_STEP_STATUS_DONE' },
      {
        type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
        status: 'CORTEX_STEP_STATUS_DONE',
        plannerResponse: { response: 'turn 0' },
      },
    ];
    const turnDeltaSteps = [
      { type: 'CORTEX_STEP_TYPE_USER_INPUT', status: 'CORTEX_STEP_STATUS_DONE' }, // 2
      {
        type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
        status: 'CORTEX_STEP_STATUS_DONE',
        plannerResponse: {
          response: 'calling tool a',
          toolCalls: [{ id: 'tc-r1', name: 'tool_a', argumentsJson: '{"x":1}' }],
        },
      }, // 3
      {
        type: 'CORTEX_STEP_TYPE_MCP_TOOL',
        status: 'CORTEX_STEP_STATUS_DONE',
        mcpTool: { toolCall: { id: 'tc-r1', name: 'tool_a', argumentsJson: '{"x":1}' } },
      }, // 4
      {
        type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
        status: 'CORTEX_STEP_STATUS_DONE',
        plannerResponse: {
          response: 'calling tool b',
          toolCalls: [{ id: 'tc-r2', name: 'tool_b', argumentsJson: '{"y":2}' }],
        },
      }, // 5
      {
        type: 'CORTEX_STEP_TYPE_MCP_TOOL',
        status: 'CORTEX_STEP_STATUS_DONE',
        mcpTool: { toolCall: { id: 'tc-r2', name: 'tool_b', argumentsJson: '{"y":2}' } },
      }, // 6
      {
        type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
        status: 'CORTEX_STEP_STATUS_DONE',
        plannerResponse: { response: 'all done', stopReason: 'STOP_REASON_STOP_PATTERN' },
      }, // 7
    ];

    const metaEntries = [{ chatModel: { usage: { inputTokens: 10, outputTokens: 2 } } }];
    const stub = createStubClient({
      steps: [...historicalSteps, ...turnDeltaSteps],
      async getCascadeTrajectoryGeneratorMetadata() {
        return { generatorMetadata: [...metaEntries] };
      },
    });

    const coordinator = new TurnCoordinator({
      client: stub.client,
      cascadeId: 'cas-multi-contract',
      baselineStepCount: 2,
      baselineMetaCount: 1,
    });

    // Round 1
    const r1Promise = collectEvents(
      coordinator.start({
        items: [{ text: 'run two rounds' }],
        modelEnum: 'MODEL_M18',
      }),
    );
    await stub.streamStarted;
    metaEntries.push({ chatModel: { usage: { inputTokens: 100, outputTokens: 15 } } });
    stub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [2, 3, 4],
            steps: [
              turnDeltaSteps[0],
              turnDeltaSteps[1],
              {
                type: 'CORTEX_STEP_TYPE_MCP_TOOL',
                status: 'CORTEX_STEP_STATUS_RUNNING',
                mcpTool: { toolCall: { id: 'tc-r1', name: 'tool_a', argumentsJson: '{"x":1}' } },
              },
            ],
          },
        },
      },
    });
    const r1ToolCallPromise = coordinator.handleToolCall(
      'tool_a',
      { x: 1 },
      new AbortController().signal,
    );
    const r1Events = await r1Promise;
    assert.equal(r1Events.some((e) => e.type === 'tool_use'), true);
    assert.equal(coordinator.activePlannerStepIndex, 3);
    assert.equal(coordinator.phaseMetaWatermark, 2);
    assert.equal(coordinator.settledDeltaSteps, undefined);

    // Round 2
    const r2Promise = collectEvents(
      coordinator.resumeWithToolResults(
        new Map([['tc-r1', { content: [{ type: 'text', text: 'A_OK' }] }]]),
      ),
    );
    const r1Result = await r1ToolCallPromise;
    assert.equal(r1Result.content[0].text, 'A_OK');

    metaEntries.push({ chatModel: { usage: { inputTokens: 150, outputTokens: 20 } } });
    stub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [4, 5, 6],
            steps: [
              turnDeltaSteps[2],
              turnDeltaSteps[3],
              {
                type: 'CORTEX_STEP_TYPE_MCP_TOOL',
                status: 'CORTEX_STEP_STATUS_RUNNING',
                mcpTool: { toolCall: { id: 'tc-r2', name: 'tool_b', argumentsJson: '{"y":2}' } },
              },
            ],
          },
        },
      },
    });
    const r2ToolCallPromise = coordinator.handleToolCall(
      'tool_b',
      { y: 2 },
      new AbortController().signal,
    );
    const r2Events = await r2Promise;
    assert.equal(r2Events.some((e) => e.type === 'tool_use'), true);
    assert.equal(coordinator.activePlannerStepIndex, 5);
    assert.equal(coordinator.phaseMetaWatermark, 3);
    assert.equal(coordinator.settledDeltaSteps, undefined);

    // Round 3 -> final IDLE settlement
    const r3Promise = collectEvents(
      coordinator.resumeWithToolResults(
        new Map([['tc-r2', { content: [{ type: 'text', text: 'B_OK' }] }]]),
      ),
    );
    const r2Result = await r2ToolCallPromise;
    assert.equal(r2Result.content[0].text, 'B_OK');

    metaEntries.push({ chatModel: { usage: { inputTokens: 200, outputTokens: 30 } } });
    stub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [6, 7],
            steps: [turnDeltaSteps[4], turnDeltaSteps[5]],
          },
        },
      },
    });
    stub.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });

    const r3Events = await r3Promise;
    const done = r3Events.find((e) => e.type === 'done');
    assert.ok(done);
    assert.deepEqual(Object.keys(done).sort(), [
      'finalMetaCount',
      'finalStepCount',
      'stopReason',
      'type',
      'usage',
    ]);
    assert.equal(done.finalStepCount, 8);
    assert.equal(done.finalMetaCount, 4);

    assert.equal(coordinator.activePlannerStepIndex, 7);
    assert.equal(coordinator.phaseMetaWatermark, 4);
    assert.deepEqual(coordinator.settledDeltaSteps, turnDeltaSteps);
    assert.equal(stub.stepRequests.length, 1);
  });

  it('keeps settledDeltaSteps undefined when #settleIdle fails on empty-output guard', async () => {
    const emptySteps = [
      { type: 'CORTEX_STEP_TYPE_USER_INPUT', status: 'CORTEX_STEP_STATUS_DONE' },
      {
        type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
        status: 'CORTEX_STEP_STATUS_DONE',
        plannerResponse: { response: '' },
      },
    ];
    const stub = createStubClient({
      steps: emptySteps,
      async getCascadeTrajectoryGeneratorMetadata() {
        return {
          generatorMetadata: [{ chatModel: { usage: { inputTokens: 20, outputTokens: 0 } } }],
        };
      },
    });

    const coordinator = new TurnCoordinator({
      client: stub.client,
      cascadeId: 'cas-empty-fail',
      baselineStepCount: 0,
      baselineMetaCount: 0,
    });

    const eventsPromise = collectEvents(
      coordinator.start({
        items: [{ text: 'hello' }],
        modelEnum: 'MODEL_M18',
      }),
    );
    await stub.streamStarted;
    stub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [0, 1],
            steps: emptySteps,
          },
        },
      },
    });
    stub.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });

    const events = await eventsPromise;
    const errEvent = events.find((e) => e.type === 'error');
    assert.ok(errEvent);
    assert.equal(errEvent.error.message, 'provider stopped with: malformed_response');
    assert.equal(coordinator.settledDeltaSteps, undefined);
  });

  it('keeps settledDeltaSteps undefined after cancelAndSettle while CancelTurnResult.deltaSteps carries the canceled delta', async () => {
    const historicalSteps = [
      { type: 'CORTEX_STEP_TYPE_USER_INPUT', status: 'CORTEX_STEP_STATUS_DONE' },
      {
        type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
        status: 'CORTEX_STEP_STATUS_DONE',
        plannerResponse: { response: 'prior' },
      },
    ];
    const canceledDelta = [
      { type: 'CORTEX_STEP_TYPE_USER_INPUT', status: 'CORTEX_STEP_STATUS_DONE' },
      {
        type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
        status: 'CORTEX_STEP_STATUS_CANCELED',
        plannerResponse: { response: 'partial before cancel' },
      },
    ];
    const stub = createStubClient({
      steps: [...historicalSteps, ...canceledDelta],
      async getCascadeTrajectoryGeneratorMetadata() {
        return {
          generatorMetadata: [
            { chatModel: { usage: { inputTokens: 10, outputTokens: 2 } } },
            { chatModel: { usage: { inputTokens: 30, outputTokens: 4 } } },
          ],
        };
      },
      async cancelCascadeInvocation() {
        queueMicrotask(() => {
          stub.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });
        });
        return {};
      },
    });

    const coordinator = new TurnCoordinator({
      client: stub.client,
      cascadeId: 'cas-cancel-delta',
      baselineStepCount: 2,
      baselineMetaCount: 1,
    });

    const eventsPromise = collectEvents(
      coordinator.start({
        items: [{ text: 'hello' }],
        modelEnum: 'MODEL_M18',
      }),
    );
    await stub.streamStarted;
    stub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [2, 3],
            steps: [
              canceledDelta[0],
              {
                type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                status: 'CORTEX_STEP_STATUS_GENERATING',
                plannerResponse: { response: 'partial before cancel' },
              },
            ],
          },
        },
      },
    });

    const cancelResult = await coordinator.cancelAndSettle({ timeoutMs: 1_000 });
    await eventsPromise;

    assert.equal(cancelResult.settledIdle, true);
    assert.equal(cancelResult.finalStepCount, 4);
    assert.equal(cancelResult.finalMetaCount, 2);
    assert.deepEqual(cancelResult.deltaSteps, canceledDelta);
    assert.equal(coordinator.settledDeltaSteps, undefined);
  });
});

describe('L2 silent context truncation guard', () => {
  it('detectSilentContextTruncation returns null for clean, missing, and malformed non-numeric metadata', () => {
    const cleanCases = [
      [],
      [null],
      [{}],
      [{ chatModel: null }],
      [{ chatModel: { chatStartMetadata: null } }],
      [{ chatModel: { chatStartMetadata: { contextWindowMetadata: null } } }],
      [{ chatModel: { usage: { inputTokens: 100, outputTokens: 20 } } }],
      [
        {
          chatModel: {
            chatStartMetadata: {
              startStepIndex: 0,
              checkpointIndex: -1,
              stepsCoveredByCheckpoint: [],
              contextWindowMetadata: {
                truncationReason: 0,
                estimatedTokensUsed: 1000,
                maxContextTokens: 1048576,
              },
            },
          },
        },
      ],
      [{ chatModel: { chatStartMetadata: { contextWindowMetadata: { truncationReason: '0' } } } }],
      [{ chatModel: { chatStartMetadata: { contextWindowMetadata: { truncationReason: '0.0' } } } }],
      [{ chatModel: { chatStartMetadata: { contextWindowMetadata: { truncationReason: '0e0' } } } }],
      [{ chatModel: { chatStartMetadata: { contextWindowMetadata: { truncationReason: '-0.0' } } } }],
      [{ chatModel: { chatStartMetadata: { contextWindowMetadata: { truncationReason: '-1' } } } }],
      [{ chatModel: { chatStartMetadata: { contextWindowMetadata: { truncationReason: '-1.5' } } } }],
      [{ chatModel: { chatStartMetadata: { contextWindowMetadata: { truncationReason: -1 } } } }],
      [{ chatModel: { chatStartMetadata: { contextWindowMetadata: { truncationReason: '' } } } }],
      [{ chatModel: { chatStartMetadata: { contextWindowMetadata: { truncationReason: '   ' } } } }],
      [
        {
          chatModel: {
            chatStartMetadata: {
              contextWindowMetadata: { truncationReason: 'TRUNCATION_REASON_UNSPECIFIED' },
            },
          },
        },
      ],
      [
        {
          chatModel: {
            chatStartMetadata: {
              startStepIndex: Number.NaN,
              checkpointIndex: Number.POSITIVE_INFINITY,
              contextWindowMetadata: { truncationReason: Number.NaN },
            },
          },
        },
      ],
      [
        {
          chatModel: {
            chatStartMetadata: {
              contextWindowMetadata: { truncationReason: Number.POSITIVE_INFINITY },
            },
          },
        },
      ],
      // Malformed non-numeric values on startStepIndex / checkpointIndex must not coerce to 0
      [{ chatModel: { chatStartMetadata: { startStepIndex: '', checkpointIndex: '' } } }],
      [{ chatModel: { chatStartMetadata: { startStepIndex: '   ', checkpointIndex: '   ' } } }],
      [{ chatModel: { chatStartMetadata: { startStepIndex: null, checkpointIndex: null } } }],
      [{ chatModel: { chatStartMetadata: { startStepIndex: false, checkpointIndex: false } } }],
      [{ chatModel: { chatStartMetadata: { startStepIndex: true, checkpointIndex: true } } }],
      [{ chatModel: { chatStartMetadata: { startStepIndex: [], checkpointIndex: [] } } }],
      [{ chatModel: { chatStartMetadata: { startStepIndex: 'NaN', checkpointIndex: 'NaN' } } }],
      [
        {
          chatModel: {
            chatStartMetadata: { startStepIndex: 'Infinity', checkpointIndex: 'Infinity' },
          },
        },
      ],
    ];

    for (const entries of cleanCases) {
      assert.equal(detectSilentContextTruncation(entries), null);
    }

    assert.equal(isSilentContextTruncationError(new Error('other')), false);
    assert.equal(
      isSilentContextTruncationError(new LgsvrError('invalid_argument', 'unrelated')),
      false,
    );
    assert.equal(
      isSilentContextTruncationError(new LgsvrError('protocol_error', 'other protocol error')),
      false,
    );
  });

  it('detectSilentContextTruncation triggers non-retryable protocol_error across enum, numeric, string, checkpoint, and secret-redacting cases', () => {
    const triggeringCases = [
      {
        entry: {
          chatModel: {
            chatStartMetadata: {
              contextWindowMetadata: {
                truncationReason: 'TRUNCATION_REASON_MAX_TOKEN_LIMIT',
                estimatedTokensUsed: 512000,
                maxContextTokens: 1048576,
              },
            },
          },
        },
        expectTokens: [
          'truncationReason=TRUNCATION_REASON_MAX_TOKEN_LIMIT',
          'estimatedTokensUsed=512000',
          'maxContextTokens=1048576',
        ],
      },
      {
        entry: {
          chatModel: { chatStartMetadata: { contextWindowMetadata: { truncationReason: 2 } } },
        },
        expectTokens: ['truncationReason=2'],
      },
      {
        entry: {
          chatModel: { chatStartMetadata: { contextWindowMetadata: { truncationReason: '2' } } },
        },
        expectTokens: ['truncationReason=2'],
      },
      {
        entry: {
          chatModel: { chatStartMetadata: { contextWindowMetadata: { truncationReason: '2.0' } } },
        },
        expectTokens: ['truncationReason=2.0'],
      },
      {
        entry: {
          chatModel: { chatStartMetadata: { contextWindowMetadata: { truncationReason: '1e1' } } },
        },
        expectTokens: ['truncationReason=1e1'],
      },
      {
        entry: {
          chatModel: {
            chatStartMetadata: {
              contextWindowMetadata: { truncationReason: 'TRUNCATION_REASON_PROMPT_CACHE_TTL_EXPIRED' },
            },
          },
        },
        expectTokens: ['truncationReason=TRUNCATION_REASON_PROMPT_CACHE_TTL_EXPIRED'],
      },
      {
        entry: {
          chatModel: { chatStartMetadata: { contextWindowMetadata: { truncationReason: 1 } } },
        },
        expectTokens: ['truncationReason=1'],
      },
      {
        entry: {
          chatModel: {
            chatStartMetadata: {
              startStepIndex: 42,
              contextWindowMetadata: { truncationReason: 0 },
            },
          },
        },
        expectTokens: ['startStepIndex=42'],
      },
      {
        entry: {
          chatModel: {
            chatStartMetadata: {
              startStepIndex: '42',
              contextWindowMetadata: { truncationReason: 0 },
            },
          },
        },
        expectTokens: ['startStepIndex=42'],
      },
      {
        entry: {
          chatModel: {
            chatStartMetadata: {
              startStepIndex: '1e5',
            },
          },
        },
        expectTokens: ['startStepIndex=100000'],
      },
      {
        entry: {
          chatModel: {
            chatStartMetadata: {
              checkpointIndex: 0,
            },
          },
        },
        expectTokens: ['checkpointIndex=0'],
      },
      {
        entry: {
          chatModel: {
            chatStartMetadata: {
              checkpointIndex: '-0',
            },
          },
        },
        expectTokens: ['checkpointIndex=0'],
      },
      {
        entry: {
          chatModel: {
            chatStartMetadata: {
              stepsCoveredByCheckpoint: [0, 1],
            },
          },
        },
        expectTokens: ['stepsCoveredByCheckpoint=2'],
      },
    ];

    for (const tc of triggeringCases) {
      const err = detectSilentContextTruncation([tc.entry]);
      assert.ok(err instanceof LgsvrError);
      assert.equal(err.code, 'protocol_error');
      assert.equal(err.retryable, false);
      assert.equal(isSilentContextTruncationError(err), true);
      for (const tok of tc.expectTokens) {
        assert.ok(err.message.includes(tok), `Expected "${tok}" in "${err.message}"`);
      }
    }

    const secretErr = detectSilentContextTruncation([
      {
        chatModel: {
          chatStartMetadata: {
            contextWindowMetadata: {
              truncationReason: 'CUSTOM_REASON Bearer ya29.secret_tok --csrf_token=csrf_secret_99',
            },
          },
        },
      },
    ]);
    assert.ok(secretErr instanceof LgsvrError);
    assert.equal(isSilentContextTruncationError(secretErr), true);
    assert.doesNotMatch(secretErr.message, /ya29\.secret_tok|csrf_secret_99/);

    const longReason = `TRUNC_LONG_${'x'.repeat(150)}`;
    const cappedErr = detectSilentContextTruncation([
      {
        chatModel: {
          chatStartMetadata: {
            contextWindowMetadata: { truncationReason: longReason },
          },
        },
      },
    ]);
    assert.ok(cappedErr instanceof LgsvrError);
    assert.equal(isSilentContextTruncationError(cappedErr), true);
    assert.ok(cappedErr.message.includes(`truncationReason=${longReason.slice(0, 128)}...`));
    assert.equal(cappedErr.message.includes(longReason.slice(0, 129)), false);
  });

  it('#settleIdle fails closed before delta flush and empty-output guard, ignoring < baselineMetaCount entries', async () => {
    const truncatedMeta = {
      chatModel: {
        usage: { inputTokens: 200, outputTokens: 20 },
        chatStartMetadata: {
          startStepIndex: 2,
          contextWindowMetadata: { truncationReason: 'TRUNCATION_REASON_MAX_TOKEN_LIMIT' },
        },
      },
    };

    // 1. Entry before baselineMetaCount does NOT trigger
    const cleanStub = createStubClient({
      steps: [
        { type: 'CORTEX_STEP_TYPE_USER_INPUT', status: 'CORTEX_STEP_STATUS_DONE' },
        {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_DONE',
          plannerResponse: { response: 'clean reply' },
        },
      ],
      async getCascadeTrajectoryGeneratorMetadata() {
        return {
          generatorMetadata: [
            truncatedMeta,
            { chatModel: { usage: { inputTokens: 50, outputTokens: 10 } } },
          ],
        };
      },
    });
    const cleanCoord = new TurnCoordinator({
      client: cleanStub.client,
      cascadeId: 'cas-baseline-ok',
      baselineStepCount: 0,
      baselineMetaCount: 1,
    });
    const cleanPromise = collectEvents(
      cleanCoord.start({ items: [{ text: 'hi' }], modelEnum: 'MODEL_M18' }),
    );
    await cleanStub.streamStarted;
    cleanStub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: { indices: [0], steps: [{ type: 'CORTEX_STEP_TYPE_USER_INPUT', status: 'CORTEX_STEP_STATUS_DONE' }] },
        },
      },
    });
    cleanStub.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });
    const cleanEvents = await cleanPromise;
    assert.equal(cleanEvents.some((e) => e.type === 'done'), true);
    assert.equal(cleanCoord.silentTruncationDetected, false);

    // 2. Truncated entry >= baselineMetaCount fails closed BEFORE delta flush and empty-output guard
    const truncStub = createStubClient({
      steps: [
        { type: 'CORTEX_STEP_TYPE_USER_INPUT', status: 'CORTEX_STEP_STATUS_DONE' },
        {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_DONE',
          plannerResponse: { response: 'unstreamed final text that must not flush' },
        },
      ],
      async getCascadeTrajectoryGeneratorMetadata() {
        return {
          generatorMetadata: [{ chatModel: { usage: { inputTokens: 10, outputTokens: 1 } } }, truncatedMeta],
        };
      },
    });
    const truncCoord = new TurnCoordinator({
      client: truncStub.client,
      cascadeId: 'cas-idle-trunc',
      baselineStepCount: 0,
      baselineMetaCount: 1,
    });
    const truncPromise = collectEvents(
      truncCoord.start({ items: [{ text: 'hi' }], modelEnum: 'MODEL_M18' }),
    );
    await truncStub.streamStarted;
    truncStub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: { indices: [0], steps: [{ type: 'CORTEX_STEP_TYPE_USER_INPUT', status: 'CORTEX_STEP_STATUS_DONE' }] },
        },
      },
    });
    truncStub.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });
    const truncEvents = await truncPromise;
    assert.equal(truncCoord.silentTruncationDetected, true);
    assert.equal(truncEvents.some((e) => e.type === 'text_delta'), false);
    assert.equal(truncEvents.some((e) => e.type === 'done'), false);
    const errEvent = truncEvents.find((e) => e.type === 'error');
    assert.ok(errEvent);
    assert.equal(isSilentContextTruncationError(errEvent.error), true);
    assert.equal(errEvent.error.retryable, false);

    // 3. Empty substantive output on truncated turn must NOT be masked by retryable malformed_response
    const emptyStub = createStubClient({
      steps: [{ type: 'CORTEX_STEP_TYPE_USER_INPUT', status: 'CORTEX_STEP_STATUS_DONE' }],
      async getCascadeTrajectoryGeneratorMetadata() {
        return { generatorMetadata: [truncatedMeta] };
      },
    });
    const emptyCoord = new TurnCoordinator({
      client: emptyStub.client,
      cascadeId: 'cas-empty-trunc',
      baselineStepCount: 0,
      baselineMetaCount: 0,
    });
    const emptyPromise = collectEvents(
      emptyCoord.start({ items: [{ text: 'hi' }], modelEnum: 'MODEL_M18' }),
    );
    await emptyStub.streamStarted;
    emptyStub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: { indices: [0], steps: [{ type: 'CORTEX_STEP_TYPE_USER_INPUT', status: 'CORTEX_STEP_STATUS_DONE' }] },
        },
      },
    });
    emptyStub.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });
    const emptyEvents = await emptyPromise;
    assert.equal(emptyCoord.silentTruncationDetected, true);
    assert.equal(emptyEvents.length, 1);
    assert.equal(emptyEvents[0].type, 'error');
    assert.equal(isSilentContextTruncationError(emptyEvents[0].error), true);
  });

  it('#triggerToolBatchYield fails closed before stillParked check, rejects parked calls, and cancels cascade', async () => {
    const stub = createStubClient({
      async getCascadeTrajectoryGeneratorMetadata() {
        return {
          generatorMetadata: [
            {
              chatModel: {
                usage: { inputTokens: 100, outputTokens: 20 },
                chatStartMetadata: { checkpointIndex: 0 },
              },
            },
          ],
        };
      },
    });
    const coord = new TurnCoordinator({
      client: stub.client,
      cascadeId: 'cas-tool-trunc',
      baselineStepCount: 0,
      baselineMetaCount: 0,
    });

    const eventsPromise = collectEvents(
      coord.start({ items: [{ text: 'run tool' }], modelEnum: 'MODEL_M18' }),
    );
    await stub.streamStarted;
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
                  toolCalls: [{ id: 'tc-1', name: 'read_file', argumentsJson: '{"path":"a"}' }],
                },
              },
            ],
          },
        },
      },
    });

    const toolPromise = coord.handleToolCall(
      'read_file',
      { path: 'a' },
      new AbortController().signal,
    );

    const [events, toolOutcome] = await Promise.all([
      eventsPromise,
      toolPromise.then(
        () => ({ ok: true }),
        (err) => ({ ok: false, err }),
      ),
    ]);

    assert.equal(coord.silentTruncationDetected, true);
    assert.equal(toolOutcome.ok, false);
    assert.equal(isSilentContextTruncationError(toolOutcome.err), true);
    assert.equal(stub.cancelCalls.length, 1);
    assert.equal(events.some((e) => e.type === 'tool_use'), false);
    const errEv = events.find((e) => e.type === 'error');
    assert.ok(errEv);
    assert.equal(isSilentContextTruncationError(errEv.error), true);

    // Subcase: parked call's AbortSignal aborts while metadata RPC is in flight (stillParked.length === 0)
    // -> truncation must still fail closed BEFORE if (stillParked.length === 0)
    let releaseMetaAbort;
    const metaAbortGate = new Promise((r) => {
      releaseMetaAbort = r;
    });
    let metaStartedResolve;
    const metaStarted = new Promise((r) => {
      metaStartedResolve = r;
    });
    const abortInFlightStub = createStubClient({
      async getCascadeTrajectoryGeneratorMetadata() {
        metaStartedResolve();
        await metaAbortGate;
        return {
          generatorMetadata: [
            {
              chatModel: {
                chatStartMetadata: { checkpointIndex: 0 },
              },
            },
          ],
        };
      },
    });
    const abortInFlightCoord = new TurnCoordinator({
      client: abortInFlightStub.client,
      cascadeId: 'cas-tool-trunc-abort-inflight',
      baselineStepCount: 0,
      baselineMetaCount: 0,
    });
    const abortInFlightEventsPromise = collectEvents(
      abortInFlightCoord.start({ items: [{ text: 'run tool' }], modelEnum: 'MODEL_M18' }),
    );
    await abortInFlightStub.streamStarted;
    abortInFlightStub.pushFrame({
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
                  toolCalls: [{ id: 'tc-abort', name: 'read_file', argumentsJson: '{"path":"a"}' }],
                },
              },
            ],
          },
        },
      },
    });
    const callAc = new AbortController();
    const abortedToolPromise = abortInFlightCoord.handleToolCall(
      'read_file',
      { path: 'a' },
      callAc.signal,
    );
    await metaStarted;
    callAc.abort();
    await assert.rejects(() => abortedToolPromise, (err) => err instanceof LgsvrError && err.code === 'canceled');
    releaseMetaAbort();
    const abortInFlightEvents = await abortInFlightEventsPromise;
    assert.equal(abortInFlightCoord.silentTruncationDetected, true);
    assert.equal(abortInFlightStub.cancelCalls.length, 1);
    assert.equal(abortInFlightEvents.some((e) => e.type === 'tool_use'), false);
    const abortErrEv = abortInFlightEvents.find((e) => e.type === 'error');
    assert.ok(abortErrEv);
    assert.equal(isSilentContextTruncationError(abortErrEv.error), true);
  });

  it('#triggerToolBatchYield handles generatorMetadata: null without crashing', async () => {
    const stub = createStubClient({
      steps: [
        { type: 'CORTEX_STEP_TYPE_USER_INPUT', status: 'CORTEX_STEP_STATUS_DONE' },
        {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_DONE',
          metadata: { usage: { inputTokens: 40, outputTokens: 8 } },
          plannerResponse: {
            toolCalls: [{ id: 'tc-null', name: 'read_file', argumentsJson: '{"path":"a"}' }],
          },
        },
      ],
      async getCascadeTrajectoryGeneratorMetadata() {
        return { generatorMetadata: null };
      },
    });
    const coord = new TurnCoordinator({
      client: stub.client,
      cascadeId: 'cas-null-meta',
      baselineStepCount: 0,
      baselineMetaCount: 0,
    });
    const gen = coord.start({ items: [{ text: 'go' }], modelEnum: 'MODEL_M18' });
    const firstNext = gen.next();
    await stub.streamStarted;
    stub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [0, 1],
            steps: [
              { type: 'CORTEX_STEP_TYPE_USER_INPUT', status: 'CORTEX_STEP_STATUS_DONE' },
              {
                type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                status: 'CORTEX_STEP_STATUS_DONE',
                metadata: { usage: { inputTokens: 40, outputTokens: 8 } },
                plannerResponse: {
                  toolCalls: [{ id: 'tc-null', name: 'read_file', argumentsJson: '{"path":"a"}' }],
                },
              },
            ],
          },
        },
      },
    });
    const toolPromise = coord.handleToolCall('read_file', { path: 'a' }, new AbortController().signal);
    const ev = await firstNext;
    assert.equal(ev.done, false);
    assert.equal(ev.value.type, 'tool_use');
    assert.equal(ev.value.usage.input, 40);
    await coord.cancel({ skipRpc: true });
    await assert.rejects(() => toolPromise);
  });

  it('#triggerToolBatchYield does not clobber re-entrant Batch 2 #yieldingToolBatch lock when Batch 1 has stillParked === 0', async () => {
    let metaCall = 0;
    let resolveMeta1;
    const meta1Gate = new Promise((r) => {
      resolveMeta1 = r;
    });
    let resolveMeta1Started;
    const meta1Started = new Promise((r) => {
      resolveMeta1Started = r;
    });
    let resolveMeta2;
    const meta2Gate = new Promise((r) => {
      resolveMeta2 = r;
    });
    let resolveMeta2Started;
    const meta2Started = new Promise((r) => {
      resolveMeta2Started = r;
    });
    let settleStepsCalls = 0;

    const stub = createStubClient({
      steps: [
        { type: 'CORTEX_STEP_TYPE_USER_INPUT', status: 'CORTEX_STEP_STATUS_DONE' },
        {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_DONE',
          plannerResponse: {
            response: 'recovered after aborted batches',
            toolCalls: [
              { id: 'tc-1', name: 'read_file', argumentsJson: '{"path":"a"}' },
              { id: 'tc-2', name: 'read_file', argumentsJson: '{"path":"b"}' },
            ],
          },
        },
      ],
      async getCascadeTrajectorySteps() {
        settleStepsCalls += 1;
        return {
          steps: [
            { type: 'CORTEX_STEP_TYPE_USER_INPUT', status: 'CORTEX_STEP_STATUS_DONE' },
            {
              type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
              status: 'CORTEX_STEP_STATUS_DONE',
              plannerResponse: { response: 'recovered after aborted batches' },
            },
          ],
        };
      },
      async getCascadeTrajectoryGeneratorMetadata() {
        metaCall += 1;
        if (metaCall === 1) {
          resolveMeta1Started();
          await meta1Gate;
          return { generatorMetadata: [{ chatModel: { usage: { inputTokens: 10, outputTokens: 2 } } }] };
        }
        if (metaCall === 2) {
          resolveMeta2Started();
          await meta2Gate;
          return { generatorMetadata: [{ chatModel: { usage: { inputTokens: 10, outputTokens: 2 } } }] };
        }
        return { generatorMetadata: [{ chatModel: { usage: { inputTokens: 10, outputTokens: 2 } } }] };
      },
    });

    const coord = new TurnCoordinator({
      client: stub.client,
      cascadeId: 'cas-reentrant-lock',
      baselineStepCount: 0,
      baselineMetaCount: 0,
      maxParallelTools: 1,
      microSettleMs: 1,
    });
    const eventsPromise = collectEvents(
      coord.start({ items: [{ text: 'go' }], modelEnum: 'MODEL_M18' }),
    );
    await stub.streamStarted;
    stub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [0, 1, 2],
            steps: [
              { type: 'CORTEX_STEP_TYPE_USER_INPUT', status: 'CORTEX_STEP_STATUS_DONE' },
              {
                type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                status: 'CORTEX_STEP_STATUS_DONE',
                plannerResponse: {
                  toolCalls: [
                    { id: 'tc-1', name: 'read_file', argumentsJson: '{"path":"a"}' },
                    { id: 'tc-2', name: 'read_file', argumentsJson: '{"path":"b"}' },
                  ],
                },
              },
              {
                type: 'CORTEX_STEP_TYPE_MCP_TOOL',
                status: 'CORTEX_STEP_STATUS_RUNNING',
                mcpTool: { toolCall: { id: 'tc-1' } },
              },
            ],
          },
        },
      },
    });

    // Batch 1 starts and awaits meta1Gate
    const ac1 = new AbortController();
    const call1 = coord.handleToolCall('read_file', { path: 'a' }, ac1.signal);
    await meta1Started;

    // Abort Batch 1's parked call (stillParked becomes 0) and enqueue Batch 2 while Batch 1 awaits metadata
    ac1.abort();
    await assert.rejects(() => call1, (err) => err instanceof LgsvrError && err.code === 'canceled');
    const ac2 = new AbortController();
    const call2 = coord.handleToolCall('read_file', { path: 'b' }, ac2.signal);

    // Batch 1 finishes -> re-evaluates AFTER its finally clears #yieldingToolBatch -> Batch 2 enters and sets #yieldingToolBatch = true
    resolveMeta1();
    await meta2Started;

    // Push IDLE and abort Batch 2's parked call while Batch 2 STILL awaits meta2Gate:
    // #settleIdle MUST be deferred until Batch 2 resolves instead of running concurrently!
    stub.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });
    ac2.abort();
    await assert.rejects(() => call2, (err) => err instanceof LgsvrError && err.code === 'canceled');
    await new Promise((r) => setImmediate(r));
    assert.equal(
      settleStepsCalls,
      0,
      '#settleIdle must stay deferred while Batch 2 is still awaiting metadata',
    );

    // Release Batch 2 -> now #settleIdle runs cleanly once
    resolveMeta2();
    const events = await eventsPromise;
    assert.equal(settleStepsCalls, 1);
    assert.equal(events.some((e) => e.type === 'done'), true);
  });

  it('Phase 1 transient metadata failure bumping #phaseMetaWatermark still fails closed in #settleIdle', async () => {
    let metaCalls = 0;
    const steps = [
      { type: 'CORTEX_STEP_TYPE_USER_INPUT', status: 'CORTEX_STEP_STATUS_DONE' },
      {
        type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
        status: 'CORTEX_STEP_STATUS_DONE',
        metadata: { usage: { inputTokens: 100, outputTokens: 10 } },
        plannerResponse: {
          toolCalls: [{ id: 'tc-1', name: 'read_file', argumentsJson: '{"path":"a"}' }],
        },
      },
    ];
    const stub = createStubClient({
      steps,
      async getCascadeTrajectoryGeneratorMetadata() {
        metaCalls += 1;
        if (metaCalls === 1) {
          throw new LgsvrError('unavailable', 'transient metadata error', { retryable: true });
        }
        return {
          generatorMetadata: [
            {
              chatModel: {
                usage: { inputTokens: 100, outputTokens: 10 },
                chatStartMetadata: { startStepIndex: 3 },
              },
            },
          ],
        };
      },
    });
    const coord = new TurnCoordinator({
      client: stub.client,
      cascadeId: 'cas-watermark-overshoot',
      baselineStepCount: 0,
      baselineMetaCount: 0,
    });

    const gen = coord.start({ items: [{ text: 'go' }], modelEnum: 'MODEL_M18' });
    const firstNext = gen.next();
    await stub.streamStarted;
    stub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: { stepsUpdate: { indices: [0, 1], steps } },
      },
    });
    const toolPromise = coord.handleToolCall(
      'read_file',
      { path: 'a' },
      new AbortController().signal,
    );
    const ev1 = await firstNext;
    assert.equal(ev1.done, false);
    assert.equal(ev1.value.type, 'tool_use');
    // Fallback usage bumped #phaseMetaWatermark to 1 even though generatorMetadata only has 1 entry
    assert.equal(coord.phaseMetaWatermark, 1);

    const resumeEvents = [];
    const resumeGen = coord.resumeWithToolResults(
      new Map([['tc-1', { content: [{ type: 'text', text: 'ok' }] }]]),
    );
    const resumePromise = (async () => {
      for await (const ev of resumeGen) {
        resumeEvents.push(ev);
      }
    })();
    await toolPromise;
    stub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [2],
            steps: [
              {
                type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
                status: 'CORTEX_STEP_STATUS_DONE',
                plannerResponse: { response: 'done' },
              },
            ],
          },
        },
      },
    });
    stub.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });
    await resumePromise;

    assert.equal(coord.silentTruncationDetected, true);
    assert.equal(resumeEvents.some((e) => e.type === 'done'), false);
    assert.equal(resumeEvents.some((e) => e.type === 'error' && isSilentContextTruncationError(e.error)), true);
  });

  it('cancelAndSettle returns { settledIdle: false } and latches silentTruncationDetected when new metadata is truncated', async () => {
    const stub = createStubClient({
      steps: [
        { type: 'CORTEX_STEP_TYPE_USER_INPUT', status: 'CORTEX_STEP_STATUS_DONE' },
        {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_CANCELED',
        },
      ],
      async getCascadeTrajectoryGeneratorMetadata() {
        return {
          generatorMetadata: [
            { chatModel: { usage: { inputTokens: 10, outputTokens: 2 } } },
            {
              chatModel: {
                chatStartMetadata: {
                  stepsCoveredByCheckpoint: [0, 1],
                },
              },
            },
          ],
        };
      },
      async cancelCascadeInvocation() {
        queueMicrotask(() => {
          stub.pushFrame({ update: { status: 'CASCADE_RUN_STATUS_IDLE' } });
        });
        return {};
      },
    });

    const coord = new TurnCoordinator({
      client: stub.client,
      cascadeId: 'cas-cancel-trunc',
      baselineStepCount: 0,
      baselineMetaCount: 1,
    });
    const eventsPromise = collectEvents(
      coord.start({ items: [{ text: 'hello' }], modelEnum: 'MODEL_M18' }),
    );
    await stub.streamStarted;
    stub.pushFrame({
      update: {
        status: 'CASCADE_RUN_STATUS_RUNNING',
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [0],
            steps: [{ type: 'CORTEX_STEP_TYPE_USER_INPUT', status: 'CORTEX_STEP_STATUS_DONE' }],
          },
        },
      },
    });

    const cancelResult = await coord.cancelAndSettle({ timeoutMs: 1_000 });
    await eventsPromise;

    assert.equal(cancelResult.settledIdle, false);
    assert.equal(coord.silentTruncationDetected, true);
  });
});
