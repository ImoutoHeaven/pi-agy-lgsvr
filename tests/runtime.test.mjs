import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { LgsvrRuntime } from '../src/runtime.ts';
import { LgsvrError } from '../src/types.ts';
import { createFakeLgsvr, postMcpRpc } from './fake-lgsvr.mjs';

const TOOL_READ = {
  name: 'read_file',
  description: 'Reads a file',
  inputSchema: { type: 'object', properties: { path: { type: 'string' } }, required: ['path'] },
};

const TOOL_WRITE = {
  name: 'write_file',
  description: 'Writes a file',
  inputSchema: {
    type: 'object',
    properties: { path: { type: 'string' }, content: { type: 'string' } },
    required: ['path', 'content'],
  },
};

function userMsg(text, images = []) {
  return { role: 'user', text, images };
}

function assistantMsg(text, thinking = '', toolCalls = []) {
  return { role: 'assistant', text, thinking, toolCalls };
}

function toolResultMsg(toolCallId, toolName, text, opts = {}) {
  const content = [{ type: 'text', text }];
  if (opts.image) {
    content.push({ type: 'image', data: opts.image.data, mimeType: opts.image.mimeType });
  }
  return {
    role: 'toolResult',
    toolCallId,
    toolName,
    content,
    isError: Boolean(opts.isError),
  };
}

async function collectTurn(iterable) {
  const events = [];
  let text = '';
  let thinking = '';
  let toolCalls = null;
  let doneEvent = null;
  let errorEvent = null;

  for await (const ev of iterable) {
    events.push(ev);
    if (ev.type === 'text_delta') text += ev.delta;
    if (ev.type === 'thinking_delta') thinking += ev.delta;
    if (ev.type === 'tool_use') toolCalls = ev.toolCalls;
    if (ev.type === 'done') doneEvent = ev;
    if (ev.type === 'error') errorEvent = ev;
  }

  return { events, text, thinking, toolCalls, doneEvent, errorEvent };
}

function createTestRuntime(configOverrides = {}, fakeOptions = {}) {
  const fakes = [];
  const runtime = new LgsvrRuntime(
    {
      microSettleMs: 15,
      sseKeepaliveMs: 5_000,
      ...configOverrides,
    },
    {
      async startServer(mcpUrl, mcpToken) {
        const fake = await createFakeLgsvr({
          ...fakeOptions,
          mcpUrl,
          mcpToken,
        });
        fakes.push(fake);
        return fake.toServerHandle();
      },
    },
  );
  return { runtime, fakes };
}

describe('LgsvrRuntime (L3)', () => {
  it('1. serializes active turns via single-flight activeTurnLock while allowing concurrent turns when another session is parked', async () => {
    const { runtime, fakes } = createTestRuntime();
    try {
      const activeTimeline = [];
      let releaseFirstTurn;
      const firstTurnStarted = new Promise((r) => {
        releaseFirstTurn = r;
      });
      let firstTurnGateResolve;
      const firstTurnGate = new Promise((r) => {
        firstTurnGateResolve = r;
      });

      // Warm up server so we can attach scenario handler
      await runtime.listModels();
      const fake = fakes[0];

      let callNum = 0;
      fake.setScenarioHandler(async (ctx) => {
        callNum += 1;
        const myNum = callNum;
        activeTimeline.push(`start-${myNum}`);
        ctx.appendStep({
          type: 'CORTEX_STEP_TYPE_USER_INPUT',
          status: 'CORTEX_STEP_STATUS_DONE',
        });
        if (myNum === 1) {
          releaseFirstTurn();
          await firstTurnGate;
        }
        const pIdx = ctx.appendStep({
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_DONE',
          plannerResponse: { response: `reply-${myNum}` },
        });
        ctx.pushUpdate({
          status: 'CASCADE_RUN_STATUS_RUNNING',
          mainTrajectoryUpdate: {
            stepsUpdate: { indices: [pIdx], steps: [ctx.cascade.steps[pIdx]] },
          },
        });
        ctx.addUsage({ inputTokens: 10, outputTokens: 5 });
        activeTimeline.push(`end-${myNum}`);
        ctx.pushUpdate({ status: 'CASCADE_RUN_STATUS_IDLE' });
      });

      const p1 = collectTurn(
        runtime.runTurn({
          sessionId: 'sess-a',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('hello A')],
        }),
      );

      await firstTurnStarted;

      const p2 = collectTurn(
        runtime.runTurn({
          sessionId: 'sess-b',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('hello B')],
        }),
      );

      // Give p2 a tick to enqueue behind activeTurnLock
      await new Promise((r) => setTimeout(r, 30));
      assert.deepEqual(activeTimeline, ['start-1']);

      firstTurnGateResolve();
      const [r1, r2] = await Promise.all([p1, p2]);
      assert.equal(r1.text, 'reply-1');
      assert.equal(r2.text, 'reply-2');
      // Turn 2 MUST NOT have started before Turn 1 finished
      assert.deepEqual(activeTimeline, ['start-1', 'end-1', 'start-2', 'end-2']);
    } finally {
      await runtime.dispose();
    }
  });

  it('2. executes Step 1 parked tool continuation (parallel + serialized batches, images, isError) and falls through to Step 2 on toolsDigest mismatch', async () => {
    const { runtime, fakes } = createTestRuntime();
    try {
      await runtime.listModels();
      const fake = fakes[0];

      let observedToolResults = null;
      fake.enqueueScenario({
        preToolThinking: ['plan-'],
        preToolText: ['calling tools'],
        toolBatches: [
          [
            { id: 'tc-1', name: 'read_file', args: { path: 'a.txt' } },
            { id: 'tc-2', name: 'read_file', args: { path: 'b.txt' } },
          ],
          [{ id: 'tc-3', name: 'read_file', args: { path: 'c.txt' } }],
        ],
        postToolText: ['All 3 files read!'],
        onToolResults(results) {
          observedToolResults = results;
        },
      });

      // Phase 1: initial turn yields batch 1 (tc-1, tc-2)
      const phase1 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-tools',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('read 3 files')],
        }),
      );

      assert.equal(phase1.thinking, 'plan-');
      assert.equal(phase1.text, 'calling tools');
      assert.equal(phase1.toolCalls?.length, 2);
      assert.deepEqual(
        phase1.toolCalls.map((tc) => tc.id),
        ['tc-1', 'tc-2'],
      );
      assert.equal(runtime.parkedSessionCount, 1);
      assert.equal(runtime.getStatus().activeTurnLocked, false);

      // While sess-tools is parked, another session with the SAME tools can run without blocking!
      fake.enqueueScenario({ text: ['concurrent B ok'] });
      const otherRes = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-other',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('hi from B')],
        }),
      );
      assert.equal(otherRes.text, 'concurrent B ok');
      assert.equal(runtime.parkedSessionCount, 1);

      // Phase 2 (Step 1): resume sess-tools with tc-1 (image + text) & tc-2 (isError) -> yields serialized batch 2 (tc-3)
      const msgsPhase2 = [
        userMsg('read 3 files'),
        assistantMsg('calling tools', 'plan-', phase1.toolCalls),
        toolResultMsg('tc-1', 'read_file', 'contents of A', {
          image: { data: 'iVBORw0KGgo=', mimeType: 'image/png' },
        }),
        toolResultMsg('tc-2', 'read_file', 'ENOENT', { isError: true }),
      ];

      const phase2 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-tools',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: msgsPhase2,
        }),
      );

      assert.equal(phase2.toolCalls?.length, 1);
      assert.equal(phase2.toolCalls[0].id, 'tc-3');
      assert.equal(runtime.parkedSessionCount, 1);

      // Phase 3 (Step 1): resume sess-tools with tc-3 -> settles IDLE done!
      const msgsPhase3 = [
        ...msgsPhase2,
        assistantMsg('', '', phase2.toolCalls),
        toolResultMsg('tc-3', 'read_file', 'contents of C'),
      ];

      const phase3 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-tools',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: msgsPhase3,
        }),
      );

      assert.equal(phase3.text, 'All 3 files read!');
      assert.ok(phase3.doneEvent);
      assert.equal(runtime.parkedSessionCount, 0);
      assert.equal(observedToolResults.length, 3);
      assert.equal(observedToolResults[0].result.content.length, 2);
      assert.equal(observedToolResults[1].result.isError, true);
      assert.equal(observedToolResults[2].result.content[0].text, 'contents of C');
    } finally {
      await runtime.dispose();
    }
  });

  it('3. executes Step 2 cancel-before-wait so same-session tool schema change while parked does NOT deadlock', async () => {
    const { runtime, fakes } = createTestRuntime();
    try {
      await runtime.listModels();
      const fake = fakes[0];

      fake.enqueueScenario({
        toolBatches: [[{ id: 'tc-parked', name: 'read_file', args: { path: 'x.txt' } }]],
        postToolText: ['should be canceled'],
      });

      const parked = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-self',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('start')],
        }),
      );
      assert.equal(parked.toolCalls?.length, 1);
      assert.equal(runtime.parkedSessionCount, 1);

      // Now send a request on the SAME session with DIFFERENT tools -> Step 1 fails toolsDigest check,
      // Step 2 cancels sess-self.activeTurn FIRST (parkedSessionCount -> 0), then RefreshMcpServers succeeds!
      fake.enqueueScenario({ text: ['recovered with new tools'] });
      const res = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-self',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ, TOOL_WRITE],
          messages: [userMsg('start with new tools')],
        }),
      );

      assert.equal(res.text, 'recovered with new tools');
      assert.equal(runtime.parkedSessionCount, 0);
      assert.equal(fake.mcpTools.length, 2);
      const cancelCalls = fake.rpcLog.filter((r) => r.method === 'CancelCascadeInvocation');
      assert.ok(cancelCalls.length >= 1, 'Expected CancelCascadeInvocation from Step 2');
    } finally {
      await runtime.dispose();
    }
  });

  it('4. protects parked SSEs with parkedSessionCount wait + AbortSignal interruption before RefreshMcpServers', async () => {
    const { runtime, fakes } = createTestRuntime();
    try {
      await runtime.listModels();
      const fake = fakes[0];

      fake.enqueueScenario({
        toolBatches: [[{ id: 'tc-a', name: 'read_file', args: { path: 'a.txt' } }]],
        postToolText: ['session A finished'],
      });

      const aPhase1 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-a',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('A turn')],
        }),
      );
      assert.equal(aPhase1.toolCalls?.length, 1);
      assert.equal(runtime.parkedSessionCount, 1);

      const refreshCountBefore = fake.rpcLog.filter((r) => r.method === 'RefreshMcpServers').length;

      // 4a. Session B requests different tools with an AbortController -> must wait & be interruptible
      const abortB = new AbortController();
      const bAbortedPromise = collectTurn(
        runtime.runTurn({
          sessionId: 'sess-b-abort',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ, TOOL_WRITE],
          messages: [userMsg('B abort')],
          signal: abortB.signal,
        }),
      );

      await new Promise((r) => setTimeout(r, 30));
      // RefreshMcpServers must NOT have been called while Session A is parked
      assert.equal(
        fake.rpcLog.filter((r) => r.method === 'RefreshMcpServers').length,
        refreshCountBefore,
      );

      abortB.abort(new Error('user aborted B'));
      await assert.rejects(bAbortedPromise, (err) => {
        assert.ok(err instanceof LgsvrError);
        assert.equal(err.code, 'canceled');
        return true;
      });

      // 4b. Session C waits for Session A to finish, then refreshes MCP tools and completes
      const cPromise = collectTurn(
        runtime.runTurn({
          sessionId: 'sess-c',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ, TOOL_WRITE],
          messages: [userMsg('C turn')],
        }),
      );

      await new Promise((r) => setTimeout(r, 30));
      assert.equal(
        fake.rpcLog.filter((r) => r.method === 'RefreshMcpServers').length,
        refreshCountBefore,
      );

      // Resume Session A -> settles -> parkedSessionCount drops to 0 -> Session C refreshes and runs!
      fake.enqueueScenario({ text: ['session C finished'] });
      const aPhase2 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-a',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [
            userMsg('A turn'),
            assistantMsg('', '', aPhase1.toolCalls),
            toolResultMsg('tc-a', 'read_file', 'ok'),
          ],
        }),
      );
      assert.equal(aPhase2.text, 'session A finished');

      const cResult = await cPromise;
      assert.equal(cResult.text, 'session C finished');
      assert.equal(
        fake.rpcLog.filter((r) => r.method === 'RefreshMcpServers').length,
        refreshCountBefore + 1,
      );
      assert.equal(fake.mcpTools.length, 2);
    } finally {
      await runtime.dispose();
    }
  });

  it('5. uses Step 3 live prefix continuation when clean and skips Step 3 when dirty', async () => {
    const { runtime, fakes } = createTestRuntime();
    try {
      await runtime.listModels();
      const fake = fakes[0];

      // Turn 1 (Step 6 fresh)
      fake.enqueueScenario({ text: ['Hello 1'] });
      const t1 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-prefix',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [],
          messages: [userMsg('msg 1')],
        }),
      );
      assert.equal(t1.text, 'Hello 1');
      assert.equal(fake.rpcLog.filter((r) => r.method === 'StartCascade').length, 1);

      // Turn 2 (Step 3 live prefix continuation)
      fake.enqueueScenario({ text: ['Hello 2'] });
      const t2 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-prefix',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [],
          messages: [userMsg('msg 1'), assistantMsg('Hello 1'), userMsg('msg 2')],
        }),
      );
      assert.equal(t2.text, 'Hello 2');
      assert.equal(fake.rpcLog.filter((r) => r.method === 'StartCascade').length, 1);
      assert.equal(fake.rpcLog.filter((r) => r.method === 'RevertToCascadeStep').length, 0);

      // Turn 3 fails with error step -> leaves session dirty!
      fake.enqueueScenario({ errorStep: { message: 'boom', code: 'INTERNAL' } });
      const t3 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-prefix',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [],
          messages: [
            userMsg('msg 1'),
            assistantMsg('Hello 1'),
            userMsg('msg 2'),
            assistantMsg('Hello 2'),
            userMsg('msg 3 fail'),
          ],
        }),
      );
      assert.ok(t3.errorEvent);
      assert.equal(runtime.getStatus().sessions[0].dirty, true);

      // Turn 4 retries from Turn 2 anchor -> because session.dirty === true, Step 3 MUST be skipped
      // and Step 4 RevertToCascadeStep MUST be invoked!
      fake.enqueueScenario({ text: ['Hello 3 retry'] });
      const t4 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-prefix',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [],
          messages: [
            userMsg('msg 1'),
            assistantMsg('Hello 1'),
            userMsg('msg 2'),
            assistantMsg('Hello 2'),
            userMsg('msg 3 retry'),
          ],
        }),
      );
      assert.equal(t4.text, 'Hello 3 retry');
      assert.equal(fake.rpcLog.filter((r) => r.method === 'StartCascade').length, 1);
      const reverts = fake.rpcLog.filter((r) => r.method === 'RevertToCascadeStep');
      assert.equal(reverts.length, 1);
      assert.equal(reverts[0].body.stepIndex, t2.doneEvent.finalStepCount);
      assert.equal(reverts[0].body.conversationOnly, true);
      assert.equal(runtime.getStatus().sessions[0].dirty, false);
    } finally {
      await runtime.dispose();
    }
  });

  it('6. uses Step 4 RevertToCascadeStep (longest anchor, truncates later anchors) and falls back to Step 6 on RPC error or non-user tail', async () => {
    const { runtime, fakes } = createTestRuntime();
    try {
      await runtime.listModels();
      const fake = fakes[0];

      // Build 2 anchors on sess-rev
      fake.enqueueScenario({ text: ['A1'] });
      const t1 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-rev',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [],
          messages: [userMsg('U1')],
        }),
      );

      fake.enqueueScenario({ text: ['A2'] });
      await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-rev',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [],
          messages: [userMsg('U1'), assistantMsg('A1'), userMsg('U2')],
        }),
      );
      assert.equal(runtime.getStatus().sessions[0].anchorCount, 2);

      // Rewind to anchor 1 (after U1/A1) with a new user message U2-alt
      fake.enqueueScenario({ text: ['A2-alt'] });
      const rev = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-rev',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [],
          messages: [userMsg('U1'), assistantMsg('A1'), userMsg('U2-alt')],
        }),
      );
      assert.equal(rev.text, 'A2-alt');
      const reverts = fake.rpcLog.filter((r) => r.method === 'RevertToCascadeStep');
      assert.equal(reverts.length, 1);
      assert.equal(reverts[0].body.stepIndex, t1.doneEvent.finalStepCount);
      // Old anchor 2 was truncated and replaced by new anchor 2
      assert.equal(runtime.getStatus().sessions[0].anchorCount, 2);

      // Simulate RevertToCascadeStep RPC failure -> falls back cleanly to Step 6 StartCascade
      fake.setFailRevert(true);
      fake.enqueueScenario({ text: ['A2-fallback'] });
      const fallback = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-rev',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [],
          messages: [userMsg('U1'), assistantMsg('A1'), userMsg('U2-fallback')],
        }),
      );
      assert.equal(fallback.text, 'A2-fallback');
      assert.equal(fake.rpcLog.filter((r) => r.method === 'StartCascade').length, 2);
      const lastSend = fake.rpcLog.filter((r) => r.method === 'SendUserCascadeMessage').at(-1);
      assert.match(lastSend.body.items[0].text, /<conversation_history>/);
    } finally {
      await runtime.dispose();
    }
  });

  it('7. uses Step 5 ForkConversation from another live session and falls back to Step 6 on ForkConversation failure', async () => {
    const { runtime, fakes } = createTestRuntime();
    try {
      await runtime.listModels();
      const fake = fakes[0];

      // Session A completes Turn 1
      fake.enqueueScenario({ text: ['A1'] });
      const t1 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-orig',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [],
          messages: [userMsg('U1')],
        }),
      );

      // Session B branches from Session A's anchor 1 -> Step 5 ForkConversation
      fake.enqueueScenario({ text: ['B2'] });
      const b2 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-branch',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [],
          messages: [userMsg('U1'), assistantMsg('A1'), userMsg('U2-branch')],
        }),
      );
      assert.equal(b2.text, 'B2');
      const forks = fake.rpcLog.filter((r) => r.method === 'ForkConversation');
      assert.equal(forks.length, 1);
      assert.equal(forks[0].body.forkAtStepIndex, t1.doneEvent.finalStepCount);

      const branchStatus = runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-branch');
      assert.equal(branchStatus.dirty, false);
      assert.equal(branchStatus.anchorCount, 2); // copied anchor 1 + new anchor 2

      // Session C attempts fork when ForkConversation fails -> falls back to Step 6
      fake.setFailFork(true);
      fake.enqueueScenario({ text: ['C2-fresh'] });
      const c2 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-branch-fail',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [],
          messages: [userMsg('U1'), assistantMsg('A1'), userMsg('U2-c')],
        }),
      );
      assert.equal(c2.text, 'C2-fresh');
      assert.equal(fake.rpcLog.filter((r) => r.method === 'StartCascade').length, 2);
    } finally {
      await runtime.dispose();
    }
  });

  it('8. handles Step 6 systemPrompt changes, ephemeral cleanup, and non-image model validation', async () => {
    const { runtime, fakes } = createTestRuntime();
    try {
      await runtime.listModels();
      const fake = fakes[0];

      // Turn 1 with systemPrompt v1
      fake.enqueueScenario({ text: ['R1'] });
      await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-sys',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'prompt v1',
          tools: [],
          messages: [userMsg('Hi')],
        }),
      );

      // Turn 2 with systemPrompt v2 -> Entry 0 changes -> fresh cascade with <system_instructions> + <conversation_history>
      fake.enqueueScenario({ text: ['R2'] });
      await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-sys',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'prompt v2',
          tools: [],
          messages: [userMsg('Hi'), assistantMsg('R1'), userMsg('Next')],
        }),
      );
      assert.equal(fake.rpcLog.filter((r) => r.method === 'StartCascade').length, 2);
      const send2 = fake.rpcLog.filter((r) => r.method === 'SendUserCascadeMessage').at(-1);
      assert.match(send2.body.items[0].text, /<system_instructions>\nprompt v2\n<\/system_instructions>/);
      assert.match(send2.body.items[0].text, /<conversation_history>/);

      // Ephemeral turn deletes cascade on completion
      fake.enqueueScenario({ text: ['Ephemeral reply'] });
      const eph = await collectTurn(
        runtime.runTurn({
          ephemeral: true,
          modelId: 'gemini-3-flash',
          systemPrompt: '',
          tools: [],
          messages: [userMsg('One-off')],
        }),
      );
      assert.equal(eph.text, 'Ephemeral reply');
      // Wait a microtask for best-effort DeleteCascadeTrajectory
      await new Promise((r) => setTimeout(r, 20));
      assert.ok(
        fake.rpcLog.some((r) => r.method === 'DeleteCascadeTrajectory'),
        'Expected DeleteCascadeTrajectory for ephemeral turn',
      );

      // Non-image model rejects image input with invalid_argument
      await assert.rejects(
        collectTurn(
          runtime.runTurn({
            ephemeral: true,
            modelId: 'text-only-model',
            systemPrompt: '',
            tools: [],
            messages: [
              userMsg('Look at this', [{ mimeType: 'image/png', inlineData: 'AAAA' }]),
            ],
          }),
        ),
        (err) => {
          assert.ok(err instanceof LgsvrError);
          assert.equal(err.code, 'invalid_argument');
          return true;
        },
      );
    } finally {
      await runtime.dispose();
    }
  });

  it('9. recovers seamlessly from unexpected serverHandle.onExit crash via respawn + Step 6', async () => {
    const { runtime, fakes } = createTestRuntime();
    try {
      await runtime.listModels();
      const fake1 = fakes[0];

      // Establish a session and park a tool call on fake1
      fake1.enqueueScenario({
        toolBatches: [[{ id: 'tc-crash', name: 'read_file', args: { path: 'a.txt' } }]],
        postToolText: ['never reached'],
      });
      const parked = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-crash',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('before crash')],
        }),
      );
      assert.equal(parked.toolCalls?.length, 1);
      assert.equal(runtime.parkedSessionCount, 1);

      // Simulate unexpected crash of language_server.exe
      await fake1.simulateExit(1, null);

      assert.equal(runtime.getStatus().running, false);
      assert.equal(runtime.parkedSessionCount, 0);
      assert.equal(runtime.getStatus().liveSessionCount, 0);

      // Next turn respawns server (fakes[1]), re-advertises tools, and recovers via Step 6 + <conversation_history>
      const recovered = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-crash',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [
            userMsg('before crash'),
            assistantMsg('', '', parked.toolCalls),
            toolResultMsg('tc-crash', 'read_file', 'data'),
            userMsg('continue after crash'),
          ],
        }),
      );

      assert.equal(fakes.length, 2);
      assert.ok(recovered.doneEvent);
      const fake2 = fakes[1];
      assert.equal(fake2.rpcLog.filter((r) => r.method === 'RefreshMcpServers').length, 1);
      assert.equal(fake2.rpcLog.filter((r) => r.method === 'StartCascade').length, 1);
      const sendAfterCrash = fake2.rpcLog.find((r) => r.method === 'SendUserCascadeMessage');
      assert.match(sendAfterCrash.body.items[0].text, /<conversation_history>/);
      assert.match(sendAfterCrash.body.items[0].text, /continue after crash/);
    } finally {
      await runtime.dispose();
    }
  });

  it('10. cleans up all turns, sessions, server, and MCP bridge on dispose(), supports quota & idle eviction', async () => {
    const { runtime, fakes } = createTestRuntime({ idleSessionTtlMs: 30 });
    try {
      const quota = await runtime.getQuota({ mode: 'remaining' });
      assert.ok(quota.models.length >= 2);
      assert.match(quota.summary, /85% remaining/);

      const fake = fakes[0];
      fake.enqueueScenario({ text: ['idle me'] });
      await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-idle',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: '',
          tools: [],
          messages: [userMsg('hi')],
        }),
      );
      assert.equal(runtime.getStatus().liveSessionCount, 1);

      // Wait past idleSessionTtlMs and sweep
      await new Promise((r) => setTimeout(r, 50));
      const evicted = await runtime.sweepIdleSessions();
      assert.equal(evicted, 1);
      assert.equal(runtime.getStatus().liveSessionCount, 0);

      // Park a turn, then call dispose()
      fake.enqueueScenario({
        toolBatches: [[{ id: 'tc-disp', name: 'read_file', args: { path: 'z.txt' } }]],
      });
      await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-disp',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: '',
          tools: [TOOL_READ],
          messages: [userMsg('park before dispose')],
        }),
      );
      assert.equal(runtime.parkedSessionCount, 1);

      await runtime.dispose();
      const status = runtime.getStatus();
      assert.equal(status.disposed, true);
      assert.equal(status.running, false);
      assert.equal(status.liveSessionCount, 0);
      assert.equal(status.parkedSessionCount, 0);
      assert.equal(status.mcpUrl, null);

      // Subsequent runTurn rejects with failed_precondition
      await assert.rejects(
        collectTurn(
          runtime.runTurn({
            ephemeral: true,
            modelId: 'gemini-3-flash',
            systemPrompt: '',
            tools: [],
            messages: [userMsg('after dispose')],
          }),
        ),
        (err) => {
          assert.ok(err instanceof LgsvrError);
          assert.equal(err.code, 'failed_precondition');
          return true;
        },
      );
    } finally {
      await runtime.dispose();
    }
  });

  it('11. unbinds McpBridge handler outside activeTurnLock, enforces conversation_id match, and skips Step 4/5 on non-user-only tail', async () => {
    let capturedMcpUrl = null;
    let capturedMcpToken = null;
    const fakes = [];
    const runtime = new LgsvrRuntime(
      { microSettleMs: 15, sseKeepaliveMs: 5_000 },
      {
        async startServer(mcpUrl, mcpToken) {
          capturedMcpUrl = mcpUrl;
          capturedMcpToken = mcpToken;
          const fake = await createFakeLgsvr({ mcpUrl, mcpToken });
          fakes.push(fake);
          return fake.toServerHandle();
        },
      },
    );

    try {
      await runtime.listModels();
      const fake = fakes[0];

      // 11a. Outside activeTurnLock (idle), tools/call must immediately return JSON-RPC -32000
      const strayIdle = await postMcpRpc(capturedMcpUrl, capturedMcpToken, {
        jsonrpc: '2.0',
        id: 9001,
        method: 'tools/call',
        params: { name: 'read_file', arguments: { path: 'a.txt' } },
      });
      assert.equal(strayIdle.jsonrpc?.error?.code, -32000);

      // 11b. During an active turn, mismatched _meta["antigravity.google/conversation_id"] MUST return -32000
      let mismatchRes = null;
      fake.enqueueScenario(async (ctx) => {
        ctx.appendStep({
          type: 'CORTEX_STEP_TYPE_USER_INPUT',
          status: 'CORTEX_STEP_STATUS_DONE',
        });
        // While activeTurnLock is held for ctx.cascadeId, probe McpBridge with a wrong conversation_id
        mismatchRes = await postMcpRpc(capturedMcpUrl, capturedMcpToken, {
          jsonrpc: '2.0',
          id: 9003,
          method: 'tools/call',
          params: {
            name: 'read_file',
            arguments: { path: 'secret.txt' },
            _meta: { 'antigravity.google/conversation_id': 'wrong-cascade-id' },
          },
        });
        const pIdx = ctx.appendStep({
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_DONE',
          plannerResponse: { response: 'checked mismatch' },
        });
        ctx.pushUpdate({
          status: 'CASCADE_RUN_STATUS_RUNNING',
          mainTrajectoryUpdate: {
            stepsUpdate: { indices: [pIdx], steps: [ctx.cascade.steps[pIdx]] },
          },
        });
        ctx.addUsage({ inputTokens: 5, outputTokens: 5 });
        ctx.pushUpdate({ status: 'CASCADE_RUN_STATUS_IDLE' });
      });
      const mismatchTurn = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-mismatch',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('check mismatch')],
        }),
      );
      assert.equal(mismatchTurn.text, 'checked mismatch');
      assert.equal(mismatchRes?.jsonrpc?.error?.code, -32000);
      await runtime.resetSession('sess-mismatch');

      // 11c. Park a turn, then verify handler is unbound while parked (stray call gets -32000)
      fake.enqueueScenario({
        toolBatches: [[{ id: 'tc-bind', name: 'read_file', args: { path: 'a.txt' } }]],
        postToolText: ['done'],
      });
      const p1 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-bind',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('run tool')],
        }),
      );
      assert.equal(p1.toolCalls?.length, 1);

      const strayWhileParked = await postMcpRpc(capturedMcpUrl, capturedMcpToken, {
        jsonrpc: '2.0',
        id: 9002,
        method: 'tools/call',
        params: { name: 'read_file', arguments: { path: 'b.txt' } },
      });
      assert.equal(strayWhileParked.jsonrpc?.error?.code, -32000);

      // Resume & settle cleanly
      const p2 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-bind',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [
            userMsg('run tool'),
            assistantMsg('', '', p1.toolCalls),
            toolResultMsg('tc-bind', 'read_file', 'ok'),
          ],
        }),
      );
      assert.equal(p2.text, 'done');

      // 11c. Non-user-only tail (contains an extra assistant message after anchor) MUST skip Step 4 & Step 5 and use Step 6
      const startsBefore = fake.rpcLog.filter((r) => r.method === 'StartCascade').length;
      const revertsBefore = fake.rpcLog.filter((r) => r.method === 'RevertToCascadeStep').length;
      const forksBefore = fake.rpcLog.filter((r) => r.method === 'ForkConversation').length;

      fake.enqueueScenario({ text: ['fresh-non-user-tail'] });
      const nonUserTail = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-bind',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [
            userMsg('run tool'),
            assistantMsg('', '', p1.toolCalls),
            toolResultMsg('tc-bind', 'read_file', 'ok'),
            assistantMsg('done'),
            userMsg('q2'),
            assistantMsg('synthetic a2'),
            userMsg('q3'),
          ],
        }),
      );
      assert.equal(nonUserTail.text, 'fresh-non-user-tail');
      assert.equal(fake.rpcLog.filter((r) => r.method === 'RevertToCascadeStep').length, revertsBefore);
      assert.equal(fake.rpcLog.filter((r) => r.method === 'ForkConversation').length, forksBefore);
      assert.equal(fake.rpcLog.filter((r) => r.method === 'StartCascade').length, startsBefore + 1);

      // 11d. resetSession removes session and calls DeleteCascadeTrajectory
      await runtime.resetSession('sess-bind');
      assert.equal(runtime.getStatus().liveSessionCount, 0);
    } finally {
      await runtime.dispose();
    }
  });

  it('12. prevents orphaned parkedSessionCount leak when onExit fires while tool_use is buffered before consumer pulls it', async () => {
    const { runtime, fakes } = createTestRuntime();
    try {
      await runtime.listModels();
      const fake1 = fakes[0];

      fake1.enqueueScenario({
        preToolText: ['step1'],
        toolBatches: [[{ id: 'tc-race', name: 'read_file', args: { path: 'race.txt' } }]],
        postToolText: ['unreachable'],
      });

      const gen = runtime.runTurn({
        sessionId: 'sess-race',
        ephemeral: false,
        modelId: 'gemini-3-flash',
        systemPrompt: 'sys',
        tools: [TOOL_READ],
        messages: [userMsg('trigger race')],
      });

      // Pull the first text_delta so the turn is actively running and tool_use gets buffered right behind it
      const first = await gen.next();
      assert.equal(first.done, false);
      assert.equal(first.value.type, 'text_delta');

      // Wait briefly so TurnCoordinator buffers tool_use in #pendingEvents before we pull again
      await new Promise((r) => setTimeout(r, 40));

      // Fire unexpected server crash BEFORE consumer pulls the buffered tool_use event
      await fake1.simulateExit(1, null);
      assert.equal(runtime.parkedSessionCount, 0);

      // Drain remaining events from the generator — must NOT re-mark session parked!
      const rest = [];
      for await (const ev of gen) {
        rest.push(ev);
      }
      assert.equal(runtime.parkedSessionCount, 0);
      assert.ok(
        !rest.some((ev) => ev.type === 'tool_use'),
        'Invalidated buffered tool_use must not be yielded as resumable',
      );
      assert.ok(
        rest.some((ev) => ev.type === 'error' && ev.error.code === 'canceled'),
        'Expected cancellation error after onExit invalidated buffered tool_use',
      );

      // Next turn with DIFFERENT tools must respawn & refresh MCP without deadlocking on parkedSessionCount
      const nextRes = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-race',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ, TOOL_WRITE],
          messages: [userMsg('after race')],
        }),
      );
      assert.equal(fakes.length, 2);
      assert.ok(nextRes.doneEvent);
      assert.equal(runtime.parkedSessionCount, 0);
    } finally {
      await runtime.dispose();
    }
  });

  it('13. isolates caller AbortSignals in #ensureStarted and cleans up McpBridge on dispose() during startup', async () => {
    // 13a. Concurrent #ensureStarted: Caller A aborts while Caller B still succeeds
    let releaseStart;
    const startGate = new Promise((r) => {
      releaseStart = r;
    });
    const fakes1 = [];
    const runtime1 = new LgsvrRuntime(
      { microSettleMs: 15, sseKeepaliveMs: 5_000 },
      {
        async startServer(mcpUrl, mcpToken) {
          await startGate;
          const fake = await createFakeLgsvr({ mcpUrl, mcpToken });
          fakes1.push(fake);
          return fake.toServerHandle();
        },
      },
    );

    try {
      const abortA = new AbortController();
      const pA = runtime1.listModels({ signal: abortA.signal });
      const pB = runtime1.listModels();

      await new Promise((r) => setTimeout(r, 20));
      abortA.abort(new Error('caller A aborted'));

      await assert.rejects(pA, (err) => {
        assert.ok(err instanceof LgsvrError);
        assert.equal(err.code, 'canceled');
        return true;
      });

      releaseStart();
      const modelsB = await pB;
      assert.ok(modelsB.length >= 2);
      assert.equal(fakes1.length, 1);
    } finally {
      await runtime1.dispose();
    }

    // 13b. dispose() during startServer leaves no leaked McpBridge
    let releaseStart2;
    const startGate2 = new Promise((r) => {
      releaseStart2 = r;
    });
    let leakedMcpUrl = null;
    let leakedMcpToken = null;
    let fake2Disposed = false;

    const runtime2 = new LgsvrRuntime(
      { microSettleMs: 15, sseKeepaliveMs: 5_000 },
      {
        async startServer(mcpUrl, mcpToken) {
          leakedMcpUrl = mcpUrl;
          leakedMcpToken = mcpToken;
          await startGate2;
          const fake = await createFakeLgsvr({ mcpUrl, mcpToken });
          const handle = fake.toServerHandle();
          return {
            ...handle,
            async dispose() {
              fake2Disposed = true;
              await handle.dispose();
            },
          };
        },
      },
    );

    const pendingStart = runtime2.listModels();
    await new Promise((r) => setTimeout(r, 20));
    assert.ok(leakedMcpUrl, 'McpBridge should have been created before startServer');

    const disposePromise = runtime2.dispose();
    releaseStart2();

    await assert.rejects(pendingStart, (err) => {
      assert.ok(err instanceof LgsvrError);
      assert.equal(err.code, 'canceled');
      return true;
    });
    await disposePromise;

    assert.equal(fake2Disposed, true);
    assert.equal(runtime2.getStatus().mcpUrl, null);
    // Verify McpBridge HTTP socket is actually closed (no leaked listener)
    await assert.rejects(
      postMcpRpc(leakedMcpUrl, leakedMcpToken, {
        jsonrpc: '2.0',
        id: 1,
        method: 'ping',
      }),
    );
  });

  it('14. rejects extra or duplicate toolResult messages in Step 1 (falling through to Step 2) and skips CancelCascadeInvocation on settled ephemeral turns', async () => {
    const { runtime, fakes } = createTestRuntime();
    try {
      await runtime.listModels();
      const fake = fakes[0];

      // 14a. Extra toolResult ID -> Step 1 returns null -> Step 2 cancels parked turn
      fake.enqueueScenario({
        toolBatches: [[{ id: 'tc-only', name: 'read_file', args: { path: 'a.txt' } }]],
        postToolText: ['should not resume'],
      });
      const p1 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-extra-tr',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('run once')],
        }),
      );
      assert.equal(p1.toolCalls?.length, 1);

      const cancelsBeforeExtra = fake.rpcLog.filter((r) => r.method === 'CancelCascadeInvocation').length;
      fake.enqueueScenario({ text: ['fresh after extra'] });
      const extraRes = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-extra-tr',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [
            userMsg('run once'),
            assistantMsg('', '', p1.toolCalls),
            toolResultMsg('tc-only', 'read_file', 'ok'),
            toolResultMsg('tc-extra', 'read_file', 'unexpected'),
          ],
        }),
      );
      assert.equal(extraRes.text, 'fresh after extra');
      assert.equal(
        fake.rpcLog.filter((r) => r.method === 'CancelCascadeInvocation').length,
        cancelsBeforeExtra + 1,
      );

      // 14b. Duplicate toolResult ID -> Step 1 returns null -> Step 2 cancels parked turn
      fake.enqueueScenario({
        toolBatches: [[{ id: 'tc-dup', name: 'read_file', args: { path: 'b.txt' } }]],
        postToolText: ['should not resume dup'],
      });
      const p2 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-dup-tr',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('run dup')],
        }),
      );
      assert.equal(p2.toolCalls?.length, 1);

      const cancelsBeforeDup = fake.rpcLog.filter((r) => r.method === 'CancelCascadeInvocation').length;
      fake.enqueueScenario({ text: ['fresh after dup'] });
      const dupRes = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-dup-tr',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [
            userMsg('run dup'),
            assistantMsg('', '', p2.toolCalls),
            toolResultMsg('tc-dup', 'read_file', 'ok-1'),
            toolResultMsg('tc-dup', 'read_file', 'ok-2'),
          ],
        }),
      );
      assert.equal(dupRes.text, 'fresh after dup');
      assert.equal(
        fake.rpcLog.filter((r) => r.method === 'CancelCascadeInvocation').length,
        cancelsBeforeDup + 1,
      );

      // 14c. Settled ephemeral turn MUST NOT issue redundant CancelCascadeInvocation
      const cancelsBeforeEph = fake.rpcLog.filter((r) => r.method === 'CancelCascadeInvocation').length;
      fake.enqueueScenario({ text: ['ephemeral settled cleanly'] });
      const eph = await collectTurn(
        runtime.runTurn({
          ephemeral: true,
          modelId: 'gemini-3-flash',
          systemPrompt: '',
          tools: [TOOL_READ],
          messages: [userMsg('clean ephemeral')],
        }),
      );
      assert.equal(eph.text, 'ephemeral settled cleanly');
      await new Promise((r) => setTimeout(r, 20));
      assert.equal(
        fake.rpcLog.filter((r) => r.method === 'CancelCascadeInvocation').length,
        cancelsBeforeEph,
      );
    } finally {
      await runtime.dispose();
    }
  });
});
