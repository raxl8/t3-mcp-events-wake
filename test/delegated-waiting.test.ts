import assert from "node:assert/strict";
import test from "node:test";

import { ingestEvent, parseThreadList, parseThreadRead, wakesFromSnapshot } from "../src/domain.ts";
import { emptyRegistration, nextRegistration, runningRegistration } from "../src/registration-state.ts";
import { TransientError } from "../src/session.ts";
import { evaluateWorkstreamProof, parseThreadWait } from "../src/workstream.ts";
import {
  ENV_ID,
  START,
  inputEvent,
  readPayload,
  run,
  settledEvent,
  watchEvent,
  withBridge,
  type Bridge,
  type Post,
} from "./settle-harness.ts";

const LIVE = "mcp:launch:ce5a8a7690a97412b6d75e4a064922e008bd16d06829131c191e578864c95e41";
const RUN5 = run(5, LIVE);
const WHEN = new Date(START).toISOString();
const GAP = { type: "thread.run_settled", truncated: true } as const;
const FIVE = Array.from({ length: 5 }, () => "completed");
const SUBAGENT = {
  taskId: "node:delegated-task:1",
  runId: RUN5,
  kind: "subagent",
  childThreadId: "thread:delegated-task:1",
};

const payload = (extra: Record<string, unknown> = {}) => readPayload(FIVE, extra, LIVE);
/** `t3_thread_read` of a parent that waits only on a delegated task. */
const delegating = payload({ status: "waiting", pendingBackgroundTasks: [SUBAGENT] });
const finished = payload({ pendingBackgroundTasks: [] });
/** A server that sends none of the fields that say whether input is pending. */
const legacy = (status: string, runStatus = "completed") => ({
  thread: { threadId: LIVE, status, latestRunId: RUN5, activeRunId: null },
  recentRuns: [{ runId: RUN5, status: runStatus, completedAt: WHEN }],
});

const timedOut = { threadId: LIVE, runId: RUN5, status: "completed", timedOut: true };
const answered = { ...timedOut, timedOut: false, resultRun: { runId: RUN5, status: "completed" } };

const blocking: Array<[string, unknown]> = [
  ["waiting, count 0", payload({ status: "waiting" })],
  ["waiting, count 0 beside the thread", { ...legacy("waiting"), pendingRequestCount: 0 }],
  ["waiting, waitingForInput false", payload({ status: "waiting", pendingRequestCount: undefined, waitingForInput: false })],
  ["waiting, live fixture", delegating],
  ["idle, subagent", payload({ pendingBackgroundTasks: [SUBAGENT] })],
  ["idle, background task", payload({ pendingBackgroundTasks: [{ taskId: "t", kind: "background_task" }] })],
  ["idle, awaited command", payload({ pendingBackgroundTasks: [{ taskId: "t", kind: "command", awaited: true }] })],
];
const nonBlocking: Array<[string, unknown]> = ["command", "monitor"].map((kind) => [
  `idle, unawaited ${kind}`,
  payload({ pendingBackgroundTasks: [{ taskId: "t", kind }] }),
]);
const asking: Array<[string, unknown, string | null]> = [
  ["count", payload({ status: "waiting", pendingRequestCount: 1 }), null],
  ["requests", payload({ status: "waiting", pendingRequests: [{ requestId: "q-1", kind: "approval" }] }), "q-1"],
  ["question ids", payload({ status: "waiting", pendingQuestionRequestIds: ["q-1"] }), "q-1"],
  ["waitingForInput", payload({ status: "waiting", waitingForInput: true, pendingBackgroundTasks: [SUBAGENT] }), null],
  ["legacy thread status", legacy("waiting"), null],
];

function view(raw: unknown) {
  const parsed = parseThreadRead(raw);
  assert.ok(parsed);
  return parsed;
}

function verdict(read: unknown, wait: unknown = answered): string {
  const parsed = parseThreadWait(wait);
  assert.ok(parsed);
  return evaluateWorkstreamProof({
    threadId: LIVE,
    wait: parsed,
    read: view(read),
    seenBeforeRunId: RUN5,
    minRequiredRunId: RUN5,
    fallbackOutcome: "completed",
  }).kind;
}

const registration = emptyRegistration({
  environmentId: ENV_ID,
  threadId: LIVE,
  runId: null,
  projectId: null,
  title: null,
  link: null,
  registeredAt: WHEN,
});
const snapshotTypes = (raw: unknown) => wakesFromSnapshot(registration, view(raw), WHEN).map((wake) => wake.body.eventType);

/** A registration that the next idle snapshot could retire. */
function registerRetirable(bridge: Bridge): void {
  bridge.register(LIVE, {
    settledRunId: run(4, LIVE),
    lastKnownStatus: "turn_ended",
    lastOutcome: "completed",
    lastNoticeClass: "coding_round_finished",
    prWatchEnded: true,
  });
}

test("delegated work holds a thread and never counts as a question", () => {
  for (const [name, read] of blocking) {
    assert.equal(verdict(read), "hold", name);
    assert.equal(verdict(read, { ...answered, resultRun: undefined }), "hold", `${name}, no resultRun`);
    assert.deepEqual(snapshotTypes(read), [], name);
    const row = runningRegistration({ ...registration, lastKnownStatus: "turn_ended", prWatchEnded: true }, view(read));
    assert.equal(row.lastKnownStatus, "running", name);
    assert.equal(row.prWatchEnded, false, name);
  }
});

test("a command or monitor that nobody awaits does not hold a thread", () => {
  for (const [name, read] of nonBlocking) {
    assert.equal(verdict(read), "proven", name);
    assert.deepEqual(snapshotTypes(read), ["thread.run_settled"], name);
  }
});

test("every way T3 reports pending input is a question", () => {
  for (const [name, read] of asking) {
    assert.equal(verdict(read), "pending_input", name);
    assert.equal(snapshotTypes(read).filter((type) => type === "thread.needs_input").length, 1, name);
  }
  assert.deepEqual(snapshotTypes(legacy("running", "waiting")), ["thread.needs_input"], "legacy run status");
});

test("a question beside running delegated work is sent without an early settle", () => {
  const both = payload({ pendingRequestCount: 1, pendingBackgroundTasks: [SUBAGENT] });
  assert.deepEqual(snapshotTypes(both), ["thread.needs_input"]);
  assert.equal(verdict(both), "pending_input");
});

test("a held thread asks only when input is pending, both when the wait times out and after it", async () => {
  for (const wait of [timedOut, answered]) {
    for (const [name, read] of blocking) {
      await withBridge(async (bridge) => {
        bridge.register(LIVE);
        bridge.t3.wait = wait;
        bridge.t3.read = read;
        assert.deepEqual(brief(await bridge.settle(settledEvent(5, {}, LIVE), 3)), SETTLED, name);
        assert.equal(bridge.held().length, 1, name);
      });
    }
    for (const [name, read, requestId] of asking) {
      await withBridge(async (bridge) => {
        bridge.register(LIVE);
        bridge.t3.wait = wait;
        bridge.t3.read = read;
        const wakes = await bridge.settle(settledEvent(5, {}, LIVE), 3);
        assert.deepEqual(
          wakes.map((wake) => [wake.eventType, wake.requestId]),
          [
            ["thread.run_settled", null],
            ["thread.needs_input", requestId],
          ],
          name,
        );
        assert.equal(bridge.held().length, 1, name);
      });
    }
  }
});

test("a live settle with delegated work wakes at once, stays held, and is not sent again when that work ends", async () => {
  await withBridge(async (bridge) => {
    bridge.register(LIVE);
    bridge.t3.read = delegating;
    bridge.t3.wait = timedOut;
    assert.deepEqual(brief(await bridge.settle(settledEvent(5, {}, LIVE), 3)), SETTLED);
    assert.equal(bridge.held()[0]?.lastReason, "delegated work still active");
    bridge.t3.wait = answered;
    assert.deepEqual(await bridge.cycle([], 2), [], "the read after the wait still shows the task");
    assert.deepEqual(await bridge.cycle([GAP]), [], "a gap during the hold adds nothing");
    assert.equal(bridge.held().length, 1);

    bridge.t3.read = finished;
    assert.deepEqual(await bridge.cycle([], 3), [], "already announced when it settled");
    assert.deepEqual(bridge.held(), []);
  });
});

test("a gap snapshot with delegated work keeps the thread and wakes once after that work ends", async () => {
  await withBridge(
    async (bridge) => {
      registerRetirable(bridge);
      bridge.t3.read = delegating;
      bridge.t3.wait = answered;
      assert.deepEqual(brief(await bridge.cycle([GAP], 3)), SETTLED);
      const row = bridge.store.listRegistrations()[0];
      assert.equal(row?.lastKnownStatus, "running");
      assert.equal(row?.prWatchEnded, false);

      // T3 sent the settle of run 5 inside the gap, so no event announces the end of the task.
      bridge.t3.read = finished;
      assert.deepEqual(await bridge.cycle([], 3), [], "already announced from the gap snapshot");
      const reads = bridge.t3.reads.length;
      assert.deepEqual(await bridge.cycle([], 3), []);
      assert.equal(bridge.t3.reads.length, reads, "a delivered thread is not read again");
    },
    { autoUnregister: true },
  );
});

test("a thread whose settle was already sent is not read again while it delegates", async () => {
  await withBridge(async (bridge) => {
    bridge.register(LIVE, { settledRunId: RUN5 });
    bridge.t3.read = delegating;
    assert.deepEqual(await bridge.cycle([GAP]), []);
    const reads = bridge.t3.reads.length;
    assert.deepEqual(await bridge.cycle([], 3), []);
    assert.equal(bridge.t3.reads.length, reads);
  });
});

test("a thread list row carries its pending input and background tasks", () => {
  const row = { threadId: LIVE, waitingForInput: false, pendingBackgroundTasks: [SUBAGENT, "junk"] };
  for (const entry of [row, { ...row, thread: { threadId: LIVE } }]) {
    const [item] = parseThreadList({ threads: [entry] }, ENV_ID);
    assert.equal(item?.waitingForInput, false);
    assert.deepEqual(item?.pendingBackgroundTasks, [{ ...SUBAGENT, awaited: false }]);
  }
});

const UNSUPPORTED = { result: { available: false, reason: "unsupported" } };
const foreign = { ...answered, resultRun: { runId: run(1, "mcp:launch:other"), status: "completed" } };
/** The latest run is parked on delegated work while the thread header already says idle. */
const parked = (extra: Record<string, unknown> = {}) =>
  readPayload([...FIVE.slice(1), "waiting"], { status: "idle", ...extra }, LIVE);
const brief = (wakes: Post[]) => wakes.map((wake) => [wake.eventType, wake.requestId ?? wake.runId]);
const SETTLED = [["thread.run_settled", RUN5]];

test("a question found with a withheld settle does not cancel that settle", async () => {
  for (const wait of [timedOut, UNSUPPORTED]) {
    await withBridge(
      async (bridge) => {
        bridge.register(LIVE);
        bridge.t3.wait = wait;
        bridge.t3.read = payload({
          status: "waiting",
          pendingRequests: [{ requestId: "q-1", kind: "approval" }],
          pendingBackgroundTasks: [SUBAGENT],
        });
        assert.deepEqual(brief(await bridge.cycle([GAP], 3)), [
          ["thread.needs_input", "q-1"],
          ["thread.run_settled", RUN5],
        ]);
        bridge.t3.wait = wait === timedOut ? answered : UNSUPPORTED;
        bridge.t3.read = finished;
        assert.deepEqual(await bridge.cycle([], 3), []);
        assert.deepEqual(bridge.store.listRegistrations(), []);
      },
      { autoUnregister: true },
    );
  }
});

test("a watch that ends during delegated work neither cancels the settle nor keeps the thread registered", async () => {
  await withBridge(
    async (bridge) => {
      bridge.register(LIVE, { link: "https://github.com/acme/widget/pull/1" });
      bridge.t3.read = delegating;
      bridge.t3.wait = timedOut;
      assert.deepEqual(brief(await bridge.cycle([GAP])), SETTLED);
      const ended = watchEvent("w-1", "acme/widget#1 merged", { threadId: LIVE, watchEnded: true });
      assert.equal((await bridge.cycle([{ type: "pr.watch_wake", events: [ended] }])).length, 1);
      assert.deepEqual(await bridge.cycle([GAP]), []);
      assert.equal(bridge.store.listRegistrations().length, 1);

      bridge.t3.read = finished;
      bridge.t3.wait = answered;
      assert.deepEqual(await bridge.cycle([], 3), []);
      assert.deepEqual(bridge.store.listRegistrations(), []);
    },
    { autoUnregister: true },
  );
});

test("a live question or watch wake leaves an owed snapshot owed", () => {
  const events = [
    { claimedType: "thread.needs_input", event: inputEvent("q-1", { threadId: LIVE, runId: RUN5 }) },
    { claimedType: "pr.watch_wake", event: watchEvent("w-1", "acme/widget#1 merged", { threadId: LIVE }) },
    { claimedType: "thread.run_settled", event: settledEvent(5, {}, LIVE) },
  ] as const;
  for (const { claimedType, event } of events) {
    const ingress = ingestEvent({
      claimedType,
      event,
      registrations: [registration],
      whitelist: { environmentIds: [], threadIds: [], runIds: [] },
      includeSubagentChildren: false,
    });
    assert.equal(ingress.disposition, "wake");
    if (ingress.disposition !== "wake") continue;
    assert.equal(nextRegistration(registration, ingress.wake).snapshotted, claimedType === "thread.run_settled");
    assert.equal(nextRegistration(registration, ingress.wake, view(finished)).snapshotted, true);
  }
});

test("snapshot recovery keeps watching for delegated questions", async () => {
  await withBridge(async (bridge) => {
    bridge.register(LIVE);
    bridge.t3.read = delegating;
    bridge.t3.wait = timedOut;
    assert.deepEqual(brief(await bridge.cycle([GAP])), SETTLED);

    const child = inputEvent("q-child", { parentThreadId: LIVE, isSubagentChild: true }, "thread:delegated-task:1");
    const wakes = await bridge.cycle([{ type: "thread.needs_input", events: [child] }]);
    assert.deepEqual(wakes.map((wake) => [wake.threadId, wake.requestId]), [[LIVE, "q-child"]]);

    bridge.t3.wait = { ...timedOut, timedOut: false, pendingQuestionRequestIds: ["q-wait"] };
    assert.deepEqual(brief(await bridge.cycle([], 2)), [["thread.needs_input", "q-wait"]]);

    bridge.t3.read = finished;
    bridge.t3.wait = answered;
    assert.deepEqual(await bridge.cycle([], 2), []);
  });
});

test("a registration for one run keeps its settle while the thread works on a newer run", async () => {
  await withBridge(async (bridge) => {
    bridge.register(LIVE, { runId: RUN5 });
    bridge.t3.read = readPayload([...FIVE, "running"], { pendingBackgroundTasks: [SUBAGENT] }, LIVE);
    bridge.t3.wait = timedOut;
    assert.deepEqual(brief(await bridge.cycle([GAP], 3)), SETTLED);
    assert.equal(bridge.held()[0]?.triggerRunId, RUN5);

    bridge.t3.read = readPayload([...FIVE, "completed"], { pendingBackgroundTasks: [] }, LIVE);
    bridge.t3.wait = answered;
    assert.deepEqual(await bridge.cycle([], 3), []);
  });
});

test("a check without a usable answer never ends a hold while delegated work shows", async () => {
  const failures: Array<[string, unknown]> = [
    ["foreign result", foreign],
    ["other thread", { ...answered, threadId: "mcp:launch:other" }],
    ["unsupported", UNSUPPORTED],
    ["tool error", { result: { available: false, reason: "error", transient: false, message: "boom" } }],
    ["transient error", { result: { available: false, reason: "error", transient: true, message: "network" } }],
  ];
  for (const [name, wait] of failures) {
    for (const start of [settledEvent(5, {}, LIVE), undefined]) {
      await withBridge(async (bridge) => {
        bridge.register(LIVE);
        bridge.t3.read = delegating;
        bridge.t3.wait = wait;
        const page = { type: "thread.run_settled" as const, ...(start ? { events: [start] } : { truncated: true }) };
        assert.deepEqual(brief(await bridge.cycle([page], 5)), SETTLED, name);
        assert.equal(bridge.held()[0]?.probeFailures, 0, name);
        bridge.t3.read = finished;
        assert.deepEqual(await bridge.cycle([], 4), [], name);
      });
    }
  }
});

test("one failed read does not end a hold on a server without t3_thread_wait", async () => {
  await withBridge(async (bridge) => {
    bridge.register(LIVE);
    bridge.t3.read = delegating;
    assert.deepEqual(brief(await bridge.settle(settledEvent(5, {}, LIVE))), SETTLED);
    bridge.t3.read = new TransientError("network");
    assert.deepEqual(await bridge.cycle(), []);
    bridge.t3.read = delegating;
    assert.deepEqual(await bridge.cycle(), []);
    assert.equal(bridge.held()[0]?.probeFailures, 0);
    bridge.t3.read = new TransientError("network");
    assert.deepEqual(await bridge.cycle([], 3), [], "the fallback ends the hold without a second wake");
  });
});

test("a fresh settle outlives long delegated work, and one found too late is only recorded", async () => {
  await withBridge(async (bridge) => {
    bridge.register(LIVE);
    bridge.t3.read = delegating;
    bridge.t3.wait = timedOut;
    assert.deepEqual(brief(await bridge.cycle([GAP])), SETTLED);
    bridge.now += 31 * 60_000;
    assert.deepEqual(await bridge.cycle(), []);
    bridge.t3.read = finished;
    bridge.t3.wait = answered;
    assert.deepEqual(await bridge.cycle([], 2), []);
  });
  await withBridge(async (bridge) => {
    bridge.register(LIVE);
    bridge.now += 31 * 60_000;
    bridge.t3.read = delegating;
    assert.deepEqual(await bridge.cycle([GAP]), []);
    assert.deepEqual(bridge.held(), []);
    const reads = bridge.t3.reads.length;
    bridge.t3.read = finished;
    assert.deepEqual(await bridge.cycle([], 3), []);
    assert.equal(bridge.t3.reads.length, reads);
    assert.deepEqual(await bridge.cycle([GAP]), []);
  });
});

test("a run parked on delegated work under an idle header is followed until it ends", async () => {
  assert.equal(verdict(parked(), { ...answered, resultRun: undefined }), "hold");
  assert.deepEqual(snapshotTypes(parked()), []);
  await withBridge(async (bridge) => {
    bridge.register(LIVE);
    bridge.t3.read = parked();
    bridge.t3.wait = answered;
    assert.deepEqual(await bridge.cycle([GAP], 3), [], "a parked run has not settled yet");
    const reads = bridge.t3.reads.length;
    assert.deepEqual(await bridge.cycle([], 2), []);
    assert.equal(bridge.t3.reads.length, reads + 2);
    assert.equal(bridge.store.listRegistrations()[0]?.lastKnownStatus, "running");
    bridge.t3.read = finished;
    assert.deepEqual(brief(await bridge.cycle([], 2)), SETTLED);
  });
  await withBridge(async (bridge) => {
    bridge.register(LIVE);
    bridge.t3.read = parked();
    bridge.t3.wait = { ...answered, resultRun: undefined };
    assert.deepEqual(brief(await bridge.settle(settledEvent(5, {}, LIVE), 4)), SETTLED);
    assert.equal(bridge.held().length, 1);
  });
});

test("a legacy run status alone is a question on every path", async () => {
  const read = legacy("idle", "waiting");
  assert.equal(verdict(read), "pending_input");
  assert.deepEqual(snapshotTypes(read), ["thread.needs_input"]);
  for (const wait of [timedOut, answered]) {
    await withBridge(async (bridge) => {
      bridge.register(LIVE);
      bridge.t3.read = read;
      bridge.t3.wait = wait;
      const wakes = await bridge.settle(settledEvent(5, {}, LIVE), 3);
      assert.deepEqual(wakes.map((wake) => wake.eventType), ["thread.run_settled", "thread.needs_input"]);
      assert.equal(bridge.held().length, 1);
    });
  }
});

test("a thread that a snapshot will never wake for is not read on every cycle", async () => {
  const child = payload({
    status: "waiting",
    pendingBackgroundTasks: [SUBAGENT],
    parentThreadId: "mcp:launch:parent",
    relationshipToParent: "subagent",
  });
  const running = readPayload([...FIVE, "running"], { pendingBackgroundTasks: [SUBAGENT] }, LIVE);
  const excluded = { whitelist: { environmentIds: [], threadIds: [], runIds: [run(4, LIVE)] } };
  for (const [name, read, config] of [
    ["metadata-only child", child, {}],
    ["excluded completed run", delegating, excluded],
    ["excluded parked run", parked(), excluded],
    ["run still executing", running, {}],
  ] as const) {
    await withBridge(async (bridge) => {
      bridge.register(LIVE, { snapshotted: false });
      bridge.t3.read = read;
      assert.deepEqual(await bridge.cycle(), [], name);
      assert.equal(bridge.t3.reads.length, 1, name);
      assert.deepEqual(await bridge.cycle([], 3), [], name);
      assert.equal(bridge.t3.reads.length, 1, name);
    }, config);
  }
});

test("a registered child thread, which is never held, still gets its withheld settle", async () => {
  const child = "thread:delegated-task:registered";
  const childRun = run(1, child);
  const read = (extra: Record<string, unknown>) => readPayload(["completed"], extra, child);
  await withBridge(
    async (bridge) => {
      bridge.register(child);
      bridge.t3.read = read({
        pendingRequests: [{ requestId: "q-1", kind: "approval" }],
        pendingBackgroundTasks: [{ ...SUBAGENT, runId: childRun }],
      });
      assert.deepEqual(brief(await bridge.cycle([GAP], 2)), [["thread.needs_input", "q-1"]]);
      bridge.t3.read = read({ pendingBackgroundTasks: [] });
      assert.deepEqual(brief(await bridge.cycle([], 2)), [["thread.run_settled", childRun]]);
    },
    { includeSubagentChildren: true },
  );
});

test("a negative count is an explicit zero and the thread's own requests win", () => {
  assert.deepEqual(snapshotTypes({ ...legacy("waiting"), pendingRequestCount: -1 }), []);
  assert.equal(view({ ...legacy("waiting"), pendingRequestCount: -1 }).pendingRequestCount, 0);
  assert.equal(snapshotTypes({ ...legacy("waiting"), pendingRequestCount: Number.NaN }).includes("thread.needs_input"), true);
  const outer = { pendingRequests: [{ requestId: "outer", kind: "approval" }] };
  const inner = payload({ pendingRequests: [{ requestId: "inner", kind: "approval" }] });
  assert.deepEqual(view({ ...inner, ...outer }).pendingRequests.map((request) => request.requestId), ["inner"]);
  assert.deepEqual(view({ ...payload(), ...outer }).pendingRequests.map((request) => request.requestId), ["outer"]);
});
