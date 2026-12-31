import assert from "node:assert/strict";
import test from "node:test";

import { formatHumanWake } from "../src/channels.ts";
import {
  errorForRun,
  failedRunWakesFromSnapshot,
  formatErrorText,
  ingestEvent,
  parseThreadRead,
  wakesFromSnapshot,
  type RunSettledBody,
} from "../src/domain.ts";
import { emptyRegistration } from "../src/registration-state.ts";
import { ReauthRequiredError, TransientError } from "../src/session.ts";
import { parseStoredSettledWake } from "../src/store.ts";
import { requestThreadRead } from "../src/tool-call.ts";
import { evaluateWorkstreamProof, parseThreadWait } from "../src/workstream.ts";
import {
  ENV_ID,
  PAGED_READ_TOOL,
  PARENT,
  PROJECT_ID,
  START,
  answered,
  livePage,
  readPayload,
  run,
  settledEvent,
  withBridge,
  working,
  type Bridge,
  type Post,
} from "./settle-harness.ts";

const PROVIDER_ERROR = "Provider error: Request contains an invalid argument.";
const TITLE = "Renamed thread";
const PR_WATCH = { taskId: "pr-watch:1", runId: run(1), kind: "monitor", awaited: true };
const SUBAGENT = { taskId: "node:delegated-task:1", runId: run(1), kind: "subagent", awaited: true };
const GAP = { type: "thread.run_settled" as const, truncated: true };
/** An active thread is read in every cycle instead of every 15 seconds. */
const EVERY_CYCLE = { activeThreadCheckIntervalMs: 1 };

const errorItem = (ordinal: number, extra: Record<string, unknown> = {}) => ({
  type: "error",
  itemId: `error-${ordinal}`,
  runId: run(ordinal),
  position: ordinal * 10,
  title: "Provider error",
  text: "Request contains an invalid argument.",
  ...extra,
});

/** A read whose thread has been renamed since it was registered. */
const reading = (statuses: string[], items: unknown[] = [], thread: Record<string, unknown> = {}) => ({
  ...readPayload(statuses, { title: TITLE, ...thread }),
  items,
});

const failedEvent = (ordinal: number, extra: Record<string, unknown> = {}) =>
  settledEvent(ordinal, { outcome: "failed", ...extra });

const facts = (post: Post) => [post.threadId, post.runId, post.outcome, post.title, post.error];
const failure = (ordinal: number, error: string | undefined = PROVIDER_ERROR) => [
  PARENT,
  run(ordinal),
  "failed",
  TITLE,
  error,
];

test("a thread held behind a pull request watch wakes at once when its next run fails", async () => {
  await withBridge(async (bridge) => {
    bridge.register(PARENT, { title: null });
    bridge.t3.wait = { ...working, runId: run(1) };
    bridge.t3.read = reading(["completed"], [], { status: "waiting", pendingBackgroundTasks: [PR_WATCH] });
    assert.deepEqual((await bridge.settle(settledEvent(1))).map(facts), [[PARENT, run(1), "completed", undefined, undefined]]);
    assert.equal(bridge.held().length, 1);

    bridge.t3.read = reading(["completed", "failed"], [errorItem(2)], {
      status: "waiting",
      pendingBackgroundTasks: [PR_WATCH],
    });
    assert.deepEqual((await bridge.settle(failedEvent(2))).map(facts), [failure(2)]);
    assert.deepEqual(bridge.held(), []);
    assert.deepEqual(await bridge.settle(failedEvent(2), 3), [], "a replay");
    assert.deepEqual(await bridge.cycle([GAP], 3), [], "a snapshot of the same run");
  });
});

test("a live failure does not wait for delegated work or settle a newer run", async () => {
  await withBridge(async (bridge) => {
    bridge.register();
    bridge.t3.wait = working;
    bridge.t3.read = reading(["completed", "failed", "running"], [errorItem(2)], {
      pendingBackgroundTasks: [SUBAGENT],
    });
    const [wake, ...more] = await bridge.settle(failedEvent(2));
    assert.ok(wake);
    assert.deepEqual([facts(wake), more], [failure(2), []]);
    assert.equal(wake.eventId, failedEvent(2).eventId);
    assert.equal(bridge.t3.waits.length, 0, "t3_thread_wait can block for as long as the work runs");

    bridge.t3.wait = answered(3);
    bridge.t3.read = reading(["completed", "failed", "completed"], [errorItem(2)]);
    const newer = await bridge.settle(settledEvent(3));
    assert.deepEqual(newer.map(facts), [[PARENT, run(3), "completed", TITLE, undefined]]);
    assert.equal(newer.some((post) => "error" in post), false);
  });
});

test("auto-unregister keeps a failed thread while it still has work", async () => {
  for (const [name, statuses, tasks, registered] of [
    ["newer run", ["failed", "running"], [], 1],
    ["delegated work", ["failed"], [SUBAGENT], 1],
    ["nothing left", ["failed"], [], 0],
  ] as const) {
    await withBridge(async (bridge) => {
      bridge.register();
      bridge.t3.read = reading([...statuses], [], { pendingBackgroundTasks: tasks });
      assert.equal((await bridge.settle(failedEvent(1))).length, 1, name);
      assert.equal(bridge.store.listRegistrations().length, registered, name);
    }, { autoUnregister: true });
  }
});

test("a wait that answers with a failure ends a hold despite an open pull request watch", async () => {
  for (const status of ["idle", "waiting"]) {
    await withBridge(async (bridge) => {
      bridge.register();
      bridge.t3.wait = working;
      bridge.t3.read = reading(["completed"], [], { pendingBackgroundTasks: [PR_WATCH] });
      assert.deepEqual((await bridge.settle(settledEvent(1))).map((post) => post.runId), [run(1)]);
      bridge.t3.wait = answered(2, "failed");
      bridge.t3.read = reading(["completed", "failed"], [errorItem(2)], { status, pendingBackgroundTasks: [PR_WATCH] });
      assert.deepEqual((await bridge.cycle([], 3)).map(facts), [failure(2)], status);
    });
  }
});

test("open delegated work holds every proof except a failed latest run", () => {
  const cases: Array<[string, string, unknown, string[], Record<string, unknown>?]> = [
    ["both say failed", "proven", answered(2, "failed"), ["completed", "failed"]],
    ["header waits too", "proven", answered(2, "failed"), ["completed", "failed"], { status: "waiting" }],
    ["completed", "hold", answered(2), ["completed", "completed"]],
    ["the read disagrees", "hold", answered(2, "failed"), ["completed", "completed"]],
    ["the header disagrees", "hold", answered(2, "failed"), ["completed", "failed"], { status: "completed" }],
    ["a later run completed", "hold", answered(1, "failed"), ["failed", "completed"]],
    ["a later run is active", "hold", answered(1, "failed"), ["failed", "running"]],
    ["no run answers", "hold", { ...answered(2, "failed"), resultRun: undefined }, ["completed", "failed"]],
    ["a question is open", "pending_input", answered(2, "failed"), ["completed", "failed"], { pendingRequestCount: 1 }],
  ];
  for (const [name, expected, wait, statuses, thread] of cases) {
    const waited = parseThreadWait(wait);
    assert.ok(waited);
    const verdict = evaluateWorkstreamProof({
      threadId: PARENT,
      wait: waited,
      read: view(reading(statuses, [], { pendingBackgroundTasks: [PR_WATCH], ...thread })),
      seenBeforeRunId: run(2),
      minRequiredRunId: null,
      fallbackOutcome: "completed",
    });
    assert.equal(verdict.kind, expected, name);
    if (verdict.kind === "proven") assert.equal(verdict.outcome, "failed", name);
  }
});

test("a completed answer still waits for an open pull request watch", async () => {
  await withBridge(async (bridge) => {
    bridge.register();
    bridge.t3.wait = answered(1);
    bridge.t3.read = reading(["completed"], [], { pendingBackgroundTasks: [PR_WATCH] });
    assert.deepEqual((await bridge.settle(settledEvent(1), 3)).map(facts), [[PARENT, run(1), "completed", "fixture", undefined]]);
    assert.equal(bridge.held().length, 1);
    bridge.t3.read = reading(["completed"]);
    assert.deepEqual(await bridge.cycle(), [], "already announced when it settled");
  });
});

test("a failure that only a read shows ends the hold of an earlier turn", async () => {
  const answers: Array<[string, unknown]> = [
    ["the wait timed out", working],
    ["the wait answered for the earlier run", answered(1)],
    ["the wait stopped at a question", { ...working, timedOut: false, pendingQuestionRequestIds: ["q-1"] }],
    ["there is no wait", { result: { available: false, reason: "unsupported" } }],
    ["the wait failed", { result: { available: false, reason: "error", transient: true } }],
  ];
  for (const [name, wait] of answers) {
    await withBridge(async (bridge) => {
      bridge.register();
      bridge.t3.wait = working;
      bridge.t3.read = reading(["completed"], [], { pendingBackgroundTasks: [SUBAGENT] });
      assert.deepEqual((await bridge.settle(settledEvent(1))).map((post) => post.runId), [run(1)], name);
      bridge.t3.wait = wait;
      bridge.t3.read = reading(["completed", "failed"], [errorItem(2)], { pendingBackgroundTasks: [SUBAGENT] });
      const settles = (await bridge.cycle([], 3)).filter((post) => post.eventType === "thread.run_settled");
      assert.deepEqual(settles.map(facts), [failure(2)], name);
    });
  }
});

test("a read that lags behind the held turn does not end its hold with an older failure", async () => {
  await withBridge(async (bridge) => {
    bridge.register();
    bridge.t3.wait = working;
    bridge.t3.read = reading(["failed"], [errorItem(1)]);
    assert.deepEqual((await bridge.settle(settledEvent(2), 2)).map(facts), [[PARENT, run(2), "completed", "fixture", undefined]]);
    bridge.t3.wait = answered(2);
    bridge.t3.read = reading(["failed", "completed"], [errorItem(1)]);
    assert.deepEqual(await bridge.cycle(), [], "already announced, and the older failure is not this turn");
  });
});

test("a failure that answers for a held turn keeps its request for a person", async () => {
  await withBridge(async (bridge) => {
    bridge.register();
    bridge.t3.wait = working;
    bridge.t3.read = reading(["completed"], [], { pendingBackgroundTasks: [SUBAGENT] });
    await bridge.settle(settledEvent(1, { note: "NEEDS ALEXIAN" }));
    bridge.t3.read = reading(["completed", "failed"], [errorItem(2)], { pendingBackgroundTasks: [SUBAGENT] });
    assert.deepEqual((await bridge.cycle()).map((post) => [post.runId, post.needsAlexian]), [[run(2), true]]);
  });
});

test("a question beside a failed run is sent too and keeps the thread registered", async () => {
  await withBridge(async (bridge) => {
    bridge.register();
    bridge.t3.read = reading(["failed"], [errorItem(1)], { pendingQuestionRequestIds: ["q-1"] });
    const posts = await bridge.settle(failedEvent(1), 2);
    assert.deepEqual(posts.map((post) => [post.eventType, post.requestId]).sort(), [
      ["thread.needs_input", "q-1"],
      ["thread.run_settled", null],
    ]);
    assert.equal(bridge.store.listRegistrations()[0]?.lastKnownStatus, "needs_input");
  }, { autoUnregister: true });
});

/** A run that failed before it started. T3 sends no event for it. */
function preStartFailure(completedAt: string | null, tasks: unknown[] = []) {
  const read = reading(["completed", "failed"], [errorItem(2)], { pendingBackgroundTasks: tasks });
  const recentRuns = read.recentRuns.map((entry, index) => (index === 1 ? { ...entry, startedAt: null, completedAt } : entry));
  return { ...read, recentRuns };
}

test("a run that failed before it started wakes once without an event", async () => {
  for (const tasks of [[], [PR_WATCH]]) {
    await withBridge(async (bridge) => {
      bridge.register(PARENT, { lastKnownStatus: "running", settledRunId: run(1) });
      bridge.t3.read = preStartFailure(null, tasks);
      const posts = await bridge.cycle([], 3);
      assert.deepEqual(posts.map(facts), [failure(2)]);
      assert.deepEqual(posts.map((post) => [post.source, post.eventId]), [["snapshot", null]]);
      assert.deepEqual(await bridge.settle(failedEvent(2), 2), [], "its event arrives after all");
    }, EVERY_CYCLE);
  }
});

test("a failed run that ended long ago is recorded without a wake", async () => {
  await withBridge(async (bridge) => {
    bridge.register(PARENT, { lastKnownStatus: "running", settledRunId: run(1) });
    bridge.t3.read = preStartFailure(new Date(START - 3 * 3_600_000).toISOString());
    assert.deepEqual(await bridge.cycle([], 3), []);
    assert.equal(bridge.store.listRegistrations()[0]?.lastKnownStatus, "turn_ended");
  }, EVERY_CYCLE);
});

test("a gap snapshot sends a failed run while delegated work is open", async () => {
  await withBridge(async (bridge) => {
    bridge.register();
    bridge.t3.wait = working;
    bridge.t3.read = reading(["failed"], [errorItem(1)], { status: "waiting", pendingBackgroundTasks: [SUBAGENT] });
    assert.deepEqual((await bridge.cycle([GAP], 3)).map(facts), [failure(1)]);
  });
});

test("a registration for one run ignores the failures of others", async () => {
  await withBridge(async (bridge) => {
    bridge.register(PARENT, { runId: run(1), lastKnownStatus: "running" });
    bridge.t3.wait = working;
    bridge.t3.read = reading(["running", "failed"], [errorItem(2)], { activeRunId: run(1) });
    assert.deepEqual(await bridge.settle(failedEvent(2), 3), []);
    bridge.t3.read = reading(["failed", "failed"], [errorItem(1, { text: "Its own reason." }), errorItem(2)]);
    assert.deepEqual((await bridge.settle(failedEvent(1), 3)).map(facts), [failure(1, "Provider error: Its own reason.")]);
  }, EVERY_CYCLE);
});

test("a failed run is retried after a transient read error and sent without a reason at the limit", async () => {
  await withBridge(async (bridge) => {
    bridge.register();
    bridge.t3.read = new TransientError("network");
    bridge.t3.onRead = () => {
      if (bridge.t3.reads.length === 2) bridge.t3.read = reading(["failed"], [errorItem(1)]);
    };
    assert.deepEqual((await bridge.settle(failedEvent(1), 3)).map(facts), [failure(1)]);
  }, { workstreamMaxProbeFailures: 3 });
  await withBridge(async (bridge) => {
    bridge.register();
    bridge.t3.read = new TransientError("network");
    assert.deepEqual(await bridge.settle(failedEvent(1)), []);
    const posts = await bridge.cycle([], 3);
    assert.deepEqual(posts.map((post) => [post.runId, post.outcome, "error" in post]), [[run(1), "failed", false]]);
    assert.equal(bridge.t3.reads.length, 2);
  }, { workstreamMaxProbeFailures: 2 });
});

test("a sign-in that expires during the read of a failed run surfaces and keeps the run", async () => {
  await withBridge(async (bridge) => {
    bridge.register();
    bridge.t3.read = new ReauthRequiredError(401);
    await assert.rejects(bridge.settle(failedEvent(1)), ReauthRequiredError);
    bridge.t3.read = reading(["failed"], [errorItem(1)]);
    assert.deepEqual((await bridge.cycle()).map(facts), [failure(1)]);
  });
});

test("a server without t3_thread_read still wakes, with the reason from the event", async () => {
  await withBridge(async (bridge) => {
    bridge.register();
    const posts = await bridge.settle(failedEvent(1, { failure: { message: "Session expired." } }));
    assert.deepEqual(posts.map(facts), [[PARENT, run(1), "failed", "fixture", "Session expired."]]);
  });
});

test("a failed run in a project that is not enrolled sends nothing", async () => {
  const polsia = "077506b7-a7fd-43c0-9085-37457c73c803";
  const flowpurr = "349641b4-7086-4cb4-880f-4a7c8d515be1";
  const config = {
    ...EVERY_CYCLE,
    enrollment: { projectIds: [polsia], titlePrefixes: [], environmentIds: [] },
  };
  for (const [projectId, expected] of [
    [flowpurr, 0],
    [polsia, 1],
  ] as const) {
    await withBridge(async (bridge) => {
      // An enrolled thread keeps the bridge polling, and the server sends every project's events.
      bridge.register("mcp:launch:enrolled", { projectId: polsia });
      bridge.t3.filters = false;
      bridge.t3.threads = [{ threadId: PARENT, projectId, title: TITLE, latestRunId: run(1), status: "failed" }];
      bridge.t3.read = reading(["failed"], [errorItem(1)], { projectId });
      const snapshot = await bridge.cycle([], 2);
      const live = await bridge.settle(failedEvent(1, { projectId }), 2);
      assert.equal(snapshot.length + live.length, expected, projectId);
      assert.deepEqual(bridge.t3.pages, [], "the event was polled");
      const rows = bridge.store.listRegistrations().filter((row) => row.threadId === PARENT);
      assert.equal(rows.length, expected, projectId);
    }, config);
  }
});

const reason = (ordinal: number) => errorItem(ordinal, { title: undefined, text: `reason ${ordinal}` });
const short = (posts: Post[]) =>
  posts
    .filter((post) => post.eventType === "thread.run_settled")
    .map((post) => `${/\d+$/.exec(post.runId ?? "")?.[0]}/${post.outcome}/${post.error ?? "-"}`);
const heldRuns = (bridge: Bridge) => bridge.held().map((held) => held.triggerRunId);

test("an earlier or unattributed error is not given to a later failed run", async () => {
  for (const [name, items, thread] of [
    ["unnamed item", [errorItem(1, { runId: null, text: "prior failure" })], {}],
    ["thread error", [], { lastError: "prior failure" }],
  ] as const) {
    await withBridge(async (bridge) => {
      bridge.register();
      bridge.t3.read = reading(["failed"], [reason(1), ...items], thread);
      assert.deepEqual(short(await bridge.settle(failedEvent(1))), ["1/failed/reason 1"], name);
      bridge.t3.read = reading(["failed", "failed"], [reason(1), ...items], thread);
      assert.deepEqual(short(await bridge.settle(failedEvent(2))), ["2/failed/-"], name);
    });
  }
});

test("a proven failure keeps the thread registered while a pull request watch is open", async () => {
  await withBridge(async (bridge) => {
    bridge.register();
    bridge.t3.wait = working;
    bridge.t3.read = reading(["completed"], [], { pendingBackgroundTasks: [PR_WATCH] });
    assert.deepEqual(short(await bridge.settle(settledEvent(1))), ["1/completed/-"]);
    bridge.t3.wait = answered(2, "failed");
    bridge.t3.read = reading(["completed", "failed"], [reason(2)], { pendingBackgroundTasks: [PR_WATCH] });
    assert.deepEqual(short(await bridge.cycle()), ["2/failed/reason 2"]);
    assert.equal(bridge.store.listRegistrations().length, 1);
    bridge.t3.read = reading(["completed", "failed", "failed"], [reason(2), reason(3)]);
    assert.deepEqual(short(await bridge.settle(failedEvent(3))), ["3/failed/reason 3"]);
    assert.equal(bridge.store.listRegistrations().length, 0, "nothing is open any more");
  }, { autoUnregister: true });
});

test("another run's error text does not ask for a person on this run's wake", async () => {
  const items = [reason(2), errorItem(1, { text: "NEEDS ALEXIAN" })];
  const flags = (posts: Post[]) => posts.map((post) => [post.runId, post.needsAlexian]);
  const cases: Array<[string, Parameters<Bridge["cycle"]>[0]]> = [
    ["failed", [{ type: "thread.run_settled", events: [failedEvent(2)] }]],
    ["failed", [GAP]],
    ["completed", [GAP]],
    ["failed", []],
  ];
  for (const [last, pages = []] of cases) {
    await withBridge(async (bridge) => {
      bridge.register(PARENT, { lastKnownStatus: "running", settledRunId: run(1) });
      bridge.t3.read = reading(["failed", last], items);
      assert.deepEqual(flags(await bridge.cycle(pages, 3)), [[run(2), undefined]], `${last} ${pages.length}`);
    }, EVERY_CYCLE);
  }
  await withBridge(async (bridge) => {
    bridge.register();
    bridge.t3.read = reading(["failed"], items);
    assert.deepEqual(flags(await bridge.settle(failedEvent(1))), [[run(1), true]], "its own text still counts");
  });
});

test("a run that failed before it started is sent although a retry already runs", async () => {
  for (const autoUnregister of [false, true]) {
    await withBridge(async (bridge) => {
      bridge.register(PARENT, { lastKnownStatus: "running", settledRunId: run(1) });
      const read = reading(["completed", "failed", "running"], [reason(2)]);
      bridge.t3.read = {
        ...read,
        recentRuns: read.recentRuns.map((entry, index) => (index === 1 ? { ...entry, completedAt: null } : entry)).reverse(),
      };
      assert.deepEqual(short(await bridge.cycle([], 3)), ["2/failed/reason 2"]);
      assert.equal(bridge.store.listRegistrations()[0]?.lastKnownStatus, "running");
      bridge.t3.wait = answered(3);
      bridge.t3.read = reading(["completed", "failed", "completed"], [reason(2)]);
      assert.deepEqual(short(await bridge.settle(settledEvent(3), 3)), ["3/completed/-"]);
    }, { ...EVERY_CYCLE, autoUnregister });
  }
});

test("a retry does not hide a failure from a held turn", async () => {
  await withBridge(async (bridge) => {
    bridge.register();
    bridge.t3.wait = working;
    bridge.t3.read = reading(["completed"], [], { pendingBackgroundTasks: [PR_WATCH] });
    assert.deepEqual(short(await bridge.settle(settledEvent(1))), ["1/completed/-"]);
    bridge.t3.read = reading(["completed", "failed", "running"], [reason(2)], { pendingBackgroundTasks: [PR_WATCH] });
    assert.deepEqual(short(await bridge.cycle([], 3)), ["2/failed/reason 2"]);
    bridge.t3.wait = answered(3);
    bridge.t3.read = reading(["completed", "failed", "completed"], [reason(2)]);
    assert.deepEqual(short(await bridge.settle(settledEvent(3))), ["3/completed/-"]);
  }, EVERY_CYCLE);
});

test("failed runs come from a snapshot oldest first, after the recorded settle", () => {
  const base = { environmentId: ENV_ID, threadId: PARENT, runId: null, projectId: null, title: null, link: null };
  const registration = emptyRegistration({ ...base, registeredAt: "" });
  const read = view(reading(["failed", "completed", "failed", "failed", "completed", "running"]));
  const undated = { ...read, recentRuns: read.recentRuns.map((entry) => ({ ...entry })).reverse() };
  for (const entry of undated.recentRuns) if (entry.status === "failed") entry.completedAt = null;
  const found = (extra: Partial<typeof registration>) =>
    failedRunWakesFromSnapshot({ ...registration, ...extra }, undated, "now").map((wake) => wake.body);
  assert.deepEqual(found({}).map((body) => body.runId), [run(1), run(3), run(4)]);
  assert.deepEqual(found({ settledRunId: decodeURIComponent(run(3)) }).map((body) => body.runId), [run(4)]);
  assert.deepEqual(found({ runId: run(3), settledRunId: run(5) }).map((body) => body.runId), [run(3)]);
  assert.deepEqual(found({ runId: run(3), settledRunId: run(3) }), []);
  const end = read.recentRuns[4]?.completedAt;
  assert.equal(found({ settledRunId: run(3) })[0]?.occurredAt, end, "an undated run ended before the next one");
});

test("a failure that arrives behind a later held turn is sent at once and leaves the hold", async () => {
  for (const [name, broken, expected] of [
    ["readable", false, "1/failed/reason 1"],
    ["transient read error", true, "1/failed/-"],
  ] as const) {
    await withBridge(async (bridge) => {
      bridge.register();
      bridge.t3.wait = working;
      const read = reading(["failed", "completed"], [reason(1)], { pendingBackgroundTasks: [PR_WATCH] });
      bridge.t3.read = read;
      assert.deepEqual(short(await bridge.settle(settledEvent(2))), ["2/completed/-"], name);
      const before = bridge.store.listRegistrations();
      if (broken) bridge.t3.read = new TransientError("network");
      const posts = await bridge.settle(failedEvent(1));
      assert.deepEqual(short(posts), [expected], name);
      assert.equal(posts[0]?.title, broken ? "fixture" : TITLE, name);
      assert.deepEqual(heldRuns(bridge), [run(2)], name);
      assert.deepEqual(bridge.store.listRegistrations(), before, name);
      bridge.t3.wait = answered(2);
      bridge.t3.read = reading(["failed", "completed"], [reason(1)]);
      assert.deepEqual(await bridge.cycle([], 2), [], "run 2 was announced when it settled");
    });
  }
  await withBridge(async (bridge) => {
    bridge.register();
    bridge.t3.wait = working;
    bridge.t3.read = reading(["failed", "completed"], [reason(1)], { pendingBackgroundTasks: [PR_WATCH] });
    await bridge.settle(settledEvent(2));
    bridge.t3.read = new ReauthRequiredError(401);
    await assert.rejects(bridge.settle(failedEvent(1)), ReauthRequiredError);
    assert.deepEqual(heldRuns(bridge), [run(2)]);
  });
});

test("a read error on the first of two turns on one page does not lose its failure", async () => {
  for (const [second, tasks, expected] of [
    ["failed", [], ["1/failed/reason 1", "2/failed/reason 2"]],
    ["completed", [PR_WATCH], ["2/completed/-", "1/failed/reason 1"]],
  ] as const) {
    await withBridge(async (bridge) => {
      bridge.register();
      bridge.t3.wait = working;
      bridge.t3.read = new TransientError("network");
      bridge.t3.onRead = () => {
        if (bridge.t3.reads.length === 2) {
          bridge.t3.read = reading(["failed", second], [reason(1), reason(2)], { pendingBackgroundTasks: tasks });
        }
      };
      const events = [failedEvent(1), settledEvent(2, { outcome: second })];
      assert.deepEqual(short(await bridge.cycle([{ type: "thread.run_settled", events }])), expected, second);
      assert.deepEqual(heldRuns(bridge), second === "completed" ? [run(2)] : []);
      bridge.t3.wait = answered(2);
      bridge.t3.read = reading(["failed", second], [reason(1), reason(2)]);
      const rest: string[] = [];
      assert.deepEqual(short(await bridge.settle(failedEvent(1), 2)), rest, "each run wakes once");
    });
  }
});

const view = (raw: unknown) => {
  const parsed = parseThreadRead(raw);
  assert.ok(parsed);
  return parsed;
};

test("an error belongs to the run that T3 names", () => {
  const raw = decodeURIComponent(run(2));
  const encoded = view(reading(["failed", "failed"], [errorItem(1, { text: "First." }), errorItem(2, { runId: raw })]));
  assert.equal(errorForRun(encoded, run(2)), PROVIDER_ERROR, "raw and encoded ids are one run");
  assert.equal(errorForRun(encoded, run(1)), "Provider error: First.");
  assert.equal(errorForRun(view(reading(["failed", "failed"], [errorItem(1)])), run(2)), undefined);

  const latestFirst = [errorItem(1, { position: 9, text: "Later." }), errorItem(1, { position: 3, text: "Earlier." })];
  assert.equal(errorForRun(view(reading(["failed"], latestFirst)), run(1)), "Provider error: Later.");
  const unplaced = ["One.", "Two."].map((text) => errorItem(1, { position: undefined, text }));
  assert.equal(errorForRun(view(reading(["failed"], unplaced)), run(1)), "Provider error: Two.");

  const read = reading(["failed"]);
  const own = { ...read, recentRuns: read.recentRuns.map((entry) => ({ ...entry, errorMessage: "Run error." })) };
  assert.equal(errorForRun(view(own), run(1)), "Run error.");
});

test("activity other than an error item never becomes the reason", () => {
  const prose = ["assistant_message", "command_execution"].map((type) => errorItem(1, { type }));
  assert.equal(errorForRun(view(reading(["failed"], prose)), run(1)), undefined);
});

test("error text is one bounded line", () => {
  assert.equal(formatErrorText({ title: "Provider error", text: "provider error: no quota" }), "provider error: no quota");
  assert.equal(formatErrorText({ title: "Provider error", text: " \n " }), "Provider error");
  assert.equal(formatErrorText({ text: "No\u0000 quota\r\n\tleft\u007F", code: "E_QUOTA" }), "No quota left (E_QUOTA)");
  assert.equal(formatErrorText({ text: "E_QUOTA reached", code: "E_QUOTA" }), "E_QUOTA reached");
  assert.equal(formatErrorText({ text: "x".repeat(1000) }), "x".repeat(1000));
  assert.equal(formatErrorText({ text: "x".repeat(1001) }), `${"x".repeat(997)}...`);
  assert.equal(formatErrorText({ title: "", text: "\u0007", code: "E" }), null);
});

test("only a failed run carries an error", () => {
  const registration = emptyRegistration({
    environmentId: ENV_ID,
    threadId: PARENT,
    runId: null,
    projectId: PROJECT_ID,
    title: null,
    link: null,
    registeredAt: new Date(START).toISOString(),
  });
  const now = new Date(START).toISOString();
  for (const outcome of ["failed", "completed", "interrupted", "cancelled"]) {
    const expected = outcome === "failed";
    const [snapshot] = wakesFromSnapshot(registration, view(reading([outcome], [errorItem(1)])), now);
    assert.equal(snapshot && "error" in snapshot.body, expected, `${outcome} snapshot`);
    const ingress = ingestEvent({
      claimedType: "thread.run_settled",
      event: settledEvent(1, { outcome, error: "Reason." }),
      registrations: [registration],
      whitelist: { environmentIds: [], threadIds: [], runIds: [] },
      includeSubagentChildren: false,
    });
    assert.equal(ingress.disposition === "wake" && "error" in ingress.wake.body, expected, `${outcome} event`);
  }
  const [bare] = wakesFromSnapshot(registration, view(reading(["failed"])), now);
  assert.equal(bare && "error" in bare.body, false, "no reason, no field");
});

test("an error on an older page is found while a newer run is active", async () => {
  const active = { hasMore: false, earlierPosition: 20 };
  const read = async (first: unknown[], older: unknown[]) => {
    const result = await requestThreadRead(
      {
        listTools: async () => ({ tools: [{ name: "t3_thread_read", inputSchema: { properties: { beforePosition: {} } } }] }),
        callTool: async ({ arguments: args }) => ({
          structuredContent:
            args.beforePosition === undefined
              ? { ...reading(["failed", "running"], [{ type: "tool", runId: run(2), position: 20 }, ...first]), ...active }
              : reading(["failed", "running"], older),
        }),
        mapError: (error) => error as Error,
      },
      { environmentId: ENV_ID, threadId: PARENT },
    );
    assert.ok(result.available);
    return errorForRun(result.view, run(1));
  };
  assert.equal(await read([], [errorItem(1)]), PROVIDER_ERROR);
  const newer = errorItem(1, { position: 21, text: "Newer." });
  assert.equal(await read([newer], [errorItem(1)]), "Provider error: Newer.");
});

/** Items of consecutive runs, oldest first. A run in `reasons` has its error at that index, by default as its last item. */
function historyOf(counts: number[], reasons: Record<number, number | "last">) {
  const items: Array<Record<string, unknown>> = [];
  counts.forEach((count, index) => {
    const ordinal = index + 1;
    const at = reasons[ordinal] === "last" ? count - 1 : reasons[ordinal];
    for (let item = 0; item < count; item += 1) {
      items.push(item === at ? reason(ordinal) : { type: "dynamic_tool", runId: run(ordinal) });
    }
  });
  return items.map((item, position): Record<string, unknown> => ({ ...item, position }));
}

/** Look up reasons in a paged thread. Returns them with the pages that were asked for. */
async function lookUp(options: {
  items: unknown[];
  size: number;
  statuses: string[];
  errorRunIds?: string[];
  older?: (before: number) => unknown;
}) {
  const { items, size, statuses, errorRunIds, older } = options;
  const pages: Array<number | undefined> = [];
  const result = await requestThreadRead(
    {
      listTools: async () => ({ tools: [PAGED_READ_TOOL] }),
      callTool: async ({ arguments: args }) => {
        const before = args.beforePosition as number | undefined;
        pages.push(before);
        const page = before !== undefined && older ? older(before) : livePage(items, size, before);
        return { structuredContent: { ...reading(statuses), ...(page as object) } };
      },
      mapError: (error) => error as Error,
    },
    { environmentId: ENV_ID, threadId: PARENT, ...(errorRunIds ? { errorRunIds } : {}) },
  );
  assert.ok(result.available);
  const { view } = result;
  return { pages, reasons: (errorRunIds ?? []).map((runId) => errorForRun(view, runId)) };
}

test("a reason is found through the page fields that a live T3 returns", async () => {
  // Run 1 failed at position 0, and run 4 is the newest. The first page starts at position 100.
  const items = historyOf([1, 60, 60, 29], { 1: "last" });
  for (const last of ["completed", "running"]) {
    const found = await lookUp({ items, size: 50, statuses: ["failed", "completed", "completed", last], errorRunIds: [run(1)] });
    assert.deepEqual(found, { pages: [undefined, 100, 50], reasons: ["reason 1"] }, last);
  }
  const { hasMore, earlierPosition } = livePage(items, 50);
  assert.deepEqual([hasMore, earlierPosition], [false, 100]);
  assert.deepEqual(Object.keys(livePage(items, 50, 50)), ["items", "hasMore"], "the head page has no earlierPosition");
});

test("a lookup stops at the last reason, or once a page is older than every run it wants", async () => {
  const statuses = ["failed", "failed", "failed", "completed", "completed"];
  const items = historyOf([30, 10, 10, 10, 10], { 1: "last", 3: "last" });
  const pagesFor = async (...ordinals: number[]) =>
    lookUp({ items, size: 10, statuses, errorRunIds: ordinals.map((ordinal) => run(ordinal)) });
  assert.deepEqual(await pagesFor(3), { pages: [undefined, 60, 50], reasons: ["reason 3"] });
  assert.deepEqual(await pagesFor(3, 1), { pages: [undefined, 60, 50, 40, 30], reasons: ["reason 3", "reason 1"] });
  assert.deepEqual(await pagesFor(2), { pages: [undefined, 60, 50, 40, 30], reasons: [undefined] }, "run 2 has none");
  assert.deepEqual((await lookUp({ items, size: 10, statuses })).pages, [undefined], "nothing was asked for");
  const foreign = await lookUp({ items, size: 10, statuses, errorRunIds: ["run-without-an-ordinal"] });
  assert.equal(foreign.pages.length, 7, "it could be anywhere");
});

test("a lookup reads at most 8 older pages and never the same one twice", async () => {
  const statuses = ["failed", "completed"];
  for (const [newer, expected] of [
    [89, "reason 1"],
    [90, undefined],
  ] as const) {
    const found = await lookUp({ items: historyOf([5, newer], { 1: "last" }), size: 10, statuses, errorRunIds: [run(1)] });
    assert.deepEqual([found.pages.length, found.reasons], [9, [expected]], `${newer} newer items`);
  }
  const items = historyOf([5, 40], { 1: "last" });
  const stuck = (before: number) => ({ items: [{ runId: run(2) }], hasMore: true, earlierPosition: before });
  assert.deepEqual((await lookUp({ items, size: 10, statuses, errorRunIds: [run(1)], older: stuck })).pages, [undefined, 35]);
});

test("an older page that fails keeps the reasons found so far, except when T3 wants a new sign-in", async () => {
  const statuses = ["failed", "failed", "completed"];
  const items = historyOf([10, 10, 10], { 1: "last", 2: "last" });
  const failAt = (position: number, error: Error) => (before: number) => {
    if (before === position) throw error;
    return livePage(items, 10, before);
  };
  const base = { items, size: 10, statuses, errorRunIds: [run(1), run(2)] };
  const kept = await lookUp({ ...base, older: failAt(10, new TransientError("network")) });
  assert.deepEqual(kept, { pages: [undefined, 20, 10], reasons: [undefined, "reason 2"] });
  await assert.rejects(lookUp({ ...base, older: failAt(10, new ReauthRequiredError(401)) }), ReauthRequiredError);
});

/** Run 2 failed. Its reason is two pages behind the newest item. Runs 3 and 4 came later. */
function failedBehindNewerRuns(bridge: Bridge, last: "completed" | "running", tasks: unknown[] = []) {
  bridge.t3.read = reading(["completed", "failed", "completed", last], [], { pendingBackgroundTasks: tasks });
  bridge.t3.history = { items: historyOf([40, 5, 12, 12], { 2: "last" }), size: 10 };
}

const WITH_REASON = ["2/failed/reason 2"];

test("every path that sends a failed run finds its reason behind newer runs", async () => {
  type Path = (bridge: Bridge, last: "completed" | "running") => Promise<Post[]>;
  const newest = (last: string) => (last === "completed" ? 4 : 3);
  const paths: Record<string, Path> = {
    "held turn": (bridge, last) => {
      failedBehindNewerRuns(bridge, last);
      return bridge.settle(failedEvent(2));
    },
    "covered turn": (bridge, last) => {
      bridge.t3.read = new TransientError("network");
      bridge.t3.onRead = () => {
        if (bridge.t3.reads.length === 2) failedBehindNewerRuns(bridge, last, [PR_WATCH]);
      };
      return bridge.cycle([{ type: "thread.run_settled", events: [failedEvent(2), settledEvent(newest(last))] }]);
    },
    "late event": async (bridge, last) => {
      failedBehindNewerRuns(bridge, last, [PR_WATCH]);
      const announced = [newest(last) + "/completed/-"];
      assert.deepEqual(short(await bridge.settle(settledEvent(newest(last)))), announced);
      assert.equal(bridge.held().length, 1);
      return bridge.settle(failedEvent(2));
    },
    "active thread check": (bridge, last) => {
      const [registration] = bridge.store.listRegistrations();
      assert.ok(registration);
      bridge.store.upsertRegistration({ ...registration, lastKnownStatus: "running", settledRunId: run(1) });
      failedBehindNewerRuns(bridge, last);
      return bridge.cycle([], 3);
    },
  };
  for (const [name, path] of Object.entries(paths)) {
    for (const last of ["completed", "running"] as const) {
      await withBridge(async (bridge) => {
        bridge.register();
        bridge.t3.wait = working;
        const early = name === "covered turn" ? [newest(last) + "/completed/-"] : [];
        assert.deepEqual(short(await path(bridge, last)), [...early, ...WITH_REASON], `${name}, ${last}`);
      }, name === "active thread check" ? EVERY_CYCLE : {});
    }
  }
});

test("a check of a held turn finds the reason of a later failure behind newer runs", async () => {
  for (const [name, wait] of [
    ["the wait timed out", working],
    ["the wait answered for the earlier run", answered(1)],
    ["the wait stopped at a question", { ...working, timedOut: false, pendingQuestionRequestIds: ["q-1"] }],
    ["there is no wait", { result: { available: false, reason: "unsupported" } }],
  ] as Array<[string, unknown]>) {
    for (const last of ["completed", "running"] as const) {
      await withBridge(async (bridge) => {
        bridge.register();
        bridge.t3.wait = working;
        bridge.t3.read = reading(["completed"], [], { pendingBackgroundTasks: [SUBAGENT] });
        assert.deepEqual(short(await bridge.settle(settledEvent(1))), ["1/completed/-"], name);
        bridge.t3.wait = wait;
        failedBehindNewerRuns(bridge, last, [SUBAGENT]);
        assert.deepEqual(short(await bridge.cycle()), WITH_REASON, `${name}, ${last}`);
      });
    }
  }
});

test("a gap snapshot finds the reason of a run whose later items fill the first page", async () => {
  await withBridge(async (bridge) => {
    bridge.register();
    bridge.t3.read = reading(["failed"]);
    bridge.t3.history = { items: historyOf([30], { 1: 2 }), size: 10 };
    assert.deepEqual(short(await bridge.cycle([GAP])), ["1/failed/reason 1"]);
    assert.deepEqual(bridge.t3.pagesRead, [[undefined], [undefined, 20, 10]]);
  });
});

test("a failure more than 8 pages back is sent without a reason", async () => {
  await withBridge(async (bridge) => {
    bridge.register();
    bridge.t3.read = reading(["failed", "completed"]);
    bridge.t3.history = { items: historyOf([5, 200], { 1: "last" }), size: 10 };
    const posts = await bridge.settle(failedEvent(1));
    assert.deepEqual(posts.map((post) => [post.runId, post.outcome, "error" in post]), [[run(1), "failed", false]]);
    assert.deepEqual(bridge.t3.pagesRead.map((pages) => pages.length), [9]);
  });
});

test("an active thread check reads again only for a missing reason that an older page can hold", async () => {
  const start = (bridge: Bridge) => {
    bridge.register(PARENT, { lastKnownStatus: "running", settledRunId: run(1) });
    bridge.t3.read = reading(["completed", "failed", "completed"]);
  };
  for (const [name, items, reads, expected] of [
    ["one page without a reason", historyOf([2, 2, 2], {}), 1, "2/failed/-"],
    ["the reason is on the first page", historyOf([20, 5, 2], { 2: "last" }), 1, "2/failed/reason 2"],
    ["the reason is on an older page", historyOf([20, 5, 20], { 2: "last" }), 2, "2/failed/reason 2"],
  ] as const) {
    await withBridge(async (bridge) => {
      start(bridge);
      bridge.t3.history = { items, size: 10 };
      assert.deepEqual(short(await bridge.cycle([], 2)), [expected], name);
      assert.equal(bridge.t3.reads.length, reads, name);
    }, EVERY_CYCLE);
  }
  for (const error of [new TransientError("network"), new ReauthRequiredError(401)]) {
    await withBridge(async (bridge) => {
      start(bridge);
      bridge.t3.history = { items: historyOf([20, 5, 20], { 2: "last" }), size: 10 };
      bridge.t3.onRead = () => {
        if (bridge.t3.reads.length === 2) bridge.t3.read = error;
      };
      const cycles = bridge.cycle([], 2);
      if (error instanceof ReauthRequiredError) await assert.rejects(cycles, ReauthRequiredError);
      else assert.deepEqual(short(await cycles), ["2/failed/-"], "the first read still counts");
    }, EVERY_CYCLE);
  }
});

test("a chat message shows the reason only when there is one", () => {
  const body: RunSettledBody = {
    schemaVersion: 1,
    source: "events",
    eventType: "thread.run_settled",
    eventId: "evt",
    occurredAt: new Date(START).toISOString(),
    environmentId: ENV_ID,
    projectId: null,
    threadId: PARENT,
    runId: run(1),
    requestId: null,
    outcome: "failed",
    kind: null,
    untrusted: true,
    notice: { class: "coding_round_incomplete" },
  };
  const wake = formatHumanWake({ ...body, title: TITLE, error: PROVIDER_ERROR });
  assert.equal(wake.title, `Coding round ended: ${TITLE}`);
  assert.equal(wake.tag, "warning");
  assert.match(wake.text, /^Error: Provider error: Request contains an invalid argument\.$/m);
  assert.doesNotMatch(formatHumanWake({ ...body, title: TITLE }).text, /Error:/);
});

test("a stored wake with an unreadable error is malformed", async () => {
  await withBridge(async (bridge) => {
    bridge.register();
    bridge.t3.read = new TransientError("network");
    await bridge.settle(failedEvent(1, { error: "Reason." }));
    const wake = bridge.held()[0]?.triggerWake;
    assert.ok(wake);
    assert.equal(parseStoredSettledWake(JSON.stringify(wake)).ok, true);
    assert.equal(parseStoredSettledWake(JSON.stringify({ ...wake, body: { ...wake.body, error: 7 } })).ok, false);
  });
});
