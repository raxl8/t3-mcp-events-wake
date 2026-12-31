import assert from "node:assert/strict";
import test from "node:test";

import { SdkBridgeSession } from "../src/cf/mcp-session.ts";
import { formatHumanWake } from "../src/channels.ts";
import {
  hasPendingInput,
  ingestEvent,
  parseThreadList,
  parseThreadRead,
  wakesFromSnapshot,
  type NeedsInputBody,
  type Registration,
} from "../src/domain.ts";
import { threadReadArguments } from "../src/protocol.ts";
import { emptyRegistration } from "../src/registration-state.ts";
import { SdkEventsSession } from "../src/sdk-session.ts";
import { ReauthRequiredError, TransientError } from "../src/session.ts";
import { JsonRpcEventsSession, listenRpc } from "./json-rpc-session.ts";
import {
  CHILD,
  ENV_ID,
  START,
  answered,
  inputEvent,
  livePage,
  readPayload,
  run,
  settledEvent,
  withBridge,
  type Bridge,
  type Post,
} from "./settle-harness.ts";

const THREAD = "mcp:launch:4163572c86b4e7127d4cc73fb60b34c30c02592ea85f5f67f86bc36ca9f0bc47";
const RUN1 = run(1, THREAD);
const WHEN = new Date(START).toISOString();

/** The activity item that T3 0.1.18-nightly.20261221.6587 returned while a secret card was open. */
const SECRET = {
  position: 3,
  visibility: "local",
  sourceThreadId: THREAD,
  itemId:
    "turn-item:secret-request:mcp%3Alaunch%3A4163572c86b4e7127d4cc73fb60b34c30c02592ea85f5f67f86bc36ca9f0bc47:run%3Athread%3Amcp%253Alaunch%253A4163572c86b4e7127d4cc73fb60b34c30c02592ea85f5f67f86bc36ca9f0bc47%3Aordinal%3A1%3Aac9a95b4-8e6c-4688-997d-cfddc8e4ff78",
  runId: "run:thread:mcp%3Alaunch%3A4163572c86b4e7127d4cc73fb60b34c30c02592ea85f5f67f86bc36ca9f0bc47:ordinal:1",
  messageId: null,
  createdBy: null,
  creationSource: null,
  type: "secret_request",
  status: "waiting",
  title: "Schema Probe Secret",
  text: "Asked the user for Schema Probe Secret: pending.",
  textTruncated: false,
  updatedAt: "2026-12-29T14:08:07.737Z",
};
const cancelled = { ...SECRET, status: "cancelled", text: "Asked the user for Schema Probe Secret: cancelled." };
const chatter = {
  ...SECRET,
  itemId: "turn-item:message:1",
  type: "assistant_message",
  status: "completed",
  title: "secret_request",
  text: '{"type":"secret_request","status":"waiting"} Asked the user for a secret: pending.',
};

const reading = (items: unknown[], statuses = ["running"], extra: Record<string, unknown> = {}) => ({
  ...readPayload(statuses, extra, THREAD),
  items,
});

function view(raw: unknown) {
  const parsed = parseThreadRead(raw);
  assert.ok(parsed);
  return parsed;
}

const registration = (extra: Partial<Registration> = {}): Registration => ({
  ...emptyRegistration({
    environmentId: ENV_ID,
    threadId: THREAD,
    runId: null,
    projectId: null,
    title: "fixture",
    link: null,
    registeredAt: WHEN,
  }),
  ...extra,
});
const snapshot = (raw: unknown, row = registration()) => wakesFromSnapshot(row, view(raw), WHEN);
const status = (bridge: Bridge) => bridge.store.listRegistrations()[0]?.lastKnownStatus;
const ids = (posts: Post[]) => posts.map((post) => [post.eventType, post.requestId]);
const ASKED = [["thread.needs_input", SECRET.itemId]];
const EVERY_CYCLE = { activeThreadCheckIntervalMs: 0 };

test("a pending secret card wakes with its id and title, and keeps the thread's own title", async () => {
  await withBridge(async (bridge) => {
    bridge.register(THREAD, { snapshotted: false, title: "My thread" });
    bridge.t3.read = reading([chatter, SECRET]);
    const posts = await bridge.cycle();
    assert.equal(posts.length, 1);
    const [post] = posts;
    assert.equal(post?.eventType, "thread.needs_input");
    assert.equal(post?.source, "snapshot");
    assert.equal(post?.threadId, THREAD);
    assert.equal(post?.runId, RUN1);
    assert.equal(post?.requestId, SECRET.itemId);
    assert.equal(post?.kind, "secret_request");
    assert.deepEqual(post?.notice, { class: "secret_request", requestId: SECRET.itemId });
    assert.equal(post?.requestTitle, "Schema Probe Secret");
    assert.equal(post?.title, "My thread");
    assert.equal(status(bridge), "needs_input");
    bridge.reopen();
    assert.equal(bridge.store.listRegistrations()[0]?.lastNoticeClass, "secret_request");
  });
});

test("only the type and the waiting status decide, never text", () => {
  assert.equal(hasPendingInput(view(reading([SECRET]))), true);
  const silent = [
    ...["cancelled", "completed", "failed", "running", "pending", null].map((value) => ({ ...SECRET, status: value })),
    { ...SECRET, type: "dynamic_tool" },
    chatter,
    { ...SECRET, itemId: undefined },
    "secret_request",
  ];
  for (const item of silent) {
    assert.equal(hasPendingInput(view(reading([item]))), false, JSON.stringify(item));
    assert.deepEqual(snapshot(reading([item])), [], JSON.stringify(item));
  }
});

test("a request without a title has no requestTitle", () => {
  for (const title of [null, "", "  "]) {
    const [wake] = snapshot(reading([{ ...SECRET, title }]));
    assert.ok(wake);
    assert.equal("requestTitle" in wake.body, false);
  }
});

test("items alone do not say whether other input is pending", () => {
  const legacy = { thread: { threadId: THREAD, status: "waiting", latestRunId: RUN1 }, recentRuns: [], items: [cancelled] };
  assert.equal(view(legacy).hasExplicitPendingRequestInfo, false);
  assert.deepEqual(snapshot(legacy).map((wake) => wake.body.kind), ["user_input"]);
});

test("a secret that T3 also lists as a pending request is one request", () => {
  const pendingRequests = [{ requestId: SECRET.itemId, kind: "user_input" }];
  const wakes = snapshot(reading([SECRET], ["running"], { pendingRequests, pendingRequestCount: 1 }));
  assert.equal(wakes.length, 1);
  const body = wakes[0]?.body as NeedsInputBody;
  assert.deepEqual([body.kind, body.requestTitle, body.runId], ["secret_request", "Schema Probe Secret", RUN1]);
});

test("an event's requestTitle is forwarded and its thread title is not", () => {
  const ingest = (extra: Record<string, unknown>, threadId = THREAD) => {
    const ingress = ingestEvent({
      claimedType: "thread.needs_input",
      event: inputEvent("s-1", { kind: "secret_request", title: "Thread title", ...extra }, threadId),
      registrations: [registration()],
      whitelist: { environmentIds: [], threadIds: [], runIds: [] },
      includeSubagentChildren: false,
    });
    assert.equal(ingress.disposition, "wake");
    return ingress.disposition === "wake" ? (ingress.wake.body as NeedsInputBody) : undefined;
  };
  assert.equal(ingest({ requestTitle: "API key" })?.requestTitle, "API key");
  assert.equal(ingest({})?.requestTitle, undefined);
  const child = { requestTitle: "API key", parentThreadId: THREAD, isSubagentChild: true };
  assert.equal(ingest(child, CHILD)?.requestTitle, "API key");
});

test("each request wakes once across cycles, gaps, and a restart", async () => {
  await withBridge(async (bridge) => {
    bridge.register(THREAD, { lastKnownStatus: "running" });
    bridge.t3.read = reading([SECRET]);
    assert.deepEqual(ids(await bridge.cycle([], 3)), ASKED);
    assert.deepEqual(await bridge.cycle([{ type: "thread.run_settled", truncated: true }]), []);
    bridge.reopen();
    const reads = bridge.t3.reads.length;
    assert.deepEqual(await bridge.cycle([], 3), []);
    assert.ok(bridge.t3.reads.length > reads);

    const second = { ...SECRET, itemId: "turn-item:secret-request:2", title: "Second" };
    bridge.t3.read = reading([second, SECRET]);
    const posts = await bridge.cycle([], 3);
    assert.deepEqual(posts.map((post) => [post.requestId, post.requestTitle]), [[second.itemId, "Second"]]);
  }, EVERY_CYCLE);
});

test("a running thread is read once per interval and wakes when a secret card appears", async () => {
  await withBridge(async (bridge) => {
    bridge.register(THREAD, { lastKnownStatus: "running" });
    bridge.t3.read = reading([]);
    assert.deepEqual(await bridge.cycle([], 5), []);
    assert.equal(bridge.t3.reads.length, 0, "12 seconds passed");
    bridge.t3.onRead = () => {
      bridge.t3.read = reading(bridge.t3.reads.length < 2 ? [] : [SECRET]);
    };
    assert.deepEqual(ids(await bridge.cycle([], 11)), ASKED);
    assert.equal(bridge.t3.reads.length, 2, "30 seconds passed");
  });
});

test("the wait between polls is capped only while a thread is active", async () => {
  for (const [lastKnownStatus, expected] of [
    ["running", 15_000],
    ["needs_input", 15_000],
    ["unknown", 45_000],
    ["turn_ended", 45_000],
  ] as const) {
    await withBridge(async (bridge) => {
      bridge.t3.nextPollMs = 45_000;
      bridge.register(THREAD, { lastKnownStatus });
      await bridge.cycle();
      assert.deepEqual(bridge.sleeps, [expected], lastKnownStatus);
    });
  }
});

test("a thread is running again once its secret closes, and a poll of it never settles it", async () => {
  await withBridge(async (bridge) => {
    bridge.register(THREAD, { lastKnownStatus: "running" });
    bridge.t3.read = reading([SECRET]);
    await bridge.cycle();
    assert.equal(status(bridge), "needs_input");
    bridge.t3.read = reading([cancelled]);
    assert.deepEqual(await bridge.cycle(), []);
    assert.equal(status(bridge), "running");
    bridge.t3.read = reading([cancelled], ["completed"]);
    assert.deepEqual(await bridge.cycle([], 2), []);
    assert.equal(status(bridge), "running");
    assert.deepEqual(ids(await bridge.settle(settledEvent(1, {}, THREAD))), [["thread.run_settled", null]]);
  }, EVERY_CYCLE);
});

test("a failed active read is skipped, except when T3 wants a new sign-in", async () => {
  await withBridge(async (bridge) => {
    bridge.register(THREAD, { lastKnownStatus: "running" });
    bridge.t3.read = new TransientError("network");
    assert.deepEqual(await bridge.cycle(), []);
    bridge.t3.read = new ReauthRequiredError(401);
    await assert.rejects(bridge.cycle(), ReauthRequiredError);
    bridge.t3.read = reading([SECRET]);
    assert.deepEqual(ids(await bridge.cycle()), ASKED);
  }, EVERY_CYCLE);
});

test("the active read respects the run whitelist and skips children", async () => {
  const excluded = { ...EVERY_CYCLE, whitelist: { environmentIds: [], threadIds: [], runIds: [run(9, THREAD)] } };
  for (const [read, config] of [
    [reading([SECRET]), excluded],
    [reading([SECRET], ["running"], { relationshipToParent: "subagent" }), EVERY_CYCLE],
  ] as const) {
    await withBridge(async (bridge) => {
      bridge.register(THREAD, { lastKnownStatus: "running" });
      bridge.t3.read = read;
      assert.deepEqual(await bridge.cycle([], 2), []);
      assert.ok(bridge.t3.reads.length > 0);
    }, config);
  }
});

test("a thread unregistered during its read stays unregistered", async () => {
  await withBridge(async (bridge) => {
    bridge.register(THREAD, { lastKnownStatus: "running" });
    bridge.t3.read = reading([SECRET]);
    bridge.t3.onRead = () => bridge.store.removeRegistration(ENV_ID, THREAD, null);
    assert.deepEqual(await bridge.cycle(), []);
    assert.deepEqual(bridge.store.listRegistrations(), []);
  }, EVERY_CYCLE);
});

test("auto-enroll follows a new turn of an ended thread", async () => {
  const enrollment = { projectIds: [], titlePrefixes: [], environmentIds: [ENV_ID] };
  for (const [row, expected] of [
    [{ status: "running", latestRunId: RUN1 }, "needs_input"],
    [{ status: "idle", latestRunId: run(2, THREAD) }, "needs_input"],
    [{ status: "idle", latestRunId: RUN1 }, "turn_ended"],
    [{ status: "idle", latestRunId: decodeURIComponent(RUN1) }, "turn_ended"],
    [{}, "turn_ended"],
  ] as const) {
    await withBridge(async (bridge) => {
      bridge.register(THREAD, {
        lastKnownStatus: "turn_ended",
        settledRunId: RUN1,
        lastOutcome: "completed",
        lastNoticeClass: "coding_round_finished",
        prWatchEnded: true,
      });
      bridge.t3.threads = [{ threadId: THREAD, ...row }];
      bridge.t3.read = reading([{ ...SECRET, runId: run(2, THREAD) }], ["completed", "running"]);
      const posts = await bridge.cycle();
      assert.equal(status(bridge), expected, JSON.stringify(row));
      assert.equal(posts.length, expected === "needs_input" ? 1 : 0, JSON.stringify(row));
      assert.equal(bridge.store.listRegistrations()[0]?.prWatchEnded, expected === "turn_ended");
    }, { ...EVERY_CYCLE, enrollment });
  }
  assert.equal(parseThreadList([{ threadId: THREAD, status: "running" }], ENV_ID)[0]?.status, "running");
});

test("a held thread reports a secret of a later run with its own run, kind, and title", async () => {
  await withBridge(async (bridge) => {
    bridge.register(THREAD);
    const run2 = run(2, THREAD);
    bridge.t3.read = reading([{ ...SECRET, runId: run2 }], ["completed", "running"]);
    bridge.t3.wait = { threadId: THREAD, runId: RUN1, status: "completed", timedOut: true };
    const posts = await bridge.settle(settledEvent(1, {}, THREAD), 3);
    assert.deepEqual(ids(posts), [SETTLED, ...ASKED]);
    assert.deepEqual([posts[1]?.kind, posts[1]?.requestTitle, posts[1]?.runId], ["secret_request", SECRET.title, run2]);
    assert.equal(bridge.held().length, 1);
  });
});

test("a registration for one run ignores another run's secret", async () => {
  const other = { ...SECRET, itemId: "turn-item:secret-request:2", runId: run(2, THREAD) };
  const read = reading([other], ["running", "running"]);
  const pinned = registration({ runId: RUN1 });
  assert.deepEqual(snapshot(read, pinned), []);
  assert.equal(snapshot(reading([other, SECRET], ["running", "running"]), pinned).length, 1);
  assert.equal(snapshot(reading([SECRET]), registration({ runId: decodeURIComponent(RUN1) })).length, 1);
  await withBridge(async (bridge) => {
    bridge.register(THREAD, { runId: RUN1, lastKnownStatus: "running" });
    bridge.t3.read = read;
    assert.deepEqual(await bridge.cycle([], 2), []);
  }, EVERY_CYCLE);
});

test("t3_thread_read is asked for activity only when its schema has those inputs", async () => {
  const input = { environmentId: ENV_ID, threadId: THREAD };
  assert.deepEqual(threadReadArguments({ properties: { view: {} } }, input), { ...input, view: "activity" });
  assert.deepEqual(threadReadArguments({ properties: { limit: {} } }, input), { ...input, limit: 100 });
  for (const [inputSchema, expected] of [
    [{ type: "object", properties: { threadId: {}, view: {}, limit: {} } }, { ...input, view: "activity", limit: 100 }],
    [{ type: "object", properties: { threadId: {} } }, input],
    [undefined, input],
  ] as const) {
    for (const Session of [SdkEventsSession, SdkBridgeSession]) {
      const calls: unknown[] = [];
      const session = new Session({
        request: async () => ({}),
        listTools: async () => ({ tools: [{ name: "t3_thread_read", inputSchema }] }),
        callTool: async (params) => {
          calls.push(params);
          return { structuredContent: reading([SECRET]) };
        },
        close: async () => undefined,
      });
      const read = await session.readThread(input);
      assert.equal(read.available && read.view.pendingRequests[0]?.title, SECRET.title);
      assert.deepEqual(calls, [{ name: "t3_thread_read", arguments: expected }]);
    }
  }
});

const RUN2 = run(2, THREAD);
const SECOND = { ...SECRET, runId: RUN2 };
/** Run 1 ended, and run 2 waits on a secret card. */
const secondAsks = (extra: Record<string, unknown> = {}) => reading([SECOND], ["completed", "running"], extra);
const UNSUPPORTED = { result: { available: false, reason: "unsupported" } };
const NETWORK = { result: { available: false, reason: "error", transient: true, message: "network" } };
const SETTLED = ["thread.run_settled", null];

test("an active read does not repeat a question that its event already sent", async () => {
  await withBridge(async (bridge) => {
    bridge.register(THREAD, { lastKnownStatus: "running" });
    const open = { status: "waiting", pendingRequestCount: 1, waitingForInput: true };
    bridge.t3.read = reading([], ["running"], open);
    const asked = inputEvent("q1", { kind: "approval" }, THREAD);
    const posts = await bridge.cycle([{ type: "thread.needs_input", events: [asked] }], 3);
    assert.deepEqual(posts.map((post) => [post.kind, post.requestId]), [["approval", "q1"]]);
    assert.equal(status(bridge), "needs_input");
    bridge.t3.read = reading([SECRET], ["running"], open);
    assert.deepEqual(ids(await bridge.cycle()), ASKED);
    bridge.t3.read = reading([], ["running"], open);
    await bridge.cycle();
    assert.equal(status(bridge), "needs_input", "the approval is still open");
    bridge.t3.read = reading([]);
    await bridge.cycle();
    assert.equal(status(bridge), "running");
  }, EVERY_CYCLE);
});

test("a held registration for one run ignores another run's secret", async () => {
  for (const [runId, expected] of [
    [RUN1, []],
    [RUN2, ASKED],
    [null, ASKED],
  ] as const) {
    for (const timedOut of [true, false]) {
      await withBridge(async (bridge) => {
        bridge.register(THREAD, { runId, lastKnownStatus: "running" });
        bridge.t3.read = secondAsks();
        bridge.t3.wait = { ...answered(1), threadId: THREAD, runId: RUN1, resultRun: undefined, timedOut };
        const trigger = runId === null || runId === RUN1 ? 1 : 2;
        const own = [["thread.run_settled", null]];
        assert.deepEqual(ids(await bridge.settle(settledEvent(trigger, {}, THREAD), 3)), [...own, ...expected]);
        assert.equal(bridge.held().length, 1);
      });
    }
  }
});

test("a question that ends the wait does not hide a secret card beside it", async () => {
  await withBridge(async (bridge) => {
    bridge.register(THREAD, { lastKnownStatus: "running" });
    const question = { pendingQuestionRequestIds: ["q1"] };
    bridge.t3.wait = { threadId: THREAD, runId: RUN2, status: "running", timedOut: false, ...question };
    bridge.t3.read = new TransientError("network");
    const first = await bridge.settle(settledEvent(1, {}, THREAD));
    assert.deepEqual(ids(first), [["thread.run_settled", null], ["thread.needs_input", "q1"]], "a failed read keeps the question");
    bridge.t3.read = secondAsks({ ...question, pendingRequestCount: 1 });
    const posts = await bridge.cycle([], 3);
    assert.deepEqual(posts.map((post) => [post.kind, post.requestId, post.requestTitle, post.runId]), [
      ["secret_request", SECRET.itemId, SECRET.title, RUN2],
    ]);
    assert.equal(bridge.held().length, 1);
  });
});

test("a server without t3_thread_wait sends both the settle and a newer run's secret", async () => {
  for (const autoUnregister of [false, true]) {
    await withBridge(async (bridge) => {
      bridge.register(THREAD, { lastKnownStatus: "running" });
      bridge.t3.wait = UNSUPPORTED;
      bridge.t3.read = secondAsks();
      const posts = await bridge.settle(settledEvent(1, {}, THREAD));
      assert.deepEqual(ids(posts).sort(), [...ASKED, SETTLED].sort());
      assert.deepEqual(bridge.held(), []);
      assert.equal(status(bridge), "needs_input");
      assert.deepEqual(await bridge.cycle([], 8), []);
      bridge.t3.read = reading([{ ...SECOND, status: "completed" }], ["completed", "running"]);
      await bridge.cycle([], 7);
      assert.equal(status(bridge), "running");
    }, { autoUnregister });
  }
});

test("an open secret keeps the hold through failed waits, without counting them", async () => {
  await withBridge(async (bridge) => {
    bridge.register(THREAD, { lastKnownStatus: "running" });
    bridge.t3.wait = NETWORK;
    bridge.t3.read = secondAsks();
    assert.deepEqual(ids(await bridge.settle(settledEvent(1, {}, THREAD), 5)), [SETTLED, ...ASKED]);
    assert.equal(bridge.held()[0]?.probeFailures, 0);
  });
});

test("a secret that a registration cannot send does not change its fallback", async () => {
  const excluded = { whitelist: { environmentIds: [], threadIds: [], runIds: [RUN1] } };
  for (const [runId, config] of [
    [RUN1, {}],
    [null, excluded],
  ] as const) {
    for (const [wait, cycles] of [
      [UNSUPPORTED, 1],
      [NETWORK, 3],
    ] as const) {
      await withBridge(async (bridge) => {
        bridge.register(THREAD, { runId, lastKnownStatus: "running" });
        bridge.t3.wait = wait;
        bridge.t3.read = secondAsks();
        assert.deepEqual(ids(await bridge.settle(settledEvent(1, {}, THREAD), cycles)), [SETTLED]);
        assert.deepEqual(bridge.store.listRegistrations(), []);
      }, { ...config, autoUnregister: true });
    }
  }
});

const PAGED = { properties: { view: {}, limit: {}, beforePosition: {} } };
const tool = (position: number, runId: string | null = RUN2) => ({
  type: "dynamic_tool",
  status: "completed",
  itemId: `tool-${position}`,
  position,
  runId,
});

/** Read a thread whose oldest item is a secret card, and return its requests with the pages asked for. */
async function readPaged(options: {
  count: number;
  item?: (position: number) => unknown;
  inputSchema?: unknown;
  statuses?: string[];
  older?: (before: number) => unknown;
  session?: typeof SdkEventsSession | typeof SdkBridgeSession | "json-rpc";
}) {
  const { count, item = tool, inputSchema = PAGED, statuses = ["completed", "running"], session = SdkEventsSession } = options;
  const items = [{ ...SECOND, position: 0 }, ...Array.from({ length: count }, (_, index) => item(index + 1))];
  const pages: unknown[] = [];
  const answer = (args: Record<string, unknown> = {}) => {
    const before = args.beforePosition as number | undefined;
    pages.push(before);
    if (before !== undefined && options.older) return options.older(before);
    return { ...reading([], statuses), ...livePage(items, 100, before) };
  };
  const tools = [{ name: "t3_thread_read", inputSchema }];
  const input = { environmentId: ENV_ID, threadId: THREAD };
  const finish = (read: Awaited<ReturnType<SdkEventsSession["readThread"]>>) => ({
    pages,
    available: read.available,
    found: read.available ? read.view.pendingRequests.map((request) => [request.requestId, request.title]) : [],
  });
  if (session === "json-rpc") {
    const server = await listenRpc(({ method, params }) =>
      method === "tools/list"
        ? { result: { tools } }
        : { result: { structuredContent: answer(params.arguments as Record<string, unknown>) } },
    );
    try {
      return finish(await new JsonRpcEventsSession(server.url).readThread(input));
    } finally {
      await server.close();
    }
  }
  const client = {
    request: async () => ({}),
    listTools: async () => ({ tools }),
    callTool: async (params: { arguments?: Record<string, unknown> }) => ({ structuredContent: answer(params.arguments) }),
    close: async () => undefined,
  };
  return finish(await new session(client).readThread(input));
}

test("a secret behind newer activity of the active run is found on an older page", async () => {
  const found = [[SECRET.itemId, SECRET.title]];
  for (const session of [SdkEventsSession, SdkBridgeSession, "json-rpc"] as const) {
    assert.deepEqual(await readPaged({ count: 250, session }), { pages: [undefined, 151, 51], available: true, found });
  }
  const anonymous = await readPaged({ count: 150, item: (position) => tool(position, null) });
  assert.deepEqual(anonymous.found, found, "an item without a run does not end the search");
  const raw = await readPaged({ count: 150, item: (position) => tool(position, decodeURIComponent(RUN2)) });
  assert.deepEqual(raw.found, found);
});

test("a secret is found through the page fields that a live T3 returns", async () => {
  const older = (before: number) =>
    before === 100
      ? { ...reading([tool(50)], ["completed", "running"]), hasMore: true, earlierPosition: 50 }
      : { ...reading([{ ...SECOND, position: 0 }], ["completed", "running"]), hasMore: true };
  // 199 newer items and the card fill two pages, so the first page ends at position 100 with `hasMore: false`.
  assert.deepEqual(await readPaged({ count: 199, older }), {
    pages: [undefined, 100, 50],
    available: true,
    found: [[SECRET.itemId, SECRET.title]],
  });
});

test("older pages are read only while they can hold the active run's items", async () => {
  const pagesOf = async (options: Parameters<typeof readPaged>[0]) => (await readPaged(options)).pages;
  assert.deepEqual(await pagesOf({ count: 99 }), [undefined], "one page holds everything");
  assert.deepEqual(await pagesOf({ count: 150, statuses: ["completed", "completed"] }), [undefined], "no active run");
  assert.deepEqual(await pagesOf({ count: 150, inputSchema: { properties: { limit: {} } } }), [undefined]);
  const earlier = (position: number) => tool(position, position <= 60 ? RUN1 : RUN2);
  assert.deepEqual(await pagesOf({ count: 150, item: earlier }), [undefined], "the page reaches run 1");
  assert.equal((await pagesOf({ count: 900 })).length, 5);
  for (const earlierPosition of [51, 80, 0, -1, 1.5, "9", null]) {
    const stuck = () => ({ ...reading([tool(1)], ["completed", "running"]), hasMore: true, earlierPosition });
    assert.deepEqual(await pagesOf({ count: 150, older: stuck }), [undefined, 51], String(earlierPosition));
  }
});

test("a failed older page keeps the first one, except when T3 wants a new sign-in", async () => {
  const failing = (error: Error) => () => {
    throw error;
  };
  for (const session of [SdkEventsSession, SdkBridgeSession]) {
    for (const error of [new TransientError("network"), new Error("internal")]) {
      const read = await readPaged({ count: 150, session, older: failing(error) });
      assert.deepEqual(read, { pages: [undefined, 51], available: true, found: [] });
    }
    const denied = readPaged({ count: 150, session, older: failing(new ReauthRequiredError(401)) });
    await assert.rejects(denied, ReauthRequiredError);
  }
});

const ENDED = { lastKnownStatus: "turn_ended", settledRunId: RUN1, lastOutcome: "completed", prWatchEnded: true } as const;

test("without auto-enroll, an ended thread is read every 30 seconds for its next turn", async () => {
  await withBridge(async (bridge) => {
    bridge.register(THREAD, ENDED);
    bridge.t3.read = reading([], ["completed"]);
    assert.deepEqual(await bridge.cycle([], 10), []);
    assert.equal(bridge.t3.reads.length, 0, "27 seconds passed");
    assert.deepEqual(await bridge.cycle([], 21), []);
    assert.equal(bridge.t3.reads.length, 2, "60 seconds passed");
    assert.equal(status(bridge), "turn_ended");

    bridge.t3.read = reading([], ["completed", "running"]);
    assert.deepEqual(await bridge.cycle([], 11), []);
    const row = bridge.store.listRegistrations()[0];
    assert.deepEqual([row?.lastKnownStatus, row?.lastOutcome, row?.prWatchEnded], ["running", null, false]);
    bridge.t3.read = secondAsks();
    assert.deepEqual(ids(await bridge.cycle([], 6)), ASKED, "a running thread is read every 15 seconds");
  });
  await withBridge(async (bridge) => {
    bridge.register(THREAD, ENDED);
    bridge.t3.read = secondAsks();
    assert.deepEqual(ids(await bridge.cycle([], 11)), ASKED);
    assert.equal(status(bridge), "needs_input");
    assert.equal(bridge.store.listRegistrations()[0]?.prWatchEnded, false);
  });
});

test("an ended thread is not read when auto-enroll follows it or it is registered for one run", async () => {
  const enrollment = { projectIds: [], titlePrefixes: [], environmentIds: [ENV_ID] };
  for (const [extra, config] of [
    [{}, { enrollment }],
    [{ runId: RUN1 }, {}],
  ] as const) {
    await withBridge(async (bridge) => {
      bridge.register(THREAD, { ...ENDED, ...extra });
      bridge.t3.read = secondAsks();
      assert.deepEqual(await bridge.cycle([], 3), []);
      assert.equal(bridge.t3.reads.length, 0);
    }, { ...EVERY_CYCLE, ...config });
  }
});

test("a chat message names the secret and the thread", () => {
  const [wake] = snapshot(reading([SECRET]));
  assert.ok(wake);
  const body = { ...(wake.body as NeedsInputBody), title: "My thread" };
  const formatted = formatHumanWake(body);
  assert.equal(formatted.title, "Secret needed: Schema Probe Secret (My thread)");
  assert.equal(formatted.tag, "key");
  assert.deepEqual(formatted.text.split("\n"), [
    "Secret needed",
    "My thread",
    "Request: Schema Probe Secret",
    "Notice: secret_request",
  ]);
  const { requestTitle: _requestTitle, ...untitled } = body;
  assert.equal(formatHumanWake(untitled).title, "Secret needed: My thread");
  assert.doesNotMatch(formatHumanWake(untitled).text, /Request:/);
});
