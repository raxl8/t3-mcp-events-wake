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
import {
  CHILD,
  ENV_ID,
  START,
  inputEvent,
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
    assert.deepEqual(ids(posts), ASKED);
    assert.deepEqual([posts[0]?.kind, posts[0]?.requestTitle, posts[0]?.runId], ["secret_request", SECRET.title, run2]);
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
  assert.deepEqual(threadReadArguments({ properties: { limit: {} } }, input), { ...input, limit: 50 });
  for (const [inputSchema, expected] of [
    [{ type: "object", properties: { threadId: {}, view: {}, limit: {} } }, { ...input, view: "activity", limit: 50 }],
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
