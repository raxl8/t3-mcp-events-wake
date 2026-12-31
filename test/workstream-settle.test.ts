import assert from "node:assert/strict";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";

import { parseThreadRead, settledDedupKey } from "../src/domain.ts";
import { SdkEventsSession } from "../src/sdk-session.ts";
import { ReauthRequiredError, TransientError, type ThreadWaitResult } from "../src/session.ts";
import { evaluateWorkstreamProof, parseRunOrdinalForThread, parseThreadWait, sameRunId } from "../src/workstream.ts";
import {
  CHILD,
  PARENT,
  START,
  answered,
  inputEvent,
  readPayload,
  run,
  settledEvent,
  watchEvent,
  withBridge,
  working,
  type Bridge,
} from "./settle-harness.ts";

const RAW_RUN = `run:thread:${PARENT}:ordinal:3`;

test("a run id belongs to its thread raw or URL-encoded, and to no other", () => {
  assert.equal(run(3), "run:thread:mcp%3Alaunch%3Aabc:ordinal:3");
  assert.equal(parseRunOrdinalForThread(PARENT, run(3)), 3);
  assert.equal(parseRunOrdinalForThread(PARENT, RAW_RUN), 3);
  assert.equal(parseRunOrdinalForThread(PARENT, `run:${PARENT}:ordinal:12`), 12);
  assert.equal(parseRunOrdinalForThread(CHILD, run(1, CHILD)), 1);
  for (const foreign of [
    run(1, CHILD),
    run(3, "mcp:launch:abcd"),
    "run:thread:%E0%A4%A:ordinal:1",
    `run:thread:${PARENT}:ordinal:0`,
    `run:thread:${PARENT}:ordinal:3x`,
    `run:thread:${PARENT}`,
    "",
  ]) {
    assert.equal(parseRunOrdinalForThread(PARENT, foreign), null, foreign);
  }
  assert.equal(parseRunOrdinalForThread("100%", "run:thread:100%:ordinal:2"), 2);
  assert.equal(sameRunId(run(3), RAW_RUN), true);
  assert.equal(sameRunId(run(3), run(4)), false);
  assert.equal(sameRunId("%E0%A4%A", "%E0%A4%B"), false);
});

test("a wait payload is parsed only when it looks like one", () => {
  for (const bad of [undefined, null, "x", [], {}, { threadId: PARENT }, { status: "completed" }, { ...answered(1), timedOut: "no" }]) assert.equal(parseThreadWait(bad), undefined);
  assert.equal(parseThreadWait({ timedOut: false, resultRun: RAW_RUN })?.resultRunId, RAW_RUN);
  assert.deepEqual(parseThreadWait({ timedOut: true, pendingQuestionRequestIds: ["a", "a", "", 3, "b"] })?.pendingQuestionRequestIds, [
    "a",
    "b",
  ]);
});

function verdict(
  wait: unknown,
  read: unknown,
  seenBeforeRunId: string | null = run(2),
  minRequiredRunId: string | null = null,
) {
  const waitView = parseThreadWait(wait);
  const readView = parseThreadRead(read);
  assert.ok(waitView && readView);
  return evaluateWorkstreamProof({
    threadId: PARENT,
    wait: waitView,
    read: readView,
    seenBeforeRunId,
    minRequiredRunId,
    fallbackOutcome: "completed",
  });
}

test("proof needs a settled wait, an owned result run, and a read that agrees", () => {
  const three = ["completed", "completed", "completed"];
  const cases: Array<[string, string, unknown, unknown, (string | null)?]> = [
    ["result is latest", "proven", answered(3), readPayload(three)],
    ["raw result id", "proven", { ...answered(3), resultRun: { runId: RAW_RUN, status: "completed" } }, readPayload(three)],
    ["timed out", "hold", working, readPayload(three)],
    ["wait still running", "hold", answered(3, "running"), readPayload(three)],
    ["other thread", "rejected", { ...answered(3), threadId: CHILD }, readPayload(three)],
    ["child run", "rejected", { ...answered(3), resultRun: { runId: run(1, CHILD), status: "completed" } }, readPayload(three)],
    ["result missing", "fallback", { ...answered(3), resultRun: undefined }, readPayload(three)],
    ["result missing, new run", "hold", { ...answered(3), resultRun: undefined }, readPayload([...three, "running"])],
    ["read shows an active run", "hold", answered(3), readPayload([...three, "running"])],
    ["read lags", "hold", answered(3), readPayload(["completed", "completed"])],
    ["newer unseen run", "hold", answered(3), readPayload([...three, "completed"])],
    ["newer run seen before the wait", "proven", answered(3), readPayload([...three, "completed"]), run(4)],
    ["status disagrees", "hold", answered(3), readPayload(["completed", "completed", "failed"])],
    ["foreign latest run", "rejected", answered(3), readPayload(three, { latestRunId: run(9, CHILD) })],
    ["no latest id, newer listed", "hold", answered(2), readPayload(three, { latestRunId: null })],
    ["read waiting on delegated work", "hold", answered(3), readPayload(three, { status: "waiting" })],
    ["approval pending", "pending_input", answered(3), readPayload(three, { pendingRequestCount: 1 })],
    [
      "question ends the wait without a result",
      "pending_input",
      { threadId: PARENT, status: "running", timedOut: false, pendingQuestionRequestIds: ["q"] },
      readPayload(three),
    ],
  ];
  for (const [name, expected, wait, read, seen] of cases) assert.equal(verdict(wait, read, seen).kind, expected, name);
  const required = (read: unknown) => verdict(answered(2), read, run(3), run(3)).kind;
  assert.equal(required(readPayload(three)), "proven", "an earlier answer still proves once the read has caught up");
  assert.equal(required(readPayload(["completed", "completed"])), "hold");
  assert.equal(required(readPayload(["completed", "completed"], { latestRunId: null })), "hold");
});

test("success needs the answering run and the latest run to succeed", () => {
  const outcome = (wait: unknown, read: unknown, seen?: string) => {
    const result = verdict(wait, read, seen);
    assert.equal(result.kind, "proven");
    return result.kind === "proven" ? result.outcome : null;
  };
  assert.equal(outcome(answered(1), readPayload(["completed", "failed"]), run(2)), "failed");
  assert.equal(outcome(answered(1, "failed"), readPayload(["failed", "completed"]), run(2)), "failed");
  assert.equal(outcome(answered(1, "rolled_back"), readPayload(["rolled_back"])), "cancelled");
  assert.equal(outcome({ ...answered(1), status: "idle", resultRun: run(1) }, readPayload(["interrupted"])), "interrupted");
});

test("a turn with delegated work wakes once, for the run that answers", async () => {
  await withBridge(
    async (bridge) => {
      const { t3, store } = bridge;
      t3.watch = "absent";
      bridge.register();
      t3.wait = working;
      assert.deepEqual((await bridge.settle(settledEvent(2))).map((wake) => wake.runId), [run(2)]);
      assert.equal(bridge.held().length, 1);
      assert.equal(store.listRegistrations().length, 1, "a held thread is not auto-unregistered");
      assert.equal(t3.waits[0]?.threadId, PARENT);
      assert.deepEqual(await bridge.cycle(), []);

      t3.wait = answered(3);
      t3.read = readPayload(["completed", "completed", "completed"]);
      const [wake, ...rest] = await bridge.cycle();
      assert.deepEqual(rest, []);
      assert.ok(wake);
      assert.equal(wake.runId, run(3));
      assert.equal(wake.eventId, null);
      assert.equal(wake.outcome, "completed");
      assert.equal(wake.occurredAt, new Date(START - 58_000).toISOString());
      assert.equal(store.hasInboxDedupKey(settledDedupKey(PARENT, run(3))), true);
      assert.deepEqual(bridge.held(), []);
      assert.equal(store.listRegistrations().length, 0, "and is retired once delivered");
      assert.equal(store.getRetiredThread(wake.environmentId as string, PARENT)?.retiredRunId, run(3));

      bridge.register();
      assert.deepEqual(await bridge.settle(settledEvent(2)), []);
      assert.deepEqual(await bridge.settle(settledEvent(3)), []);
    },
    { autoUnregister: true },
  );
});

test("an ordinary turn wakes in the cycle that reports it and keeps its event id", async () => {
  await withBridge(async (bridge) => {
    bridge.register();
    bridge.t3.wait = answered(1);
    bridge.t3.read = readPayload(["completed"]);
    const wakes = await bridge.settle(settledEvent(1));
    assert.deepEqual(
      wakes.map((wake) => [wake.runId, wake.eventId, wake.source]),
      [[run(1), `evt-${PARENT}-1`, "events"]],
    );
    assert.equal(bridge.lines.some((line) => line.includes("fallback")), false);
  });
});

// T3 filters child settles out of a poll that names its threads. Another server may not.
test("child activity rechecks the held parent at once and does not wake for the child", async () => {
  await withBridge(
    async (bridge) => {
      const { t3 } = bridge;
      t3.filters = false;
      bridge.register();
      t3.wait = working;
      await bridge.settle(settledEvent(2));
      const childEvent = settledEvent(1, { parentThreadId: PARENT, isSubagentChild: true }, CHILD);
      const before = t3.waits.length;
      await bridge.settle(childEvent);
      assert.equal(t3.waits.length, before + 2, "startup and child activity, while the periodic check is not due");
      assert.equal(bridge.held().length, 1);
      assert.deepEqual(bridge.posts.map((wake) => wake.runId), [run(2)], "only the parent's own settle");
    },
    { workstreamRecheckIntervalMs: 300_000 },
  );
});

test("a reply-less latest run is covered once it was seen before the wait", async () => {
  await withBridge(async (bridge) => {
    const { t3, store } = bridge;
    bridge.register();
    t3.wait = answered(2);
    t3.read = readPayload(["completed", "completed", "completed"]);
    const wakes = await bridge.settle(settledEvent(3));
    assert.deepEqual(wakes.map((wake) => wake.runId), [run(3), run(2)]);
    assert.equal(store.listRegistrations()[0]?.settledRunId, run(3), "a snapshot must not see run 3 as new");
    assert.deepEqual(await bridge.settle(settledEvent(3)), []);
    assert.deepEqual(await bridge.cycle([{ type: "thread.run_settled", truncated: true }]), []);
  });
});

test("a follow-up read that contradicts the proof keeps the thread held", async () => {
  for (const [name, contradiction] of [
    ["active run", readPayload(["completed", "completed", "running"])],
    ["newer latest run", readPayload(["completed", "completed", "completed"])],
    ["status disagreement", readPayload(["completed", "failed"])],
  ] as const) {
    await withBridge(async (bridge) => {
      bridge.register();
      bridge.t3.wait = answered(2);
      bridge.t3.read = contradiction;
      assert.deepEqual((await bridge.settle(settledEvent(2))).map((wake) => wake.runId), [run(2)], name);
      assert.equal(bridge.held().length, 1, name);
      bridge.t3.wait = answered(3);
      bridge.t3.read = readPayload(["completed", "completed", "completed"]);
      assert.deepEqual((await bridge.cycle()).map((wake) => wake.runId), [run(3)], name);
    });
  }
});

test("the settled turn is delivered as it was when T3 cannot prove the workstream", async () => {
  const unavailable = (result: ThreadWaitResult) => ({ result });
  for (const [name, wait, reason] of [
    ["missing tool", unavailable({ available: false, reason: "unsupported" }), /unsupported/],
    ["tool error", unavailable({ available: false, reason: "error", transient: false, message: "boom" }), /boom/],
    ["no resultRun", { ...answered(2), resultRun: undefined }, /without resultRun/],
  ] as const) {
    await withBridge(async (bridge) => {
      bridge.register();
      bridge.t3.wait = wait;
      bridge.t3.read = readPayload(["completed", "completed"]);
      const wakes = await bridge.settle(settledEvent(2));
      assert.deepEqual(wakes.map((wake) => [wake.runId, wake.eventId]), [[run(2), `evt-${PARENT}-2`]], name);
      assert.equal(bridge.held().length, 0, name);
      assert.equal(bridge.lines.some((line) => /workstream fallback/.test(line) && reason.test(line)), true, name);
    });
  }
});

test("repeated transient errors and rejected proofs fall back only at the limit", async () => {
  const transient = { result: { available: false, reason: "error", transient: true, message: "network" } };
  const rejected = { ...answered(2), resultRun: { runId: run(1, CHILD), status: "completed" } };
  for (const [name, wait, read] of [
    ["wait error", transient, readPayload(["completed", "completed"])],
    ["read error", answered(2), new TransientError("network")],
    ["foreign result", rejected, readPayload(["completed", "completed"])],
  ] as const) {
    await withBridge(async (bridge) => {
      bridge.register();
      bridge.t3.wait = wait;
      bridge.t3.read = read;
      assert.deepEqual((await bridge.settle(settledEvent(2))).map((wake) => wake.runId), [run(2)], name);
      assert.deepEqual(await bridge.cycle(), [], name);
      assert.equal(bridge.held()[0]?.probeFailures, 2, name);
      assert.deepEqual(await bridge.cycle(), [], name);
      assert.equal(bridge.logged(/workstream fallback .*3 failed checks/), true, name);
    });
  }
});

test("a good answer resets the failure count", async () => {
  await withBridge(async (bridge) => {
    const transient = { result: { available: false, reason: "error", transient: true } };
    bridge.register();
    bridge.t3.wait = transient;
    await bridge.settle(settledEvent(2));
    await bridge.cycle();
    bridge.t3.wait = working;
    await bridge.cycle();
    bridge.t3.wait = transient;
    await bridge.cycle();
    assert.equal(bridge.held()[0]?.probeFailures, 1);
    assert.deepEqual(bridge.posts.map((wake) => wake.runId), [run(2)]);
  });
});

test("shutdown during a check is not counted against the thread", async () => {
  await withBridge(
    async (bridge) => {
      const stop = new AbortController();
      bridge.register();
      bridge.t3.wait = working;
      await bridge.settle(settledEvent(2));
      const wait = { available: false, reason: "error", transient: true } as const;
      bridge.t3.waitThread = async () => {
        stop.abort();
        return wait;
      };
      await bridge.cycle([], 1, stop.signal);
      assert.equal(bridge.held()[0]?.probeFailures, 0);
      assert.deepEqual(bridge.posts.map((wake) => wake.runId), [run(2)]);
    },
    { workstreamMaxProbeFailures: 1 },
  );
});

async function holdParent(bridge: Bridge): Promise<void> {
  bridge.register();
  bridge.t3.wait = working;
  assert.deepEqual((await bridge.settle(settledEvent(2))).map((wake) => wake.runId), [run(2)]);
}

test("questions and pull request wakes pass a held thread without releasing it", async () => {
  await withBridge(async (bridge) => {
    await holdParent(bridge);
    const wakes = await bridge.cycle([
      { type: "thread.needs_input", events: [inputEvent("req-1")] },
      { type: "pr.watch_wake", events: [watchEvent("w-1", "acme/widget#1 checks passed")] },
    ]);
    assert.deepEqual(wakes.map((wake) => wake.eventType), ["thread.needs_input", "pr.watch_wake"]);
    assert.equal(bridge.held().length, 1);
  });
});

test("a delegated question that ends the wait wakes the parent once and keeps it held", async () => {
  await withBridge(async (bridge) => {
    await holdParent(bridge);
    bridge.t3.wait = { threadId: PARENT, status: "completed", timedOut: false, pendingQuestionRequestIds: ["req-7"] };
    bridge.t3.read = readPayload(["completed", "completed"]);
    const wakes = await bridge.cycle([], 2);
    assert.deepEqual(wakes.map((wake) => [wake.eventType, wake.threadId, wake.requestId]), [
      ["thread.needs_input", PARENT, "req-7"],
    ]);
    assert.equal(bridge.held().length, 1);

    const fromChild = inputEvent("req-7", { parentThreadId: PARENT, isSubagentChild: true }, CHILD);
    assert.deepEqual(await bridge.cycle([{ type: "thread.needs_input", events: [fromChild] }]), []);
    const another = inputEvent("req-8", { parentThreadId: PARENT, isSubagentChild: true }, CHILD);
    const next = await bridge.cycle([{ type: "thread.needs_input", events: [another] }]);
    assert.deepEqual(next.map((wake) => [wake.threadId, wake.requestId]), [[PARENT, "req-8"]]);

    bridge.t3.wait = answered(3);
    bridge.t3.read = readPayload(["completed", "completed", "completed"]);
    assert.deepEqual((await bridge.cycle()).map((wake) => wake.runId), [run(3)]);
  });
});

test("an approval seen by the follow-up read wakes with its own kind", async () => {
  await withBridge(async (bridge) => {
    bridge.register();
    bridge.t3.wait = answered(2);
    bridge.t3.read = readPayload(["completed", "completed"], {
      pendingRequestCount: 1,
      pendingRequests: [{ requestId: "ok-1", kind: "approval" }],
    });
    const wakes = await bridge.settle(settledEvent(2));
    assert.deepEqual(wakes.map((wake) => [wake.requestId, wake.kind]), [
      [null, null],
      ["ok-1", "approval"],
    ]);
    assert.equal(bridge.held().length, 1);
  });
});

test("a watch that ends while the thread is held still lets it retire after delivery", async () => {
  await withBridge(
    async (bridge) => {
      bridge.register(PARENT, { link: "https://github.com/acme/widget/pull/1", settledRunId: run(1), lastOutcome: "completed" });
      bridge.t3.wait = working;
      await bridge.settle(settledEvent(2));
      await bridge.cycle([{ type: "pr.watch_wake", events: [watchEvent("w-1", "merged", { watchEnded: true })] }]);
      assert.equal(bridge.held().length, 1);
      assert.equal(bridge.store.listRegistrations().length, 1);
      bridge.t3.wait = answered(2);
      bridge.t3.read = readPayload(["completed", "completed"]);
      assert.deepEqual(await bridge.cycle(), [], "run 2 was announced when it settled");
      assert.equal(bridge.store.listRegistrations().length, 0);
    },
    { autoUnregister: true },
  );
});

test("a replayed older turn does not replace the held one", async () => {
  await withBridge(async (bridge) => {
    await holdParent(bridge);
    await bridge.settle(settledEvent(1));
    assert.equal(bridge.held()[0]?.triggerRunId, run(2));
    bridge.t3.wait = { result: { available: false, reason: "unsupported" } };
    assert.deepEqual(await bridge.cycle(), [], "run 2 was announced when it settled");
  });
});

test("held state survives a restart and is delivered once at startup", async () => {
  await withBridge(async (bridge) => {
    await holdParent(bridge);
    bridge.reopen();
    assert.equal(bridge.held()[0]?.triggerRunId, run(2));
    bridge.now += 3 * 3_600_000;
    bridge.t3.wait = answered(3);
    bridge.t3.read = readPayload(["completed", "completed", "completed"]);
    assert.deepEqual((await bridge.cycle()).map((wake) => wake.runId), [run(3)]);
    assert.equal(bridge.logged(/workstream recheck trigger=startup/), true);
    bridge.reopen();
    assert.deepEqual(await bridge.cycle(), []);
    assert.deepEqual(bridge.held(), []);
  });
});

test("re-authorization during a check leaves the turn held and its event unread", async () => {
  await withBridge(async (bridge) => {
    bridge.register();
    bridge.t3.waitThread = async () => {
      throw new ReauthRequiredError(401);
    };
    await assert.rejects(bridge.settle(settledEvent(2)), ReauthRequiredError);
    assert.equal(bridge.held().length, 1);
    assert.equal(bridge.store.getCursor("thread.run_settled"), null);
  });
});

test("unregistering a held thread drops its held row", async () => {
  await withBridge(async (bridge) => {
    await holdParent(bridge);
    const held = bridge.held()[0];
    assert.ok(held);
    bridge.store.removeRegistration(held.environmentId, held.threadId, held.runId);
    assert.deepEqual(bridge.held(), []);
  });
});

test("a v0.9.2 database gains held state without losing rows", async () => {
  await withBridge(async (bridge) => {
    bridge.register();
    await bridge.settle(settledEvent(1));
    bridge.reopen(() => {
      const old = new DatabaseSync(bridge.config.databasePath);
      old.exec("DROP TABLE held_workstream; ALTER TABLE outbox DROP COLUMN settle_checked;");
      old.close();
    });
    assert.equal(bridge.store.listRegistrations()[0]?.settledRunId, run(1));
    assert.equal(bridge.store.counts().accepted, 1);
    assert.equal(bridge.store.hasInboxDedupKey(settledDedupKey(PARENT, run(1))), true);
    bridge.t3.wait = working;
    assert.deepEqual(await bridge.settle(settledEvent(1)), []);
    await bridge.settle(settledEvent(2));
    assert.equal(bridge.held().length, 1);
  });
});

test("the wait before the next cycle is capped only while a thread is held", async () => {
  await withBridge(async (bridge) => {
    bridge.t3.nextPollMs = 45_000;
    bridge.register();
    await bridge.cycle();
    assert.equal(bridge.sleeps.at(-1), 45_000);
    bridge.t3.wait = working;
    await bridge.settle(settledEvent(2));
    assert.equal(bridge.sleeps.at(-1), 3000);
  });
});

test("the SDK session maps every t3_thread_wait answer", async () => {
  const calls: Array<{ name: string; arguments?: Record<string, unknown> }> = [];
  const waitWith = (answer: () => unknown, tools = [{ name: "t3_thread_wait" }]) => {
    const session = new SdkEventsSession({
      request: async () => ({}),
      listTools: async () => ({ tools }),
      callTool: async (params) => {
        calls.push(params);
        return answer() as { structuredContent?: unknown };
      },
      close: async () => undefined,
    });
    return session.waitThread({ environmentId: "env", threadId: PARENT, runId: null, timeoutMs: 100 });
  };
  const failWith = (error: unknown) => () => {
    throw error;
  };
  const reason = async (answer: () => unknown, tools?: Array<{ name: string }>) => {
    const result = await waitWith(answer, tools);
    return result.available ? "available" : `${result.reason}:${result.transient === true}`;
  };
  assert.equal(await reason(() => ({}), []), "unsupported:false");
  assert.equal(calls.length, 0);
  assert.equal(await reason(() => ({ structuredContent: answered(2) })), "available");
  assert.deepEqual(calls[0], {
    name: "t3_thread_wait",
    arguments: { environmentId: "env", threadId: PARENT, untilDelegatedWorkSettled: true, timeoutMs: 100 },
  });
  const failed = await waitWith(() => ({ isError: true, content: [{ type: "text", text: "no such thread" }] }));
  assert.deepEqual(failed, { available: false, reason: "error", transient: false, message: "no such thread" });
  assert.equal(await reason(() => ({ content: [{ type: "text", text: "not json" }] })), "error:true");
  assert.equal(await reason(failWith(new Error("fetch failed"))), "error:true");
  assert.equal(await reason(failWith(Object.assign(new Error("nope"), { code: -32601 }))), "unsupported:false");
  assert.equal(await reason(failWith(new Error("unknown argument untilDelegatedWorkSettled"))), "unsupported:false");
  assert.equal(await reason(failWith(new Error("internal"))), "error:false");
  await assert.rejects(waitWith(failWith(Object.assign(new Error("denied"), { status: 401 }))), ReauthRequiredError);
});
