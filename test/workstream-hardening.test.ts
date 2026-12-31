import assert from "node:assert/strict";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";

import { settledDedupKey } from "../src/domain.ts";
import { createLogger } from "../src/redact.ts";
import { StaleCursorError, TransientError } from "../src/session.ts";
import { holdSettle } from "../src/settle.ts";
import { parseRunOrdinalForThread } from "../src/workstream.ts";
import {
  CHILD,
  ENV_ID,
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

const PR_LINK = "https://github.com/acme/widget/pull/1";
const GAP = { type: "thread.run_settled", truncated: true } as const;
const UNSUPPORTED = { result: { available: false, reason: "unsupported" } };
const completed = (count: number) => Array.from({ length: count }, () => "completed");
const onlyRuns = (...runIds: string[]) => ({ whitelist: { environmentIds: [], threadIds: [], runIds } });

async function hold(bridge: Bridge, ordinal = 2): Promise<void> {
  bridge.t3.wait = working;
  assert.deepEqual((await bridge.settle(settledEvent(ordinal))).map((wake) => wake.runId), [run(ordinal)]);
  assert.equal(bridge.held().length, 1);
}

// 1. Run whitelist

test("a run whitelist blocks an answer it does not name and still closes the hold", async () => {
  await withBridge(async (bridge) => {
    bridge.register();
    bridge.t3.wait = answered(3);
    bridge.t3.read = readPayload(completed(3));
    assert.deepEqual((await bridge.settle(settledEvent(2))).map((wake) => wake.runId), [run(2)]);
    assert.deepEqual(bridge.held(), []);
    assert.equal(bridge.logged(/filtered_by_whitelist/), true);
    assert.equal(bridge.store.listRegistrations()[0]?.settledRunId, run(3));
    bridge.t3.wait = UNSUPPORTED;
    assert.deepEqual(await bridge.settle(settledEvent(2)), [], "the turn that led to the blocked answer is closed too");
  }, onlyRuns(run(2)));
  await withBridge(async (bridge) => {
    bridge.register(PARENT, { runId: run(2) });
    bridge.t3.wait = answered(3);
    bridge.t3.read = readPayload(completed(3));
    assert.deepEqual((await bridge.settle(settledEvent(2))).map((wake) => wake.runId), [run(2)], "a registration for one run obeys it as well");
  }, onlyRuns(run(2)));
});

test("a run whitelist blocks a question found by a check for another run", async () => {
  await withBridge(async (bridge) => {
    bridge.register();
    const question = { ...working, timedOut: false, pendingQuestionRequestIds: ["q-1"] };
    bridge.t3.wait = { ...question, runId: run(3) };
    assert.deepEqual((await bridge.settle(settledEvent(2))).map((wake) => wake.runId), [run(2)]);
    bridge.t3.wait = { ...question, runId: run(2) };
    assert.deepEqual((await bridge.cycle()).map((wake) => wake.requestId), ["q-1"]);
  }, onlyRuns(run(2)));
});

test("a registration for one run receives the run that answers its workstream", async () => {
  await withBridge(async (bridge) => {
    bridge.register(PARENT, { runId: run(2) });
    bridge.t3.wait = answered(3);
    bridge.t3.read = readPayload(completed(3));
    assert.deepEqual((await bridge.settle(settledEvent(2))).map((wake) => wake.runId), [run(2), run(3)]);
    assert.equal(bridge.t3.waits[0]?.runId, run(2));
  });
});

// 2. Delegated questions

test("a child question passes the server's filter only while its parent is held", async () => {
  await withBridge(async (bridge) => {
    bridge.register();
    const lineage = { parentThreadId: PARENT, isSubagentChild: true };
    const ask = (id: string, extra = {}) => ({
      type: "thread.needs_input" as const,
      events: [inputEvent(id, { ...lineage, ...extra }, CHILD)],
    });
    assert.deepEqual(await bridge.cycle([ask("early")]), [], "the server drops it for a poll that names the parent");
    await hold(bridge);
    const wakes = await bridge.cycle([ask("q-1")]);
    assert.deepEqual(wakes.map((wake) => [wake.eventType, wake.threadId, wake.requestId]), [
      ["thread.needs_input", PARENT, "q-1"],
    ]);
    assert.deepEqual(await bridge.cycle([ask("q-2", { parentThreadId: "mcp:stranger" })]), []);
    const stranger = { type: "thread.needs_input" as const, events: [inputEvent("q-3", {}, "mcp:stranger")] };
    assert.deepEqual(await bridge.cycle([stranger]), [], "the wider poll does not widen what is forwarded");
    const waits = bridge.t3.waits.length;
    await bridge.settle(settledEvent(1, lineage, CHILD));
    assert.equal(bridge.t3.waits.length, waits + 1, "settle polls keep the narrow filter");
    assert.equal(bridge.held().length, 1);
  });
});

test("a wait that times out without naming the question still surfaces it once", async () => {
  await withBridge(async (bridge) => {
    bridge.register();
    bridge.t3.read = readPayload(completed(2), { pendingQuestionRequestIds: ["q-1"] });
    bridge.t3.wait = working;
    const wakes = await bridge.settle(settledEvent(2), 3);
    assert.deepEqual(wakes.map((wake) => [wake.eventType, wake.requestId ?? wake.runId]), [
      ["thread.run_settled", run(2)],
      ["thread.needs_input", "q-1"],
    ]);
    assert.equal(bridge.held().length, 1);

    bridge.t3.read = new TransientError("network");
    assert.deepEqual(await bridge.cycle(), []);
    assert.equal(bridge.held()[0]?.probeFailures, 0, "that read is best effort");
  });
});

// 3. Gap recovery

test("a gap whose recovery was deferred is recovered on the next cycle", async () => {
  for (const cause of ["truncated page", "stale cursor"]) {
    await withBridge(async (bridge) => {
      bridge.register();
      bridge.t3.read = new TransientError("network");
      if (cause === "stale cursor") bridge.t3.failPoll = { type: "thread.run_settled", error: new StaleCursorError() };
      assert.deepEqual(await bridge.cycle(cause === "stale cursor" ? [] : [GAP]), [], cause);
      assert.equal(bridge.store.isGapPending(), true, cause);
      assert.deepEqual(await bridge.cycle(), [], cause);
      assert.equal(bridge.store.isGapPending(), true, `${cause}, deferred again`);
      bridge.t3.read = readPayload(["completed"]);
      assert.deepEqual((await bridge.cycle()).map((wake) => wake.runId), [run(1)], cause);
      assert.equal(bridge.store.isGapPending(), false, cause);
    });
  }
});

// 4. Stale proofs

test("a proof older than the settled turn does not answer for it", async () => {
  for (const read of [readPayload(["completed"]), readPayload(["completed"], { latestRunId: null })]) {
    await withBridge(async (bridge) => {
      bridge.register();
      bridge.t3.wait = answered(1);
      bridge.t3.read = read;
      assert.deepEqual((await bridge.settle(settledEvent(2))).map((wake) => wake.runId), [run(2)]);
      assert.equal(bridge.store.hasInboxDedupKey(settledDedupKey(PARENT, run(2))), true);
      bridge.t3.wait = answered(2);
      bridge.t3.read = readPayload(completed(2));
      assert.deepEqual(await bridge.settle(settledEvent(2)), [], "already announced when it settled");
    });
  }
});

// 5. Status agreement

test("a failed thread header never becomes a completed wake", async () => {
  await withBridge(async (bridge) => {
    bridge.register();
    bridge.t3.wait = answered(1);
    bridge.t3.read = readPayload(["completed"], { status: "failed" });
    assert.deepEqual((await bridge.settle(settledEvent(1))).map((wake) => [wake.runId, wake.outcome]), [[run(1), "completed"]], "header and latest run disagree");
    assert.equal(bridge.held().length, 1);
  });
  await withBridge(async (bridge) => {
    bridge.register();
    bridge.t3.wait = answered(1);
    bridge.t3.read = readPayload(["completed"], { status: "failed", latestRunId: run(2) });
    const wakes = await bridge.settle(settledEvent(2));
    assert.deepEqual(wakes.map((wake) => [wake.runId, wake.outcome]), [
      [run(2), "completed"],
      [run(1), "failed"],
    ]);
  });
  await withBridge(async (bridge) => {
    bridge.register();
    bridge.t3.wait = answered(1);
    bridge.t3.read = readPayload(["failed", "completed"]);
    assert.deepEqual((await bridge.settle(settledEvent(2))).map((wake) => [wake.runId, wake.outcome]), [[run(2), "completed"]], "wait and read disagree about the answering run");
  });
});

// 6. Retirement after a newer round

const watchEnd = (id: string) => ({
  type: "pr.watch_wake" as const,
  events: [watchEvent(id, "acme/widget#1 merged", { watchEnded: true })],
});

test("a watch that ends during a newer run does not retire the thread", async () => {
  await withBridge(
    async (bridge) => {
      bridge.register(PARENT, { link: PR_LINK });
      bridge.t3.wait = answered(1);
      bridge.t3.read = readPayload(["completed"]);
      assert.equal((await bridge.settle(settledEvent(1))).length, 1);
      bridge.t3.read = readPayload(["completed", "running"]);
      assert.deepEqual(await bridge.cycle([GAP]), []);
      const row = bridge.store.listRegistrations()[0];
      assert.equal(row?.lastKnownStatus, "running");
      assert.equal(row?.settledRunId, run(1), "run 1 stays recorded, so a later gap cannot replay it");
      await bridge.cycle([watchEnd("w-1")]);
      assert.equal(bridge.store.listRegistrations().length, 1);
    },
    { autoUnregister: true },
  );
});

test("a registration for one finished run still retires while the thread works on another", async () => {
  await withBridge(
    async (bridge) => {
      bridge.register(PARENT, { runId: run(1), link: PR_LINK });
      bridge.t3.wait = answered(1);
      bridge.t3.read = readPayload(["completed"]);
      await bridge.settle(settledEvent(1));
      bridge.t3.read = readPayload(["completed", "running"]);
      await bridge.cycle([GAP]);
      await bridge.cycle([watchEnd("w-1")]);
      assert.equal(bridge.store.listRegistrations().length, 0);
    },
    { autoUnregister: true },
  );
});

test("a gap while a thread is held does not forget that its watch ended", async () => {
  await withBridge(
    async (bridge) => {
      bridge.register(PARENT, { link: PR_LINK, settledRunId: run(1), lastOutcome: "completed" });
      await hold(bridge);
      await bridge.cycle([watchEnd("w-1")]);
      bridge.t3.read = readPayload(completed(2));
      await bridge.cycle([GAP]);
      bridge.t3.wait = answered(2);
      assert.equal((await bridge.cycle()).length, 0, "run 2 was announced when it settled");
      assert.equal(bridge.store.listRegistrations().length, 0);
    },
    { autoUnregister: true },
  );
});

// 7. A settle and a question in one snapshot

test("a question in the same snapshot as a settle is queued first and keeps the thread registered", async () => {
  await withBridge(
    async (bridge) => {
      bridge.register();
      bridge.t3.read = readPayload(["completed"], {
        pendingRequestCount: 1,
        pendingRequests: [{ requestId: "q-1", kind: "approval" }],
      });
      const wakes = await bridge.cycle([GAP]);
      assert.deepEqual(wakes.map((wake) => wake.requestId ?? wake.runId), ["q-1", run(1)]);
      assert.equal(bridge.store.listRegistrations().length, 1);
      assert.deepEqual(await bridge.cycle([GAP]), []);
      assert.equal(bridge.store.listRegistrations().length, 1, "a later gap does not retire it either");
    },
    { autoUnregister: true },
  );
});

// 8. Dedup across replaced turns

test("one wake answers for every turn its hold went through", async () => {
  await withBridge(async (bridge) => {
    bridge.register();
    bridge.t3.read = readPayload(completed(4));
    await hold(bridge, 1);
    assert.equal(bridge.held()[0]?.lastSeenRunId, run(4));
    await bridge.settle(settledEvent(2));
    assert.equal(bridge.held()[0]?.triggerRunId, run(2));
    assert.equal(bridge.held()[0]?.lastSeenRunId, run(4), "a newer turn does not lower the latest run seen");
    bridge.t3.wait = answered(3);
    assert.deepEqual((await bridge.cycle()).map((wake) => wake.runId), [run(3)]);
    bridge.t3.wait = UNSUPPORTED;
    for (const ordinal of [1, 2, 3, 4]) {
      assert.deepEqual(await bridge.settle(settledEvent(ordinal)), [], `replay of run ${ordinal}`);
    }
    assert.deepEqual((await bridge.settle(settledEvent(5))).map((wake) => wake.runId), [run(5)]);
  });
});

test("an older turn that arrives during a hold is covered by its wake", async () => {
  await withBridge(async (bridge) => {
    bridge.register();
    await hold(bridge, 2);
    assert.deepEqual((await bridge.settle(settledEvent(1))).map((wake) => wake.runId), [run(1)], "the older turn is announced too");
    bridge.t3.wait = UNSUPPORTED;
    assert.deepEqual(await bridge.cycle(), [], "run 2 was announced when it settled");
    assert.deepEqual(await bridge.settle(settledEvent(1)), []);
  });
});

test("a newer held turn starts a round that the old watch end does not close", async () => {
  await withBridge(
    async (bridge) => {
      bridge.register(PARENT, { link: PR_LINK });
      await hold(bridge, 1);
      await bridge.cycle([watchEnd("w-1")]);
      await bridge.settle(settledEvent(2));
      bridge.t3.wait = answered(2);
      bridge.t3.read = readPayload(completed(2));
      assert.equal((await bridge.cycle()).length, 0, "run 2 was announced when it settled");
      assert.equal(bridge.store.listRegistrations().length, 1);
    },
    { autoUnregister: true },
  );
});

// 9. Registration replaced during a check

test("a check that outlives its registration leaves the replacement alone", async () => {
  for (const [name, wait] of [
    ["proof", answered(2)],
    ["fallback", UNSUPPORTED],
    ["question", { ...working, timedOut: false, pendingQuestionRequestIds: ["q-1"] }],
    ["still working", working],
  ] as const) {
    for (const heldAgain of [false, true]) {
      await withBridge(async (bridge) => {
        const label = `${name}, held again: ${heldAgain}`;
        const { t3 } = bridge;
        bridge.register(PARENT, { chatId: "old-chat" });
        t3.wait = wait;
        t3.read = readPayload(completed(2));
        const ask = t3.waitThread.bind(t3);
        t3.waitThread = async (input) => {
          const held = bridge.held()[0];
          assert.ok(held);
          bridge.store.removeRegistration(ENV_ID, PARENT, null);
          bridge.register(PARENT, { chatId: "new-chat" });
          const row = bridge.store.listRegistrations()[0];
          assert.ok(row);
          if (heldAgain) holdSettle(bridge.store, row, held.triggerWake, held.heldSince, createLogger([], () => undefined));
          return ask(input);
        };
        assert.deepEqual((await bridge.settle(settledEvent(2))).map((wake) => [wake.runId, wake.chatId]), [[run(2), "old-chat"]], label);
        const [row] = bridge.store.listRegistrations();
        assert.equal(row?.chatId, "new-chat", label);
        assert.equal(row?.settledRunId, null, label);
        assert.equal(row?.lastEventType, null, label);
        assert.deepEqual(bridge.held().map((held) => held.lastReason), heldAgain ? [null] : [], label);
      });
    }
  }
});

// 10. Malformed held rows

test("malformed held rows are quarantined and the healthy thread is still delivered", async () => {
  await withBridge(async (bridge) => {
    const threads = { "mcp:bad-json": "{", "mcp:bad-shape": '{"dedupKey":"x","body":{}}', "mcp:healthy": null };
    bridge.t3.wait = { ...working, threadId: undefined };
    for (const threadId of Object.keys(threads)) {
      bridge.register(threadId);
      assert.deepEqual((await bridge.settle(settledEvent(1, {}, threadId))).map((wake) => wake.threadId), [threadId]);
    }
    assert.equal(bridge.held().length, 3);
    bridge.reopen(() => {
      const db = new DatabaseSync(bridge.config.databasePath);
      for (const [threadId, json] of Object.entries(threads)) {
        if (json === null) continue;
        db.prepare("UPDATE held_workstream SET trigger_wake_json = ? WHERE thread_id = ?").run(json, threadId);
      }
      db.prepare("UPDATE held_workstream SET covered_wakes_json = '[{}' WHERE thread_id = 'mcp:healthy'").run();
      db.close();
    });
    bridge.t3.wait = UNSUPPORTED;
    assert.deepEqual(await bridge.cycle(), [], "the healthy thread was announced before the restart");
    assert.equal(bridge.logged(/workstream malformed thread=mcp:bad-json .*not valid JSON/), true);
    assert.equal(bridge.logged(/workstream malformed thread=mcp:bad-shape /), true);
    const db = new DatabaseSync(bridge.config.databasePath);
    const kept = db.prepare("SELECT thread_id, raw_json FROM held_workstream_quarantine ORDER BY thread_id").all();
    db.close();
    assert.deepEqual(kept.map((row) => [row.thread_id, row.raw_json]), [
      ["mcp:bad-json", "{"],
      ["mcp:bad-shape", threads["mcp:bad-shape"]],
    ]);
    assert.deepEqual(await bridge.cycle(), []);
  });
});

test("a held row written before hold ids existed is still delivered", async () => {
  await withBridge(async (bridge) => {
    bridge.register();
    await hold(bridge);
    bridge.reopen(() => {
      const db = new DatabaseSync(bridge.config.databasePath);
      db.exec(`ALTER TABLE held_workstream DROP COLUMN hold_id;
        ALTER TABLE held_workstream DROP COLUMN covered_wakes_json;
        DROP TABLE held_workstream_quarantine;`);
      db.close();
    });
    assert.ok(bridge.held()[0]?.holdId);
    bridge.t3.wait = UNSUPPORTED;
    assert.deepEqual(await bridge.cycle(), [], "run 2 was announced before the restart");
    assert.deepEqual(bridge.held(), []);
  });
});

// 11. Bad wait answers

test("a wait answer without timedOut counts as a failed check", async () => {
  await withBridge(async (bridge) => {
    bridge.register();
    bridge.t3.wait = { status: "completed" };
    assert.deepEqual((await bridge.settle(settledEvent(2))).map((wake) => wake.runId), [run(2)]);
    assert.deepEqual(await bridge.cycle(), []);
    assert.deepEqual(await bridge.cycle(), []);
    assert.equal(bridge.logged(/workstream fallback .*3 failed checks/), true);
  });
});

test("a wait answer for another thread cannot raise a question or keep the hold", async () => {
  for (const timedOut of [true, false]) {
    await withBridge(async (bridge) => {
      bridge.register();
      bridge.t3.wait = { threadId: CHILD, status: "completed", timedOut, pendingQuestionRequestIds: ["q-1"] };
      assert.deepEqual((await bridge.settle(settledEvent(2))).map((wake) => [wake.eventType, wake.runId]), [["thread.run_settled", run(2)]]);
      assert.equal(bridge.held()[0]?.probeFailures, 1);
    });
  }
});

// 13. Run id spelling

test("one run wakes once whichever way its id is spelled", async () => {
  await withBridge(async (bridge) => {
    bridge.register();
    const raw = `run:thread:${PARENT}:ordinal:1`;
    const first = await bridge.settle(settledEvent(1, { runId: raw }));
    assert.deepEqual(first.map((wake) => wake.runId), [raw], "the wake keeps the id T3 sent");
    assert.deepEqual(await bridge.settle({ ...settledEvent(1), eventId: "evt-encoded" }), []);
    assert.equal(settledDedupKey(PARENT, raw), settledDedupKey(PARENT, run(1)));
    assert.notEqual(settledDedupKey(PARENT, run(1)), settledDedupKey(PARENT, run(2)));
    assert.equal(settledDedupKey("thread", "run"), "settled:thread:run");
  });
});

test("a run id with no thread id belongs to no thread, and a thread: prefix is part of the id", () => {
  assert.equal(parseRunOrdinalForThread("thread", "run:thread:ordinal:1"), null);
  assert.equal(parseRunOrdinalForThread("thread", "run:thread:thread:ordinal:1"), 1);
  for (const id of ["run:thread:custom:1:ordinal:2", "run:thread:thread:custom:1:ordinal:2", run(2, "thread:custom:1")]) {
    assert.equal(parseRunOrdinalForThread("thread:custom:1", id), 2, id);
  }
});

// 14. Poll floor

test("a short recheck interval does not poll faster than the floor", async () => {
  await withBridge(
    async (bridge) => {
      bridge.t3.nextPollMs = 45_000;
      bridge.register();
      await hold(bridge);
      assert.equal(bridge.sleeps.at(-1), 1000);
      assert.equal(bridge.now, START + 1000);
    },
    { workstreamRecheckIntervalMs: 100, pollMinIntervalMs: 1000 },
  );
});
