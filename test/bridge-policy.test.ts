import assert from "node:assert/strict";
import { readFileSync, readdirSync } from "node:fs";
import { join } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

import { loadConfig } from "../src/config.ts";
import { ingestEvent, isChildThread, parseThreadList, parseThreadRead, type Wake } from "../src/domain.ts";
import { emptyRegistration } from "../src/store.ts";
import {
  CHILD,
  ENV_ID,
  PARENT,
  PROJECT_ID,
  START,
  answered,
  inputEvent,
  readPayload,
  run,
  settledEvent,
  watchEvent,
  withBridge,
} from "./settle-harness.ts";

const FORK = "mcp:launch:fork";
const SUBAGENT = "thread:subagent:s-1";
const FORK_LINEAGES = ["fork", "forkedFrom", null].map((relationshipToParent) => ({
  parentThreadId: PARENT,
  relationshipToParent,
}));
const CHILD_ROWS = [
  { threadId: CHILD },
  { threadId: SUBAGENT },
  { threadId: "mcp:a", parentThreadId: PARENT, relationshipToParent: "subagent" },
  { threadId: "mcp:b", relationshipToParent: "delegatedFrom" },
  { threadId: "mcp:c", delegatedFrom: { threadId: "remote" } },
];

test("delegated and subagent threads are children, and user forks are not", () => {
  for (const row of CHILD_ROWS) assert.equal(isChildThread(row), true, row.threadId);
  for (const lineage of FORK_LINEAGES) assert.equal(isChildThread({ threadId: FORK, ...lineage }), false);
  for (const delegatedFrom of [null, undefined, "", false]) {
    assert.equal(isChildThread({ threadId: FORK, delegatedFrom }), false);
  }
  const nested = { thread: { threadId: "mcp:d" }, lineage: { parentThreadId: PARENT, relationshipToParent: "subagent" } };
  const listed = parseThreadList({ threads: [...CHILD_ROWS, nested, { threadId: FORK, ...FORK_LINEAGES[0] }] }, ENV_ID);
  assert.deepEqual(listed.filter((row) => !isChildThread(row)).map((row) => row.threadId), [FORK]);
  assert.equal(listed.at(-1)?.parentThreadId, PARENT);
});

test("a thread read merges question ids into its pending requests", () => {
  const view = parseThreadRead({
    thread: { pendingQuestionRequestIds: ["a", "b"], pendingRequests: [{ requestId: "a", kind: "approval" }] },
    pendingQuestionRequestIds: ["b", "c"],
  });
  assert.deepEqual(view?.pendingQuestionRequestIds, ["a", "b", "c"]);
  assert.deepEqual(view?.pendingRequests, [
    { requestId: "a", kind: "approval" },
    { requestId: "b", kind: "user_input" },
    { requestId: "c", kind: "user_input" },
  ]);
});

test("auto-enroll and snapshots skip children and keep forks", async () => {
  await withBridge(
    async (bridge) => {
      const forks = FORK_LINEAGES.map((lineage, index) => ({ threadId: `${FORK}-${index}`, ...lineage }));
      bridge.t3.threads = [...CHILD_ROWS, ...forks];
      bridge.t3.read = readPayload(["running"]);
      bridge.register(SUBAGENT, { snapshotted: false });
      await bridge.cycle([{ type: "thread.run_settled", truncated: true }]);
      const enrolled = bridge.store.listRegistrations().map((row) => row.threadId).sort();
      assert.deepEqual(enrolled, [...forks.map((fork) => fork.threadId), SUBAGENT].sort());
      assert.deepEqual([...new Set(bridge.t3.reads)].sort(), forks.map((fork) => fork.threadId));
    },
    { enrollment: { projectIds: [], titlePrefixes: [], environmentIds: [ENV_ID] } },
  );
});

test("a child event reaches its registered parent only as a question or as activity", () => {
  const registration = (threadId: string) =>
    emptyRegistration({
      environmentId: ENV_ID,
      threadId,
      runId: null,
      projectId: PROJECT_ID,
      title: null,
      link: null,
      registeredAt: "2026-12-27T00:00:00.000Z",
    });
  const ingest = (
    claimedType: Parameters<typeof ingestEvent>[0]["claimedType"],
    event: Parameters<typeof ingestEvent>[0]["event"],
    threadIds = [PARENT],
    includeSubagentChildren = false,
  ) =>
    ingestEvent({
      claimedType,
      event,
      registrations: threadIds.map(registration),
      whitelist: { environmentIds: [], threadIds: [], runIds: [] },
      includeSubagentChildren,
    });
  const lineage = { parentThreadId: PARENT, isSubagentChild: true };
  const question = ingest("thread.needs_input", inputEvent("q", lineage, CHILD));
  assert.equal(question.disposition, "wake");
  if (question.disposition === "wake") {
    assert.equal(question.wake.dedupKey, `input:${PARENT}:q`);
    assert.equal(question.wake.body.threadId, PARENT);
    assert.equal(question.wake.body.runId, null);
  }
  assert.deepEqual(ingest("thread.run_settled", settledEvent(1, lineage, CHILD)), {
    disposition: "child_activity",
    parentThreadId: PARENT,
    childThreadId: CHILD,
  });
  const strangers = ["mcp:other"];
  assert.equal(ingest("thread.needs_input", inputEvent("q", lineage, CHILD), strangers).disposition, "ignore");
  assert.equal(ingest("thread.run_settled", settledEvent(1, lineage, CHILD), strangers).disposition, "ignore");
  assert.equal(ingest("pr.watch_wake", watchEvent("w", "merged", { ...lineage, threadId: CHILD })).disposition, "ignore");
  const included = ingest("thread.needs_input", inputEvent("q", lineage, CHILD), [PARENT, CHILD], true);
  assert.equal(included.disposition === "wake" && included.wake.body.threadId, CHILD);
  for (const fork of FORK_LINEAGES) {
    const event = settledEvent(1, fork, FORK);
    assert.equal(ingest("thread.run_settled", event, [PARENT, FORK]).disposition, "wake");
  }
});

test("the meaningful filter keeps opened, merged, and flagged pull request wakes", async () => {
  await withBridge(
    async (bridge) => {
      bridge.register();
      const wakes = await bridge.cycle([
        {
          type: "pr.watch_wake",
          events: [
            watchEvent("w-1", "acme/widget#1 opened"),
            watchEvent("w-2", "acme/widget#1 checks passed", { watchEnded: true }),
            watchEvent("w-3", "checks failed, needs Alexian"),
            watchEvent("w-4", "acme/widget#1 merged"),
          ],
        },
      ]);
      assert.deepEqual(wakes.map((wake) => [wake.eventId, wake.needsAlexian]), [
        ["w-1", undefined],
        ["w-3", true],
        ["w-4", undefined],
      ]);
      assert.equal(bridge.store.listRegistrations()[0]?.prWatchEnded, true);
      const log = readFileSync(join(bridge.dir, "logs", "filtered.log"), "utf8").trim().split("\n");
      assert.equal(log.length, 1);
      assert.match(log[0] ?? "", /checks passed/);
    },
    { bridgeWakeFilter: "meaningful" },
  );
});

test("a truncated page delivers its live events before it recovers any thread", async () => {
  await withBridge(async (bridge) => {
    bridge.register();
    bridge.register("mcp:launch:other");
    let postedBeforeRead = -1;
    // The live settle reads its own thread first. Only recovery reads the other one.
    bridge.t3.onRead = (threadId) => {
      if (threadId === "mcp:launch:other" && postedBeforeRead < 0) postedBeforeRead = bridge.posts.length;
    };
    bridge.t3.read = readPayload(["running"]);
    await bridge.cycle([{ type: "thread.run_settled", events: [settledEvent(1)], truncated: true }]);
    assert.equal(postedBeforeRead, 1);
  });
});

test("a crash between a truncated page and its recovery is made up on restart", async () => {
  await withBridge(async (bridge) => {
    bridge.register();
    bridge.t3.read = new Error("crash");
    await assert.rejects(bridge.cycle([{ type: "thread.run_settled", truncated: true }]), /crash/);
    bridge.reopen();
    bridge.t3.read = readPayload(["completed"]);
    assert.deepEqual((await bridge.cycle()).map((wake) => [wake.source, wake.runId]), [["snapshot", run(1)]]);
    const reads = bridge.t3.reads.length;
    await bridge.cycle();
    assert.equal(bridge.t3.reads.length, reads, "the gap is recovered once");
  });
});

test("a recent snapshot settle is proven first, and a stale one is recorded without a wake", async () => {
  await withBridge(async (bridge) => {
    const gap = { type: "thread.run_settled", truncated: true } as const;
    bridge.register();
    bridge.t3.wait = answered(1);
    bridge.t3.read = readPayload(["completed"]);
    assert.deepEqual((await bridge.cycle([gap])).map((wake) => [wake.source, wake.runId]), [["snapshot", run(1)]]);

    bridge.now += 31 * 60_000;
    bridge.t3.read = readPayload(["completed", "completed"]);
    assert.deepEqual(await bridge.cycle([gap]), []);
    assert.equal(bridge.store.listRegistrations()[0]?.settledRunId, run(2));
    assert.deepEqual(await bridge.cycle([gap]), []);
    assert.deepEqual(await bridge.settle(settledEvent(2)), []);
  });
});

function snapshotSettle(ordinal: number, occurredAt: number): Wake {
  return {
    dedupKey: `settled:${PARENT}:${run(ordinal)}`,
    body: {
      schemaVersion: 1,
      source: "snapshot",
      eventType: "thread.run_settled",
      eventId: null,
      occurredAt: new Date(occurredAt).toISOString(),
      environmentId: ENV_ID,
      projectId: PROJECT_ID,
      threadId: PARENT,
      runId: run(ordinal),
      requestId: null,
      outcome: "completed",
      kind: null,
      untrusted: true,
      notice: { class: "coding_round_incomplete" },
    },
  };
}

test("the outbox sends live wakes first and drops an unchecked stale snapshot backlog", async () => {
  await withBridge(async (bridge) => {
    const { store } = bridge;
    const now = new Date(START).toISOString();
    const live = snapshotSettle(3, START);
    live.body.source = "events";
    store.acceptWake(snapshotSettle(1, START), now);
    store.acceptWake(snapshotSettle(2, START), now);
    store.acceptWake(live, now);
    const claimed = store.claimPendingOutbox(2, now);
    assert.deepEqual(claimed.map((row) => row.dedupKey), [3, 1].map((ordinal) => `settled:${PARENT}:${run(ordinal)}`));
    for (const row of claimed) store.releaseOutbox(row.id);
    store.acceptWake(snapshotSettle(4, START - 86_400_000), now);
    store.acceptWake(snapshotSettle(5, START - 86_400_000), now, null, true);
    assert.deepEqual((await bridge.cycle()).map((wake) => wake.runId), [run(3), run(1), run(2), run(5)]);
    assert.equal(store.counts().pending, 0);
  });
});

test("the poll wait ceiling defaults to a minute and zero removes it", async () => {
  for (const [pollMaxIntervalMs, expected] of [
    [undefined, 60_000],
    [0, 600_000],
  ] as const) {
    await withBridge(
      async (bridge) => {
        bridge.register();
        bridge.t3.nextPollMs = 600_000;
        await bridge.cycle();
        assert.deepEqual(bridge.sleeps, [expected]);
      },
      { pollMaxIntervalMs },
    );
  }
});

test("new settings load from the environment and reject bad values", () => {
  const load = (env: Record<string, string>) => loadConfig(env, { cwd: "/srv/wake" });
  const defaults = load({});
  assert.equal(defaults.bridgeWakeFilter, "all");
  assert.equal(defaults.filteredLogPath, "/srv/wake/data/filtered.log");
  assert.equal(load({ DATABASE_PATH: "/var/lib/w/x.sqlite" }).filteredLogPath, "/var/lib/w/filtered.log");
  assert.equal(load({ BRIDGE_FILTERED_LOG: "logs/drop.log" }).filteredLogPath, "/srv/wake/logs/drop.log");
  for (const off of ["off", ""]) assert.equal(load({ BRIDGE_FILTERED_LOG: off }).filteredLogPath, null);
  assert.equal(load({ BRIDGE_WAKE_FILTER: "meaningful" }).bridgeWakeFilter, "meaningful");
  for (const bad of [
    { BRIDGE_WAKE_FILTER: "some" },
    { BRIDGE_MAX_POLL_MS: "-1" },
    { WORKSTREAM_WAIT_TIMEOUT_MS: "0" },
    { WORKSTREAM_MAX_PROBE_FAILURES: "51" },
  ]) {
    assert.throws(() => load(bad as unknown as Record<string, string>), new RegExp(Object.keys(bad)[0] ?? ""));
  }
});

test("no time-based settle delay remains", () => {
  const root = fileURLToPath(new URL("..", import.meta.url));
  const names = readdirSync(join(root, "src"), { recursive: true, encoding: "utf8" }).filter((name) => name.endsWith(".ts"));
  assert.ok(names.length > 10);
  for (const path of [...names.map((name) => join("src", name)), "docs/config-reference.generated.md", "deploy/node.env.example"]) {
    assert.doesNotMatch(readFileSync(join(root, path), "utf8"), /COALESCE_MS|coalesceHeld|\/workspace\/t3-bridge/, path);
  }
});
