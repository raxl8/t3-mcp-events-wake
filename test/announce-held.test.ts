import assert from "node:assert/strict";
import test from "node:test";

import { PARENT, PROJECT_ID, answered, readPayload, run, settledEvent, withBridge, working } from "./settle-harness.ts";

const delegating = readPayload(["completed", "completed"], {
  status: "waiting",
  pendingBackgroundTasks: [{ taskId: "node:delegated-task:1", runId: run(2), kind: "subagent" }],
});

test("each completed settle wakes at once while delegated work runs, and is not repeated later", async () => {
  await withBridge(async (bridge) => {
    bridge.register();
    bridge.t3.wait = working;
    bridge.t3.read = delegating;
    assert.deepEqual((await bridge.settle(settledEvent(1))).map((wake) => wake.runId), [run(1)]);
    assert.deepEqual((await bridge.settle(settledEvent(2))).map((wake) => wake.runId), [run(2)]);
    assert.equal(bridge.held().length, 1, "the thread stays held so its delegated work is followed");
    bridge.t3.wait = answered(2);
    bridge.t3.read = readPayload(["completed", "completed"]);
    assert.deepEqual(await bridge.cycle([], 3), [], "the end of the delegated work sends no duplicate");
    assert.deepEqual(bridge.held(), []);
  });
});

test("a hold from before the change announces its latest held turn once at startup", async () => {
  await withBridge(
    async (bridge) => {
      bridge.register();
      bridge.t3.wait = working;
      bridge.t3.read = delegating;
      assert.deepEqual(await bridge.settle(settledEvent(1)), [], "Side keeps holding");
      await bridge.settle(settledEvent(2));
      assert.equal(bridge.held().length, 1);
      bridge.reopen();
      // Same database, now routed to the default webhook.
      bridge.config.webhookTargetByProject = {};
      const wakes = await bridge.cycle([], 2);
      assert.deepEqual(wakes.map((wake) => wake.runId), [run(2)], "only the latest held turn, not the older covered one");
      bridge.reopen();
      assert.deepEqual(await bridge.cycle([], 2), [], "a second restart sends nothing again");
      assert.equal(bridge.held().length, 1);
    },
    { webhookTargetByProject: { [PROJECT_ID]: "side" }, webhookTargets: { side: { url: "https://side.example.invalid/hook", secret: "fixture-secret" } } },
  );
});

test("a thread routed to the Side webhook still waits for its delegated work", async () => {
  await withBridge(
    async (bridge) => {
      bridge.register();
      bridge.t3.wait = working;
      bridge.t3.read = delegating;
      assert.deepEqual(await bridge.settle(settledEvent(2)), []);
      assert.equal(bridge.held().length, 1);
      bridge.t3.wait = answered(2);
      bridge.t3.read = readPayload(["completed", "completed"]);
      assert.deepEqual((await bridge.cycle([], 3)).map((wake) => wake.runId), [run(2)]);
    },
    { webhookTargetByProject: { [PROJECT_ID]: "side" }, webhookTargets: { side: { url: "https://side.example.invalid/hook", secret: "fixture-secret" } } },
  );
});

test("an older completed turn that arrives while a later turn is held wakes too", async () => {
  await withBridge(async (bridge) => {
    bridge.register();
    bridge.t3.wait = working;
    bridge.t3.read = delegating;
    assert.deepEqual((await bridge.settle(settledEvent(2))).map((wake) => wake.runId), [run(2)]);
    assert.deepEqual((await bridge.settle(settledEvent(1))).map((wake) => wake.runId), [run(1)]);
    assert.equal(bridge.held()[0]?.triggerRunId, run(2));
    assert.equal(PARENT, bridge.held()[0]?.threadId);
  });
});
