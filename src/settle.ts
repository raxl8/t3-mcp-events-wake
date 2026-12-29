import { iso, type Clock } from "./clock.ts";
import {
  DEFAULT_WORKSTREAM_MAX_PROBE_FAILURES,
  DEFAULT_WORKSTREAM_RECHECK_INTERVAL_MS,
  DEFAULT_WORKSTREAM_WAIT_TIMEOUT_MS,
  type Config,
} from "./config.ts";
import {
  allows,
  inputWake,
  isWaitingForDelegatedWork,
  pendingInputWakesFromSnapshot,
  pickRun,
  requestIsForRegistration,
  settledDedupKey,
  type Registration,
  type SettledWake,
  type ThreadReadView,
  type Whitelist,
} from "./domain.ts";
import { classifyTurn } from "./notice.ts";
import { selectWebhookTargetName, shouldAutoUnregister, withRouting } from "./policy.ts";
import type { PollSelection } from "./protocol.ts";
import type { Logger } from "./redact.ts";
import { ReauthRequiredError, TransientError, type EventsSession, type ThreadReadResult } from "./session.ts";
import { nextRegistration, type HeldWorkstream, type OnMalformedHeld, type Store } from "./store.ts";
import { evaluateWorkstreamProof, maxOwnedRunId, parseRunOrdinalForThread, sameRunId } from "./workstream.ts";

/** What a settle check needs from the poll loop. The session changes on reconnect, so build one per use. */
export type SettleContext = {
  config: Config;
  store: Store;
  clock: Clock;
  log: Logger;
  signal?: AbortSignal;
  session: EventsSession;
  watch: PollSelection["watch"];
};

type ThreadKey = { environmentId: string; threadId: string; runId: string | null };

type ThreadFacts = Pick<ThreadReadView, "projectId" | "title" | "link">;

export function sameRegistration(left: ThreadKey, right: ThreadKey): boolean {
  return (
    left.environmentId === right.environmentId &&
    left.threadId === right.threadId &&
    left.runId === right.runId
  );
}

export function registrationKey(key: ThreadKey): string {
  return JSON.stringify([key.environmentId, key.threadId, key.runId]);
}

export function allowsSnapshotRead(whitelist: Whitelist, registration: Registration): boolean {
  const environmentAndThread = allows({ ...whitelist, runIds: [] }, registration, registration.runId);
  if (!environmentAndThread) return false;
  if (registration.runId === null) return true;
  return allows(whitelist, registration, registration.runId);
}

export function targetFor(config: Config, registration: Registration, projectId: string | null): string | null {
  return selectWebhookTargetName({
    registrationTarget: registration.webhookTarget,
    projectId: projectId ?? registration.projectId,
    environmentId: registration.environmentId,
    byProject: config.webhookTargetByProject,
    byEnvironment: config.webhookTargetByEnvironment,
  });
}

function reportMalformed(log: Logger): OnMalformedHeld {
  return (row) => log.log(`workstream malformed thread=${row.threadId} run=${row.triggerRunId} error=${row.error}`);
}

function heldFor(store: Store, key: ThreadKey, log: Logger): HeldWorkstream | undefined {
  return store.getHeldWorkstream(key.environmentId, key.threadId, key.runId, reportMalformed(log));
}

export function isHeld(store: Store, key: ThreadKey, log: Logger): boolean {
  return heldFor(store, key, log) !== undefined;
}

/** The stored row for this hold. Undefined once it ended, even if the thread was registered and held again. */
function liveHold(ctx: SettleContext, held: HeldWorkstream): HeldWorkstream | undefined {
  const live = heldFor(ctx.store, held, ctx.log);
  return live?.holdId === held.holdId ? live : undefined;
}

export function retireIfDone(
  store: Store,
  config: Config,
  registration: Registration,
  watch: PollSelection["watch"],
  log: Logger,
  retiredAt: string,
): void {
  if (!shouldAutoUnregister({ enabled: config.autoUnregister, registration, watch })) return;
  // Its final wake is still owed. Retiring now would drop the held row with it.
  if (isHeld(store, registration, log)) return;
  store.removeRegistration(registration.environmentId, registration.threadId, registration.runId);
  store.recordRetiredThread(
    registration.environmentId,
    registration.threadId,
    registration.settledRunId,
    retiredAt,
  );
  log.log(`auto-unregister thread=${registration.threadId}`);
}

function currentRegistration(store: Store, key: ThreadKey): Registration | undefined {
  return store.listRegistrations().find((row) => sameRegistration(row, key));
}

function withCovered(covered: readonly SettledWake[], wake: SettledWake): SettledWake[] {
  return covered.some((entry) => entry.dedupKey === wake.dedupKey) ? [...covered] : [...covered, wake];
}

/**
 * Persist a settled turn before asking T3 about it, so a crash at any later
 * point leaves a row that startup rechecks. An older replayed turn never
 * replaces a newer one that is already held.
 */
export function holdSettle(
  store: Store,
  registration: Registration,
  wake: SettledWake,
  now: string,
  log: Logger,
): HeldWorkstream {
  return store.transaction(() => {
    const { environmentId, threadId, runId } = registration;
    const existing = heldFor(store, registration, log);
    const triggerRunId = wake.body.runId;
    if (existing) {
      const heldOrdinal = parseRunOrdinalForThread(threadId, existing.triggerRunId);
      const ordinal = parseRunOrdinalForThread(threadId, triggerRunId);
      if (heldOrdinal !== null && ordinal !== null && ordinal < heldOrdinal) {
        const kept = { ...existing, coveredWakes: withCovered(existing.coveredWakes, wake) };
        store.upsertHeldWorkstream(kept);
        return kept;
      }
    }
    const replaced = existing && existing.triggerWake.dedupKey !== wake.dedupKey ? existing : undefined;
    const startsRound = existing
      ? replaced !== undefined
      : registration.settledRunId === null || !sameRunId(registration.settledRunId, triggerRunId);
    if (registration.prWatchEnded && startsRound) {
      // A new round starts here, not at delivery. A watch that ends while held then still counts.
      store.upsertRegistration({ ...registration, prWatchEnded: false });
    }
    const held: HeldWorkstream = {
      holdId: existing?.holdId ?? crypto.randomUUID(),
      environmentId,
      threadId,
      runId,
      triggerRunId,
      lastSeenRunId: maxOwnedRunId(threadId, existing?.lastSeenRunId ?? null, triggerRunId),
      triggerWake: wake,
      coveredWakes: replaced
        ? withCovered(replaced.coveredWakes, replaced.triggerWake)
        : (existing?.coveredWakes ?? []),
      heldSince: existing?.heldSince ?? now,
      lastCheckedAt: now,
      probeFailures: existing?.probeFailures ?? 0,
      lastReason: existing?.lastReason ?? null,
    };
    store.upsertHeldWorkstream(held);
    return held;
  });
}

function keepHeld(
  ctx: SettleContext,
  held: HeldWorkstream,
  reason: string,
  patch?: { lastSeenRunId?: string | null; probeFailures?: number },
): void {
  ctx.store.transaction(() => {
    // Unregistering removes the row. A check that was in flight must not bring it back or touch its successor.
    const live = liveHold(ctx, held);
    if (!live) return;
    ctx.store.upsertHeldWorkstream({
      ...live,
      lastSeenRunId: maxOwnedRunId(held.threadId, live.lastSeenRunId, patch?.lastSeenRunId ?? null),
      probeFailures: patch?.probeFailures ?? 0,
      lastCheckedAt: iso(ctx.clock),
      lastReason: reason,
    });
    if (reason !== held.lastReason) {
      ctx.log.log(`workstream held thread=${held.threadId} run=${held.triggerRunId} reason=${reason}`);
    }
  });
}

type Delivery = {
  wake: SettledWake;
  facts: ThreadFacts | undefined;
  latestRunId: string | null;
  /** A question from the same snapshot is still open, so the registration has to outlive this wake. */
  deferRetire: boolean;
  note: string;
};

/**
 * Queue the wake, advance the registration, and drop the held row in one
 * transaction. Returns true when a wake was queued.
 */
function deliver(ctx: SettleContext, held: HeldWorkstream, delivery: Delivery): boolean {
  const { store, config, log } = ctx;
  const { wake, facts, latestRunId } = delivery;
  const now = iso(ctx.clock);
  return store.transaction(() => {
    const live = liveHold(ctx, held);
    if (!live) return false;
    const registration = currentRegistration(store, held);
    store.clearHeldWorkstream(held.environmentId, held.threadId, held.runId);
    if (!registration) return false;
    log.log(delivery.note);
    const routed = withRouting(wake, registration);
    let accepted = false;
    // The answer can be a run that no event or snapshot check has seen, so the whitelist applies here too.
    // An empty run whitelist lets a registration for one run receive the run that answers its workstream.
    if (allows(config.whitelist, registration, routed.body.runId)) {
      accepted = store.acceptWake(routed, now, targetFor(config, registration, routed.body.projectId), true);
    } else {
      store.rememberWake(wake, now);
      log.log(`workstream filtered_by_whitelist thread=${held.threadId} run=${wake.body.runId}`);
    }
    // Remember every other turn this wake answers for, so a replay is not probed or sent again.
    for (const covered of [...live.coveredWakes, live.triggerWake]) {
      const eventId = covered.body.eventId === wake.body.eventId ? null : covered.body.eventId;
      store.rememberWake({ ...covered, body: { ...covered.body, eventId } }, now);
    }
    if (latestRunId !== null) {
      const dedupKey = settledDedupKey(held.threadId, latestRunId);
      store.rememberWake({ dedupKey, body: { ...wake.body, runId: latestRunId, eventId: null } }, now);
    }
    const next = nextRegistration(registration, wake, facts);
    const settled: Registration = {
      ...next,
      // Snapshots and auto-enroll compare this with the thread's latest run, which can be newer than the answer.
      settledRunId: latestRunId ?? next.settledRunId,
      prWatchEnded: registration.prWatchEnded,
      // Stored, so a later check does not retire the thread while that question is open either.
      lastKnownStatus: delivery.deferRetire ? "needs_input" : next.lastKnownStatus,
    };
    store.upsertRegistration(settled);
    retireIfDone(store, config, settled, ctx.watch, log, now);
    return accepted;
  });
}

type CheckOptions = { facts?: ThreadReadView; deferRetire?: boolean };

function deliverFallback(ctx: SettleContext, held: HeldWorkstream, reason: string, options: CheckOptions): boolean {
  return deliver(ctx, held, {
    wake: held.triggerWake,
    facts: options.facts,
    latestRunId: null,
    deferRetire: options.deferRetire === true,
    note: `workstream fallback thread=${held.threadId} run=${held.triggerRunId} reason=${reason}`,
  });
}

function noteProbeFailure(ctx: SettleContext, held: HeldWorkstream, reason: string, options: CheckOptions): boolean {
  const probeFailures = held.probeFailures + 1;
  if (probeFailures >= (ctx.config.workstreamMaxProbeFailures ?? DEFAULT_WORKSTREAM_MAX_PROBE_FAILURES)) {
    return deliverFallback(ctx, held, `${reason} (${probeFailures} failed checks)`, options);
  }
  keepHeld(ctx, held, reason, { probeFailures });
  return false;
}

function queueInputs(
  ctx: SettleContext,
  held: HeldWorkstream,
  requestIds: readonly string[],
  runId: string | null,
  view?: ThreadReadView,
): void {
  const { store, config } = ctx;
  const now = iso(ctx.clock);
  store.transaction(() => {
    if (!liveHold(ctx, held)) return;
    let registration = currentRegistration(store, held);
    if (!registration) return;
    for (const requestId of requestIds.length > 0 ? requestIds : [null]) {
      const pending = view?.pendingRequests.find((request) => request.requestId === requestId);
      if (pending && !requestIsForRegistration(registration, pending)) continue;
      const requestRunId = pending?.runId ?? runId;
      if (!allows(config.whitelist, registration, requestRunId)) {
        if (!held.lastReason?.endsWith("pending")) {
          ctx.log.log(`workstream input filtered_by_whitelist thread=${held.threadId} run=${requestRunId}`);
        }
        continue;
      }
      const wake = inputWake(registration, {
        source: "snapshot",
        eventId: null,
        occurredAt: now,
        projectId: view?.projectId ?? registration.projectId,
        runId: requestRunId,
        requestId,
        kind: pending?.kind ?? "user_input",
        requestTitle: pending?.title,
      });
      const routed = withRouting(wake, registration);
      if (!store.acceptWake(routed, now, targetFor(config, registration, routed.body.projectId))) continue;
      registration = nextRegistration(registration, wake, view);
      store.upsertRegistration(registration);
    }
  });
}

/** Read the thread while its delegated work runs, because a wait that timed out does not have to name a question. */
async function checkActiveThread(ctx: SettleContext, held: HeldWorkstream): Promise<void> {
  const read = await readHeldThread(ctx, held);
  if (ctx.signal?.aborted) return;
  keepActive(ctx, held, read?.available ? read.view : undefined);
}

/** Undefined when the read failed and a later one may succeed. */
async function readHeldThread(ctx: SettleContext, held: HeldWorkstream): Promise<ThreadReadResult | undefined> {
  try {
    return await ctx.session.readThread({ environmentId: held.environmentId, threadId: held.threadId });
  } catch (error) {
    if (ctx.signal?.aborted || !(error instanceof TransientError)) throw error;
    return undefined;
  }
}

/** The run a held registration follows. Undefined without a registration, null when the view does not list the run. */
function heldRun(ctx: SettleContext, held: HeldWorkstream, view: ThreadReadView) {
  const registration = currentRegistration(ctx.store, held);
  return registration ? (pickRun(registration, view) ?? null) : undefined;
}

/** The runs that ask for input in the view. A registration for one run leaves out the requests of other runs. */
function askingRuns(ctx: SettleContext, held: HeldWorkstream, view: ThreadReadView): Array<string | null> {
  const registration = currentRegistration(ctx.store, held);
  if (!registration) return [];
  return pendingInputWakesFromSnapshot(registration, view, "").map((wake) => wake.body.runId);
}

/** Whether the view shows a question that this registration may send. */
function hasSendableInput(ctx: SettleContext, held: HeldWorkstream, view: ThreadReadView): boolean {
  const registration = currentRegistration(ctx.store, held);
  if (!registration) return false;
  return askingRuns(ctx, held, view).some((runId) => allows(ctx.config.whitelist, registration, runId));
}

/** Every request a view names, each once. */
function namedRequestIds(view: ThreadReadView): string[] {
  return [...new Set([...view.pendingQuestionRequestIds, ...view.pendingRequests.map((request) => request.requestId)])];
}

/** The run a question belongs to when the view does not say. */
function askingRunId(held: HeldWorkstream, view: ThreadReadView): string {
  return view.activeRunId ?? view.latestRunId ?? held.triggerRunId;
}

/** Keep holding a thread whose work still runs, and send any question that the view shows. */
function keepActive(ctx: SettleContext, held: HeldWorkstream, view: ThreadReadView | undefined): void {
  const { threadId } = held;
  const latestRunId = view?.latestRunId ?? null;
  const owned = latestRunId !== null && parseRunOrdinalForThread(threadId, latestRunId) !== null;
  const patch = { lastSeenRunId: owned ? latestRunId : null };
  if (view && askingRuns(ctx, held, view).length > 0) {
    queueInputs(ctx, held, namedRequestIds(view), askingRunId(held, view), view);
    keepHeld(ctx, held, "blocking input pending", patch);
    return;
  }
  keepHeld(ctx, held, "delegated work still active", patch);
}

/**
 * Decide a check that `t3_thread_wait` could not answer. A thread that still
 * shows delegated work stays held for as long as it does. Otherwise a `final`
 * failure ends the hold at once, and any other one counts toward the limit. An
 * open question keeps the hold through a failure that is not final, and goes
 * out before the settle of a final one.
 */
async function concludeWithoutWait(
  ctx: SettleContext,
  held: HeldWorkstream,
  reason: string,
  options: CheckOptions,
  final: boolean,
): Promise<boolean> {
  const read: ThreadReadResult | undefined = options.facts
    ? { available: true, view: options.facts }
    : await readHeldThread(ctx, held);
  if (ctx.signal?.aborted) return false;
  if (read?.available && isWaitingForDelegatedWork(read.view, heldRun(ctx, held, read.view))) {
    keepActive(ctx, held, read.view);
    return false;
  }
  if (read?.available && hasSendableInput(ctx, held, read.view)) {
    const { view } = read;
    if (!final) {
      keepActive(ctx, held, view);
      return false;
    }
    // An unnamed question is left to its event, which has the id that keeps it to one wake.
    const requestIds = namedRequestIds(view);
    if (requestIds.length > 0) queueInputs(ctx, held, requestIds, askingRunId(held, view), view);
    return deliverFallback(ctx, held, reason, { facts: view, deferRetire: true });
  }
  // A read that failed cannot rule out delegated work, so it does not end the hold on its own.
  if (final && read) return deliverFallback(ctx, held, reason, options);
  return noteProbeFailure(ctx, held, reason, options);
}

/**
 * Ask T3 whether the held thread's whole workstream settled, and deliver,
 * keep holding, or fall back. Returns true when a settled wake was queued.
 */
export async function evaluateHeldSettle(
  ctx: SettleContext,
  held: HeldWorkstream,
  options: CheckOptions = {},
): Promise<boolean> {
  const { config, session } = ctx;
  const { environmentId, threadId } = held;
  const trigger = held.triggerWake;

  const waited = await session.waitThread({
    environmentId,
    threadId,
    runId: held.runId,
    timeoutMs: config.workstreamWaitTimeoutMs ?? DEFAULT_WORKSTREAM_WAIT_TIMEOUT_MS,
  });
  // Shutdown aborts the request. That is not evidence about the thread.
  if (ctx.signal?.aborted) return false;
  if (!waited.available) {
    const transient = waited.reason === "error" && waited.transient === true;
    return concludeWithoutWait(ctx, held, waited.message ?? waited.reason, options, !transient);
  }

  const wait = waited.view;
  if (wait.threadId !== null && wait.threadId !== threadId) {
    return concludeWithoutWait(ctx, held, "t3_thread_wait answered for a different thread", options, false);
  }
  if (wait.pendingQuestionRequestIds.length > 0) {
    // The wait never names a secret card, so one that is open beside the question shows only in a read.
    const read = await readHeldThread(ctx, held);
    if (ctx.signal?.aborted) return false;
    const view = read?.available ? read.view : undefined;
    const requestIds = [...new Set([...wait.pendingQuestionRequestIds, ...(view ? namedRequestIds(view) : [])])];
    queueInputs(ctx, held, requestIds, wait.runId ?? held.triggerRunId, view);
    if (held.lastReason !== "delegated question pending") {
      ctx.log.log(
        `workstream delegated_question thread=${threadId} requests=${wait.pendingQuestionRequestIds.join(",")}`,
      );
    }
    keepHeld(ctx, held, "delegated question pending");
    return false;
  }
  if (wait.timedOut === true) {
    await checkActiveThread(ctx, held);
    return false;
  }

  let read: ThreadReadResult;
  try {
    read = await session.readThread({ environmentId, threadId });
  } catch (error) {
    if (error instanceof ReauthRequiredError || ctx.signal?.aborted) throw error;
    if (error instanceof TransientError) return noteProbeFailure(ctx, held, error.message, options);
    throw error;
  }
  if (ctx.signal?.aborted) return false;
  if (!read.available) return deliverFallback(ctx, held, "t3_thread_read is unavailable", options);

  const view = read.view;
  const lastKnownRunId = maxOwnedRunId(threadId, held.triggerRunId, held.lastSeenRunId);
  const verdict = evaluateWorkstreamProof({
    threadId,
    wait,
    read: view,
    seenBeforeRunId: lastKnownRunId,
    minRequiredRunId: lastKnownRunId,
    fallbackOutcome: trigger.body.outcome,
  });
  switch (verdict.kind) {
    case "proven": {
      const registration = currentRegistration(ctx.store, held);
      const wake: SettledWake = {
        dedupKey: settledDedupKey(threadId, verdict.resultRunId),
        body: {
          ...trigger.body,
          projectId: view.projectId ?? trigger.body.projectId,
          runId: verdict.resultRunId,
          outcome: verdict.outcome,
          occurredAt: verdict.occurredAt ?? trigger.body.occurredAt,
          eventId: sameRunId(verdict.resultRunId, trigger.body.runId) ? trigger.body.eventId : null,
          notice:
            trigger.body.notice.class === "coding_round_finished"
              ? trigger.body.notice
              : classifyTurn({
                  explicitUrls: view.link ? [view.link] : [],
                  registrationLink: registration?.link ?? null,
                }),
        },
      };
      return deliver(ctx, held, {
        wake,
        facts: view,
        latestRunId: view.latestRunId,
        deferRetire: options.deferRetire === true,
        note: `workstream settled thread=${threadId} run=${verdict.resultRunId} outcome=${verdict.outcome}`,
      });
    }
    case "pending_input":
      queueInputs(ctx, held, verdict.requestIds, view.activeRunId ?? view.latestRunId ?? held.triggerRunId, view);
      keepHeld(ctx, held, verdict.reason, { lastSeenRunId: view.latestRunId });
      return false;
    case "hold":
      keepHeld(ctx, held, verdict.reason, { lastSeenRunId: view.latestRunId });
      return false;
    case "fallback":
      return deliverFallback(ctx, held, verdict.reason, options);
    case "rejected":
      return noteProbeFailure(ctx, held, verdict.reason, options);
    default: {
      const unreachable: never = verdict;
      return unreachable;
    }
  }
}

/** Recheck held threads. Returns how many were checked, so the caller knows whether to publish and drain. */
export async function recheckHeldWorkstreams(
  ctx: SettleContext,
  options: {
    trigger: "startup" | "periodic" | "child_activity";
    forceAll: boolean;
    threadIds?: ReadonlySet<string>;
    checked?: Set<string>;
  },
): Promise<number> {
  const { config, store } = ctx;
  const intervalMs = config.workstreamRecheckIntervalMs ?? DEFAULT_WORKSTREAM_RECHECK_INTERVAL_MS;
  let count = 0;
  for (const held of store.listHeldWorkstreams(reportMalformed(ctx.log))) {
    if (ctx.signal?.aborted) return count;
    if (options.threadIds && !options.threadIds.has(held.threadId)) continue;
    const key = registrationKey(held);
    if (!options.forceAll) {
      if (options.checked?.has(key)) continue;
      if (intervalMs > 0 && ctx.clock.now() - Date.parse(held.lastCheckedAt) < intervalMs) continue;
    }
    const registration = currentRegistration(store, held);
    if (!registration) {
      store.clearHeldWorkstream(held.environmentId, held.threadId, held.runId);
      continue;
    }
    if (!allowsSnapshotRead(config.whitelist, registration)) continue;
    count += 1;
    options.checked?.add(key);
    await evaluateHeldSettle(ctx, held);
  }
  if (count > 0 && options.trigger !== "periodic") {
    ctx.log.log(`workstream recheck trigger=${options.trigger} threads=${count}`);
  }
  return count;
}
