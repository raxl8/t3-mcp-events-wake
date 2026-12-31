import { iso, type Clock } from "./clock.ts";
import {
  DEFAULT_WORKSTREAM_MAX_PROBE_FAILURES,
  DEFAULT_WORKSTREAM_RECHECK_INTERVAL_MS,
  DEFAULT_WORKSTREAM_WAIT_TIMEOUT_MS,
  type Config,
} from "./config.ts";
import {
  allows,
  errorForRun,
  failedRunWakesFromSnapshot,
  inputWake,
  isWaitingForDelegatedWork,
  pendingInputWakesFromSnapshot,
  pickRun,
  requestIsForRegistration,
  runScopedView,
  runsMissingErrors,
  settledDedupKey,
  withErrorsFrom,
  type Outcome,
  type Registration,
  type SettledWake,
  type ThreadReadView,
  type Whitelist,
} from "./domain.ts";
import { classifyTurn } from "./notice.ts";
import { selectWebhookTargetName, shouldAutoUnregister, withFreshLabels, withRouting } from "./policy.ts";
import type { PollSelection } from "./protocol.ts";
import type { Logger } from "./redact.ts";
import { ReauthRequiredError, TransientError, type EventsSession, type ThreadReadResult } from "./session.ts";
import { nextRegistration, type HeldWorkstream, type OnMalformedHeld, type Store } from "./store.ts";
import { isStaleSnapshotSettle, markNeedsAlexian } from "./wake-policy.ts";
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
  facts: ThreadReadView | undefined;
  latestRunId: string | null;
  /** A question from the same snapshot is still open, so the registration has to outlive this wake. */
  deferRetire: boolean;
  /** The thread already moved on to a later run, so its registration stays active. */
  newerRun?: boolean;
  /** Delegated work is still open and can start another run, so this wake does not retire the thread. */
  workOpen?: boolean;
  note: string;
};

/** Queue a failed run that is not the turn a check decided. The registration is left to that turn. */
function queueFailure(
  ctx: SettleContext,
  registration: Registration,
  wake: SettledWake,
  facts: ThreadReadView | undefined,
): boolean {
  const { store, config } = ctx;
  const { runId } = wake.body;
  if (store.hasInboxDedupKey(wake.dedupKey) || !allows(config.whitelist, registration, runId)) return false;
  const error = (facts && errorForRun(facts, runId)) ?? wake.body.error;
  const projectId = facts?.projectId ?? wake.body.projectId;
  const failed: SettledWake = { ...wake, body: { ...wake.body, projectId, ...(error ? { error } : {}) } };
  if (facts) markNeedsAlexian(failed, runScopedView(facts, runId));
  const routed = withRouting(failed, facts ? withFreshLabels(registration, facts) : registration);
  return store.acceptWake(routed, iso(ctx.clock), targetFor(config, registration, routed.body.projectId), true);
}

/** The failed runs among the turns that another wake answers for, oldest first. Each one still gets its own wake. */
function coveredFailures(held: HeldWorkstream, wake: SettledWake): SettledWake[] {
  const ordinalOf = (entry: SettledWake) => parseRunOrdinalForThread(held.threadId, entry.body.runId) ?? 0;
  return [...held.coveredWakes, held.triggerWake]
    .filter((entry) => entry.body.outcome === "failed" && entry.dedupKey !== wake.dedupKey)
    .sort((left, right) => ordinalOf(left) - ordinalOf(right));
}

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
    const routed = withRouting(wake, facts ? withFreshLabels(registration, facts) : registration);
    let accepted = false;
    for (const failed of coveredFailures(live, wake)) {
      if (queueFailure(ctx, registration, failed, facts)) accepted = true;
    }
    // The answer can be a run that no event or snapshot check has seen, so the whitelist applies here too.
    // An empty run whitelist lets a registration for one run receive the run that answers its workstream.
    if (allows(config.whitelist, registration, routed.body.runId)) {
      const target = targetFor(config, registration, routed.body.projectId);
      if (store.acceptWake(routed, now, target, true)) accepted = true;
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
    const status = delivery.newerRun ? "running" : next.lastKnownStatus;
    const settled: Registration = {
      ...next,
      // Snapshots and auto-enroll compare this with the thread's latest run, which can be newer than the answer.
      settledRunId: latestRunId ?? next.settledRunId,
      prWatchEnded: registration.prWatchEnded,
      // Stored, so a later check does not retire the thread while that question is open either.
      lastKnownStatus: delivery.deferRetire ? "needs_input" : status,
    };
    store.upsertRegistration(settled);
    if (!delivery.workOpen) retireIfDone(store, config, settled, ctx.watch, log, now);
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

/**
 * Read the thread while its delegated work runs, because a wait that timed out
 * does not have to name a question or a later run that failed. Returns true
 * when a failed wake was queued.
 */
async function checkActiveThread(ctx: SettleContext, held: HeldWorkstream, options: CheckOptions): Promise<boolean> {
  const read = await readHeldThread(ctx, held);
  const view = read?.available ? await withFailureReasons(ctx, held, read.view) : undefined;
  if (ctx.signal?.aborted) return false;
  const failed = view && unannouncedFailures(ctx, held, view)[0];
  if (failed) return deliverFailure(ctx, held, failed, view, options);
  keepActive(ctx, held, view);
  return false;
}

/** Undefined when the read failed and a later one may succeed. */
async function readHeldThread(
  ctx: Pick<SettleContext, "session" | "signal">,
  key: ThreadKey,
  errorRunIds?: readonly string[],
): Promise<ThreadReadResult | undefined> {
  const { environmentId, threadId } = key;
  try {
    return await ctx.session.readThread({ environmentId, threadId, ...(errorRunIds ? { errorRunIds } : {}) });
  } catch (error) {
    if (ctx.signal?.aborted || !(error instanceof TransientError)) throw error;
    return undefined;
  }
}

/**
 * Add the reasons of failed runs that are on older pages than the view. A
 * thread that fits on one page is not read again, and a read that fails
 * leaves the view as it was.
 */
export async function withOlderErrors(
  ctx: Pick<SettleContext, "session" | "signal">,
  key: ThreadKey,
  view: ThreadReadView,
  runIds: readonly string[],
): Promise<ThreadReadView> {
  const missing = runsMissingErrors(view, runIds);
  if (missing.length === 0 || ctx.signal?.aborted) return view;
  const read = await readHeldThread(ctx, key, missing);
  return read?.available ? withErrorsFrom(view, read.view) : view;
}

/** The view with the reason of every failed run in it that still needs a wake. */
function withFailureReasons(ctx: SettleContext, held: HeldWorkstream, view: ThreadReadView): Promise<ThreadReadView> {
  return withOlderErrors(ctx, held, view, runIdsOf(unannouncedFailures(ctx, held, view)));
}

function runIdsOf(wakes: readonly SettledWake[]): string[] {
  return wakes.map((wake) => wake.body.runId);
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

/** The wake for the run that answers a held turn. It keeps the event id of the held turn when both are one run. */
function answerWake(
  ctx: SettleContext,
  held: HeldWorkstream,
  view: ThreadReadView,
  answer: { runId: string; outcome: Outcome; occurredAt: string | null },
): SettledWake {
  const { body } = held.triggerWake;
  const isTrigger = sameRunId(answer.runId, body.runId);
  const error =
    answer.outcome === "failed" ? (errorForRun(view, answer.runId) ?? (isTrigger ? body.error : undefined)) : undefined;
  return {
    dedupKey: settledDedupKey(held.threadId, answer.runId),
    body: {
      ...body,
      projectId: view.projectId ?? body.projectId,
      runId: answer.runId,
      outcome: answer.outcome,
      occurredAt: answer.occurredAt ?? body.occurredAt,
      eventId: isTrigger ? body.eventId : null,
      ...(error ? { error } : {}),
      notice:
        body.notice.class === "coding_round_finished"
          ? body.notice
          : classifyTurn({
              explicitUrls: view.link ? [view.link] : [],
              registrationLink: currentRegistration(ctx.store, held)?.link ?? null,
            }),
    },
  };
}

/** The failed runs that the view shows and no wake reported yet. A run before the held one can mean that the read lags. */
function unannouncedFailures(ctx: SettleContext, held: HeldWorkstream, view: ThreadReadView): SettledWake[] {
  const registration = currentRegistration(ctx.store, held);
  if (!registration) return [];
  return failedRunWakesFromSnapshot(registration, view, iso(ctx.clock)).filter(
    ({ dedupKey, body }) =>
      allows(ctx.config.whitelist, registration, body.runId) &&
      !ctx.store.hasInboxDedupKey(dedupKey) &&
      !isNewerRun(held.threadId, held.triggerRunId, body.runId) &&
      !isStaleSnapshotSettle(ctx.config, body, ctx.clock.now()),
  );
}

/** An unannounced failure of a later run than the held one. A read that contradicts the held turn itself is no proof. */
function laterFailure(ctx: SettleContext, held: HeldWorkstream, view: ThreadReadView): SettledWake | undefined {
  return unannouncedFailures(ctx, held, view).find((failed) => !sameRunId(failed.body.runId, held.triggerRunId));
}

/** Whether `runId` is a later run of the thread than `than`. False when the thread does not own both. */
function isNewerRun(threadId: string, runId: string, than: string): boolean {
  const ordinal = parseRunOrdinalForThread(threadId, runId);
  const other = parseRunOrdinalForThread(threadId, than);
  return ordinal !== null && other !== null && ordinal > other;
}

export function hasNewerRun(threadId: string, view: ThreadReadView, runId: string): boolean {
  if (view.activeRunId !== null && !sameRunId(view.activeRunId, runId)) return true;
  return view.latestRunId !== null && isNewerRun(threadId, view.latestRunId, runId);
}

/**
 * Send a failed run's wake at once, whatever delegated work or later run the
 * view shows. An open question goes out first and keeps the thread registered.
 */
function deliverFailure(
  ctx: SettleContext,
  held: HeldWorkstream,
  wake: SettledWake,
  view: ThreadReadView,
  options: CheckOptions,
): boolean {
  const { runId } = wake.body;
  const asks = hasSendableInput(ctx, held, view);
  const requestIds = asks ? namedRequestIds(view) : [];
  // An unnamed question is left to its event, which has the id that keeps it to one wake.
  if (requestIds.length > 0) queueInputs(ctx, held, requestIds, askingRunId(held, view), view);
  markNeedsAlexian(wake, runScopedView(view, runId));
  // This wake also answers for the held turn, so it keeps that turn's flag.
  if (held.triggerWake.body.needsAlexian) wake.body.needsAlexian = true;
  // A registration for one run is done when that run is, whatever else the thread does.
  const followsThread = held.runId === null;
  return deliver(ctx, held, {
    wake,
    facts: view,
    // A later run is not settled by this one, so it is not recorded here.
    latestRunId: null,
    deferRetire: asks || options.deferRetire === true,
    newerRun: followsThread && hasNewerRun(held.threadId, view, runId),
    workOpen: followsThread && isWaitingForDelegatedWork(view),
    note: `workstream failed thread=${held.threadId} run=${runId}`,
  });
}

/**
 * Send a held turn's settle now instead of waiting for its delegated work.
 * The hold stays, so the thread stays registered and its delegated work is
 * still followed. The inbox keeps the later workstream wake of the same run
 * from sending it twice. Threads routed to the Side webhook keep the old rule.
 */
export function announceHeldSettle(ctx: SettleContext, held: HeldWorkstream): boolean {
  const { store, config, log } = ctx;
  return store.transaction(() => {
    const live = liveHold(ctx, held);
    if (!live) return false;
    const registration = currentRegistration(store, held);
    if (!registration) return false;
    let announced = false;
    // Only the held turn itself. Turns it replaced before this rule are history, and
    // a burst of them at startup would wake the receiver for old news. An older turn
    // that arrives while held is announced by its own event.
    for (const wake of [live.triggerWake]) {
      if (wake.body.outcome === "failed") continue;
      if (store.hasInboxDedupKey(wake.dedupKey)) continue;
      if (!allows(config.whitelist, registration, wake.body.runId)) continue;
      const target = targetFor(config, registration, wake.body.projectId);
      if (target === "side") continue;
      const routed = withRouting(wake, registration);
      if (!store.acceptWake(routed, iso(ctx.clock), target, true)) continue;
      log.log("workstream announced thread=" + held.threadId + " run=" + wake.body.runId + " while held");
      announced = true;
    }
    return announced;
  });
}

/** Send an older turn that arrived while a later turn is held. The hold itself stays as it is. */
export function announceOlderSettle(ctx: SettleContext, held: HeldWorkstream, wake: SettledWake): boolean {
  const { store, config, log } = ctx;
  return store.transaction(() => {
    if (!liveHold(ctx, held)) return false;
    const registration = currentRegistration(store, held);
    if (!registration) return false;
    if (store.hasInboxDedupKey(wake.dedupKey)) return false;
    if (!allows(config.whitelist, registration, wake.body.runId)) return false;
    const target = targetFor(config, registration, wake.body.projectId);
    if (target === "side") return false;
    const routed = withRouting(wake, registration);
    if (!store.acceptWake(routed, iso(ctx.clock), target, true)) return false;
    log.log("workstream announced thread=" + held.threadId + " run=" + wake.body.runId + " behind a later held run");
    return true;
  });
}

/** Whether a later run than this one is held for the registration. */
export function isBehindHold(ctx: SettleContext, registration: Registration, wake: SettledWake): boolean {
  const held = heldFor(ctx.store, registration, ctx.log);
  return held !== undefined && isNewerRun(held.threadId, held.triggerRunId, wake.body.runId);
}

/** Send a failed run whose event came after a later run was held. That hold and the recorded settle stay as they are. */
export async function deliverLateFailure(
  ctx: SettleContext,
  matched: Registration,
  wake: SettledWake,
): Promise<boolean> {
  const read = await readHeldThread(ctx, matched, [wake.body.runId]);
  if (ctx.signal?.aborted) return false;
  return ctx.store.transaction(() => {
    const registration = currentRegistration(ctx.store, matched);
    if (!registration) return false;
    ctx.log.log(`workstream failed thread=${matched.threadId} run=${wake.body.runId} behind a later held run`);
    return queueFailure(ctx, registration, wake, read?.available ? read.view : undefined);
  });
}

/** Send the failed runs that a held later turn replaced, so that they do not wait for its delegated work. */
async function sendCoveredFailures(ctx: SettleContext, held: HeldWorkstream): Promise<void> {
  const owed = coveredFailures(held, held.triggerWake).filter((wake) => !ctx.store.hasInboxDedupKey(wake.dedupKey));
  if (owed.length === 0) return;
  const read = await readHeldThread(ctx, held, runIdsOf(owed));
  // Without a read the reason is still missing. The next check tries again, and the end of the hold sends them anyway.
  if (!read || ctx.signal?.aborted) return;
  ctx.store.transaction(() => {
    const registration = liveHold(ctx, held) && currentRegistration(ctx.store, held);
    if (!registration) return;
    for (const wake of owed) queueFailure(ctx, registration, wake, read.available ? read.view : undefined);
  });
}

/** Deliver a held turn that failed. Only the reason and the current title are read, so nothing waits for delegated work. */
async function concludeFailedTurn(ctx: SettleContext, held: HeldWorkstream, options: CheckOptions): Promise<boolean> {
  const { environmentId, threadId } = held;
  const errorRunIds = runIdsOf([held.triggerWake, ...coveredFailures(held, held.triggerWake)]);
  let read: ThreadReadResult;
  try {
    read = options.facts
      ? { available: true, view: await withOlderErrors(ctx, held, options.facts, errorRunIds) }
      : await ctx.session.readThread({ environmentId, threadId, errorRunIds });
  } catch (error) {
    if (ctx.signal?.aborted || !(error instanceof TransientError)) throw error;
    return noteProbeFailure(ctx, held, error.message, options);
  }
  if (ctx.signal?.aborted) return false;
  if (!read.available) return deliverFallback(ctx, held, "t3_thread_read is unavailable", options);
  const { view } = read;
  const { runId } = held.triggerWake.body;
  const occurredAt = view.recentRuns.find((run) => sameRunId(run.runId, runId))?.completedAt ?? null;
  return deliverFailure(ctx, held, answerWake(ctx, held, view, { runId, outcome: "failed", occurredAt }), view, options);
}

/**
 * Decide a check that `t3_thread_wait` could not answer. A later run that failed
 * is sent at once. A thread that still shows delegated work stays held for as
 * long as it does. Otherwise a `final` failure ends the hold at once, and any
 * other one counts toward the limit. An open question keeps the hold through a
 * failure that is not final, and goes out before the settle of a final one.
 */
async function concludeWithoutWait(
  ctx: SettleContext,
  held: HeldWorkstream,
  reason: string,
  options: CheckOptions,
  final: boolean,
): Promise<boolean> {
  let read: ThreadReadResult | undefined = options.facts
    ? { available: true, view: options.facts }
    : await readHeldThread(ctx, held);
  if (read?.available) read = { available: true, view: await withFailureReasons(ctx, held, read.view) };
  if (ctx.signal?.aborted) return false;
  const failed = read?.available ? unannouncedFailures(ctx, held, read.view)[0] : undefined;
  if (read?.available && failed) return deliverFailure(ctx, held, failed, read.view, options);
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
 * keep holding, or fall back. A turn that failed is delivered without asking.
 * Returns true when a settled wake was queued.
 */
export async function evaluateHeldSettle(
  ctx: SettleContext,
  held: HeldWorkstream,
  options: CheckOptions = {},
): Promise<boolean> {
  const { config, session } = ctx;
  const { environmentId, threadId } = held;
  const trigger = held.triggerWake;
  if (trigger.body.outcome === "failed") return concludeFailedTurn(ctx, held, options);
  await sendCoveredFailures(ctx, held);
  if (ctx.signal?.aborted) return false;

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
    const view = read?.available ? await withFailureReasons(ctx, held, read.view) : undefined;
    if (ctx.signal?.aborted) return false;
    const requestIds = [...new Set([...wait.pendingQuestionRequestIds, ...(view ? namedRequestIds(view) : [])])];
    queueInputs(ctx, held, requestIds, wait.runId ?? held.triggerRunId, view);
    if (held.lastReason !== "delegated question pending") {
      ctx.log.log(
        `workstream delegated_question thread=${threadId} requests=${wait.pendingQuestionRequestIds.join(",")}`,
      );
    }
    const failed = view && laterFailure(ctx, held, view);
    if (failed) return deliverFailure(ctx, held, failed, view, { ...options, deferRetire: true });
    keepHeld(ctx, held, "delegated question pending");
    return false;
  }
  if (wait.timedOut === true) {
    return checkActiveThread(ctx, held, options);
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

  const view = await withFailureReasons(ctx, held, read.view);
  if (ctx.signal?.aborted) return false;
  const lastKnownRunId = maxOwnedRunId(threadId, held.triggerRunId, held.lastSeenRunId);
  const verdict = evaluateWorkstreamProof({
    threadId,
    wait,
    read: view,
    seenBeforeRunId: lastKnownRunId,
    minRequiredRunId: lastKnownRunId,
    fallbackOutcome: trigger.body.outcome,
  });
  const failed = laterFailure(ctx, held, view);
  if (failed && !(verdict.kind === "proven" && sameRunId(verdict.resultRunId, failed.body.runId))) {
    return deliverFailure(ctx, held, failed, view, options);
  }
  switch (verdict.kind) {
    case "proven": {
      const { resultRunId, outcome, occurredAt } = verdict;
      const wake = answerWake(ctx, held, view, { runId: resultRunId, outcome, occurredAt });
      if (outcome === "failed") return deliverFailure(ctx, held, wake, view, options);
      return deliver(ctx, held, {
        wake,
        facts: view,
        latestRunId: view.latestRunId,
        deferRetire: options.deferRetire === true,
        note: `workstream settled thread=${threadId} run=${resultRunId} outcome=${outcome}`,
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
  let announced = false;
  for (const held of store.listHeldWorkstreams(reportMalformed(ctx.log))) {
    if (ctx.signal?.aborted) return count;
    if (options.threadIds && !options.threadIds.has(held.threadId)) continue;
    const key = registrationKey(held);
    // A hold that began before this rule, or whose turn was replaced while held, still owes its settle.
    if (announceHeldSettle(ctx, held)) announced = true;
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
  if (announced) count = Math.max(count, 1);
  if (count > 0 && options.trigger !== "periodic") {
    ctx.log.log(`workstream recheck trigger=${options.trigger} threads=${count}`);
  }
  return count;
}
