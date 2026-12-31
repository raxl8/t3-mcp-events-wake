import { noteAuth } from "./auth-state.ts";
import { postChannelWake } from "./channels.ts";
import { iso, type Clock } from "./clock.ts";
import {
  DEFAULT_ACTIVE_THREAD_CHECK_INTERVAL_MS,
  DEFAULT_CIRCUIT_FAILURE_THRESHOLD,
  DEFAULT_DRAIN_BUDGET_MS,
  DEFAULT_IDLE_THREAD_CHECK_INTERVAL_MS,
  DEFAULT_MAX_FAILURES_PER_HOUR,
  DEFAULT_POLL_MAX_INTERVAL_MS,
  DEFAULT_WORKSTREAM_RECHECK_INTERVAL_MS,
  defaultChannelConfig,
  resolveWebhookDelivery,
  type Config,
} from "./config.ts";
import {
  allows,
  failedRunWakesFromSnapshot,
  hasDeferredTerminalSettle,
  hasDeferredWaitingRun,
  hasPendingInput,
  ingestEvent,
  isChildThread,
  isSettledWake,
  isWaitingForDelegatedWork,
  pendingInputWakesFromSnapshot,
  pickRun,
  runScopedView,
  settledWakeFromSnapshot,
  wakesFromSnapshot,
  type PollEventType,
  type Registration,
  type SettledWake,
  type ThreadReadView,
  type Wake,
} from "./domain.ts";
import {
  enrollmentConfigured,
  enrollmentMatches,
  enrollmentVisible,
  withFreshLabels,
  withRouting,
} from "./policy.ts";
import type { PollArguments, PollSelection } from "./protocol.ts";
import { writeRegistry } from "./registry.ts";
import type { Logger } from "./redact.ts";
import { sameRunId } from "./run-id.ts";
import {
  ReauthRequiredError,
  StaleCursorError,
  TransientError,
  type EventsSession,
  type ThreadListResult,
  type ThreadReadResult,
} from "./session.ts";
import {
  allowsSnapshotRead,
  deliverLateFailure,
  evaluateHeldSettle,
  hasNewerRun,
  announceHeldSettle,
  announceOlderSettle,
  holdSettle,
  isBehindHold,
  isHeld,
  recheckHeldWorkstreams,
  registrationKey,
  retireIfDone,
  sameRegistration,
  targetFor,
  withOlderErrors,
  type SettleContext,
} from "./settle.ts";
import {
  emptyRegistration,
  historyCutoff,
  nextRegistration,
  runningRegistration,
  SEND_WINDOW_MS,
  type HeldWorkstream,
  type Store,
} from "./store.ts";
import { isFilteredWatch, isStaleSnapshotSettle, logFiltered, markNeedsAlexian } from "./wake-policy.ts";
import { outboxDelayMs, postWake, type FetchLike, type PostWakeResult } from "./webhook.ts";

type LoopInput = {
  config: Config;
  session: EventsSession;
  store: Store;
  clock: Clock;
  log: Logger;
  fetchImpl: FetchLike;
  signal?: AbortSignal;
  reconnect?: () => Promise<EventsSession>;
};

const HOUR_MS = SEND_WINDOW_MS;
const MAX_TRANSIENT_ATTEMPTS = 5;
const MAX_HAS_MORE = 20;
const COOL_MAX_ENTRIES = 4_096;
const RECONNECT_MAX_DELAY_MS = 30_000;
const PRUNE_INTERVAL_MS = 3_600_000;
const OUTBOX_LEASE_MS = 300_000;
const DRAIN_CLAIM_BATCH = 20;
const CIRCUIT_BASE_MS = 5_000;
const CIRCUIT_CAP_MS = 15 * 60_000;

type TargetBreaker = {
  consecutive: number;
  openUntil: number;
  trips: number;
};

type Deferral = { reason: string; until: number };

type DeliveryGuard = {
  deferReason(target: string, now: number): Deferral | undefined;
  noteRetryableFailure(target: string, now: number): void;
  noteAccepted(target: string): void;
};

function createDeliveryGuard(config: Config): DeliveryGuard {
  const threshold = config.circuitFailureThreshold ?? DEFAULT_CIRCUIT_FAILURE_THRESHOLD;
  const failureCap = config.maxFailuresPerHour ?? DEFAULT_MAX_FAILURES_PER_HOUR;
  const breakers = new Map<string, TargetBreaker>();
  const failures: number[] = [];
  const breakerFor = (target: string): TargetBreaker => {
    const existing = breakers.get(target);
    if (existing) return existing;
    const created = { consecutive: 0, openUntil: 0, trips: 0 };
    breakers.set(target, created);
    return created;
  };
  const pruneFailures = (now: number) => {
    while (failures.length > 0 && failures[0] !== undefined && now - failures[0] >= HOUR_MS) failures.shift();
  };
  return {
    deferReason(target, now) {
      const breaker = breakerFor(target);
      if (breaker.openUntil > now) return { reason: "circuit open", until: breaker.openUntil };
      pruneFailures(now);
      if (failures.length >= failureCap && breaker.consecutive > 0) {
        return { reason: "failure budget", until: now + CIRCUIT_BASE_MS };
      }
      return undefined;
    },
    noteRetryableFailure(target, now) {
      const breaker = breakerFor(target);
      breaker.consecutive += 1;
      failures.push(now);
      if (failures.length > failureCap * 4) failures.splice(0, failures.length - failureCap);
      if (breaker.consecutive >= threshold) {
        breaker.trips += 1;
        const delay = Math.min(CIRCUIT_CAP_MS, CIRCUIT_BASE_MS * 2 ** (breaker.trips - 1));
        breaker.openUntil = now + delay;
        breaker.consecutive = 0;
      }
    },
    noteAccepted(target) {
      const breaker = breakerFor(target);
      breaker.consecutive = 0;
      breaker.trips = 0;
      breaker.openUntil = 0;
    },
  };
}

type CycleState = {
  lastAutoEnrollAt?: number;
  lastPruneAt?: number;
  /** When each registration was last read, by registration key. */
  lastActiveCheckAt: Map<string, number>;
};

export type WakeCooldown = {
  has(key: string, now: number): boolean;
  add(key: string, now: number): void;
};

export function createWakeCooldown(ttlMs = HOUR_MS, maxEntries = COOL_MAX_ENTRIES): WakeCooldown {
  const entries = new Map<string, number>();
  return {
    has(key, now) {
      const until = entries.get(key);
      if (until === undefined) return false;
      if (until <= now) {
        entries.delete(key);
        return false;
      }
      return true;
    },
    add(key, now) {
      for (const [existing, until] of entries) {
        if (until <= now) entries.delete(existing);
      }
      if (entries.has(key)) entries.delete(key);
      entries.set(key, now + ttlMs);
      while (entries.size > maxEntries) {
        const oldest = entries.keys().next().value;
        if (oldest === undefined) break;
        entries.delete(oldest);
      }
    },
  };
}

export function pollArguments(config: Config, registrations: readonly Registration[]): PollArguments {
  const threadIds = [...new Set(registrations.map((registration) => registration.threadId))];
  const everyProject =
    registrations.length > 0 && registrations.every((registration) => registration.projectId !== null);
  const projectIds = everyProject
    ? [
        ...new Set(
          registrations
            .map((registration) => registration.projectId)
            .filter((projectId): projectId is string => projectId !== null),
        ),
      ]
    : undefined;
  return {
    threadIds,
    ...(projectIds && projectIds.length > 0 ? { projectIds } : {}),
    workflowRunIds: config.workflowRunIds,
    includeSubagentChildren: config.includeSubagentChildren ? true : undefined,
  };
}

/**
 * T3 drops a child's events when `threadIds` is set and does not name the
 * child. While a thread is held, ask for every child question and let
 * `ingestEvent` keep the ones whose parent is registered.
 */
export function pollArgumentsFor(
  eventType: PollEventType,
  config: Config,
  registrations: readonly Registration[],
  hasHeld: boolean,
): PollArguments {
  const base = pollArguments(config, registrations);
  if (!hasHeld || eventType !== "thread.needs_input") return base;
  const { threadIds: _threadIds, ...rest } = base;
  return { ...rest, includeSubagentChildren: true };
}

function waitFor(pageMs: number | null, config: Config, hasMore: boolean): number {
  if (hasMore) {
    if (pageMs !== null && pageMs > 0 && pageMs <= 250) {
      return Math.max(pageMs, Math.min(config.pollMinIntervalMs, pageMs));
    }
    return 0;
  }
  const advised = pageMs ?? config.pollIntervalMs;
  const waitMs = Math.max(advised, config.pollMinIntervalMs);
  const maxMs = config.pollMaxIntervalMs ?? DEFAULT_POLL_MAX_INTERVAL_MS;
  return maxMs > 0 ? Math.min(waitMs, Math.max(maxMs, config.pollMinIntervalMs)) : waitMs;
}

/** While a thread is held, wake up in time to recheck it even if the server advises a long pause. */
function capForHeld(waitMs: number, config: Config, store: Store): number {
  if (!store.hasHeldWorkstreams()) return waitMs;
  const intervalMs = config.workstreamRecheckIntervalMs ?? DEFAULT_WORKSTREAM_RECHECK_INTERVAL_MS;
  return Math.min(waitMs, Math.max(intervalMs > 0 ? intervalMs : config.pollIntervalMs, config.pollMinIntervalMs));
}

function activeCheckInterval(config: Config): number {
  return config.activeThreadCheckIntervalMs ?? DEFAULT_ACTIVE_THREAD_CHECK_INTERVAL_MS;
}

function isActive(row: Registration): boolean {
  return row.lastKnownStatus === "running" || row.lastKnownStatus === "needs_input";
}

/** An ended thread that no auto-enroll listing returns to `running` when its next turn starts. */
function isUnwatchedIdle(config: Config, row: Registration): boolean {
  return row.lastKnownStatus === "turn_ended" && row.runId === null && !enrollmentConfigured(config.enrollment);
}

function checkIntervalFor(config: Config, row: Registration): number {
  const intervalMs = activeCheckInterval(config);
  return isActive(row) || intervalMs === 0 ? intervalMs : DEFAULT_IDLE_THREAD_CHECK_INTERVAL_MS;
}

/**
 * Threads that can open a request no event announces. A held thread is left
 * out, because its own recheck reads it.
 */
function readableRegistrations({ config, store, log }: LoopInput): Registration[] {
  return store
    .listRegistrations()
    .filter(
      (row) =>
        row.snapshotted &&
        (isActive(row) || isUnwatchedIdle(config, row)) &&
        (config.includeSubagentChildren || !isChildThread(row)) &&
        allowsSnapshotRead(config.whitelist, row) &&
        !isHeld(store, row, log),
    );
}

/** While a thread is active, wake up in time to read it even if the server advises a long pause. */
function capForActive(waitMs: number, input: LoopInput): number {
  const intervalMs = activeCheckInterval(input.config);
  if (intervalMs <= 0 || !readableRegistrations(input).some(isActive)) return waitMs;
  return Math.min(waitMs, Math.max(intervalMs, input.config.pollMinIntervalMs));
}

function noteReady(ready: PollSelection, log: Logger): void {
  for (const name of ready.unknownNames) {
    log.log(`unknown event type=${name} not forwarded`);
  }
}

async function pollOnce(
  session: EventsSession,
  request: Parameters<EventsSession["poll"]>[0],
  clock: Clock,
  log: Logger,
  signal?: AbortSignal,
): Promise<Awaited<ReturnType<EventsSession["poll"]>>> {
  let delay = 500;
  for (let attempt = 1; attempt <= MAX_TRANSIENT_ATTEMPTS; attempt += 1) {
    if (signal?.aborted) throw signal.reason instanceof Error ? signal.reason : new TransientError("aborted");
    try {
      return await session.poll(request);
    } catch (error) {
      if (signal?.aborted) throw error;
      if (error instanceof ReauthRequiredError || error instanceof StaleCursorError) throw error;
      if (!(error instanceof TransientError) || attempt === MAX_TRANSIENT_ATTEMPTS) throw error;
      log.log(`poll transient attempt=${attempt} type=${request.name}`);
      await clock.sleep(delay, signal);
      delay = Math.min(delay * 2, RECONNECT_MAX_DELAY_MS);
    }
  }
  throw new TransientError("poll retries exhausted");
}

async function reopen(
  input: LoopInput,
  current: EventsSession,
): Promise<{ session: EventsSession; ready: PollSelection }> {
  const reconnect = input.reconnect;
  if (!reconnect) throw new TransientError("session reconnect is not configured");
  let delay = 1_000;
  let active = current;
  for (;;) {
    if (input.signal?.aborted) {
      throw input.signal.reason instanceof Error ? input.signal.reason : new TransientError("aborted");
    }
    await active.close().catch(() => undefined);
    try {
      const next = await reconnect();
      active = next;
      const ready = await next.assertReady();
      return { session: next, ready };
    } catch (error) {
      if (input.signal?.aborted) throw error;
      if (error instanceof ReauthRequiredError) throw error;
      if (!(error instanceof TransientError)) throw error;
      input.log.log(`reconnect transient delayMs=${delay}`);
      await input.clock.sleep(delay, input.signal);
      delay = Math.min(delay * 2, RECONNECT_MAX_DELAY_MS);
    }
  }
}

export async function runCycles(input: LoopInput & { maxCycles: number }): Promise<void> {
  try {
    await runCyclesBody(input);
  } catch (error) {
    if (input.signal?.aborted) return;
    throw error;
  }
}

async function runCyclesBody(input: LoopInput & { maxCycles: number }): Promise<void> {
  const { config, store, clock, log } = input;
  if (input.signal?.aborted) return;
  let session = input.session;
  let ready: PollSelection;
  try {
    ready = await session.assertReady();
  } catch (error) {
    if (input.signal?.aborted) return;
    if (error instanceof TransientError && input.reconnect) {
      const opened = await reopen(input, session);
      session = opened.session;
      ready = opened.ready;
    } else {
      throw error;
    }
  }
  noteReady(ready, log);
  noteAuth(store, { kind: "ok" });
  let pollTypes = ready.pollTypes;
  let watchMode = ready.watch;
  let notedListSkip = false;
  const cooled = createWakeCooldown();
  const guard = createDeliveryGuard(config);
  const cycleState: CycleState = { lastActiveCheckAt: new Map() };
  const settleContext = (): SettleContext => ({
    config,
    store,
    clock,
    log,
    signal: input.signal,
    session,
    watch: watchMode,
  });
  // Threads already checked this cycle, which the check at the end of the cycle skips.
  const checked = new Set<string>();
  if ((await recheckHeldWorkstreams(settleContext(), { trigger: "startup", forceAll: true, checked })) > 0) {
    if (input.signal?.aborted) return;
    publish(config, store, iso(clock));
    await drain(input, cooled, guard);
  }
  for (let cycle = 0; cycle < input.maxCycles; cycle += 1) {
    if (input.signal?.aborted) return;
    await autoEnroll(input, session, cycleState, () => {
      if (notedListSkip) return;
      notedListSkip = true;
      log.log("auto-enroll skipped, t3_thread_list is unavailable");
    });
    pruneIfDue(input, cycleState);
    if (input.signal?.aborted) return;
    if (store.listRegistrations().length === 0) {
      await drain(input, cooled, guard);
      await clock.sleep(config.pollIntervalMs, input.signal);
      continue;
    }
    const registrations = store.listRegistrations();
    if (!store.isBootstrapped()) {
      const deferred = await compensate(input, registrations, true, cooled, session, watchMode, guard, cycleState);
      if (input.signal?.aborted) return;
      if (!deferred) store.transaction(() => store.setBootstrapped(iso(clock)));
    }
    const fresh = store.listRegistrations().filter((registration) => !registration.snapshotted);
    if (fresh.length > 0) {
      await compensate(input, fresh, true, cooled, session, watchMode, guard, cycleState);
      if (input.signal?.aborted) return;
    }
    if (store.isGapPending()) {
      const deferred = await compensate(input, store.listRegistrations(), false, cooled, session, watchMode, guard, cycleState);
      if (input.signal?.aborted) return;
      if (!deferred) store.setGapPending(false);
    }
    let waitMs = config.pollIntervalMs;
    for (const eventType of pollTypes) {
      const argumentsObject = pollArgumentsFor(
        eventType,
        config,
        store.listRegistrations(),
        store.hasHeldWorkstreams(),
      );
      let cursor = store.getCursor(eventType);
      for (let pageIndex = 0; pageIndex < MAX_HAS_MORE; pageIndex += 1) {
        if (input.signal?.aborted) return;
        const page = await readPage(input, session, eventType, argumentsObject, cursor, cooled, guard, cycleState, (next) => {
          session = next.session;
          pollTypes = next.ready.pollTypes;
          watchMode = next.ready.watch;
        }, () => watchMode);
        if (page === undefined) return;
        if (page.truncated) log.log(`truncated type=${eventType}`);
        const current = store.listRegistrations();
        const found: Array<{ wake: Wake; registration: Registration }> = [];
        const settles: Array<{ wake: SettledWake; registration: Registration }> = [];
        const activeParents = new Set<string>();
        for (const event of page.events) {
          const ingress = ingestEvent({
            claimedType: eventType,
            event,
            registrations: current,
            whitelist: config.whitelist,
            includeSubagentChildren: config.includeSubagentChildren,
          });
          if (ingress.disposition === "unknown") {
            log.log(`unknown event type=${ingress.eventType} thread=${ingress.threadId} not forwarded`);
            continue;
          }
          if (ingress.disposition === "child_activity") {
            activeParents.add(ingress.parentThreadId);
            continue;
          }
          if (ingress.disposition === "ignore") continue;
          const { wake, registration } = ingress;
          markNeedsAlexian(wake, event);
          if (isSettledWake(wake) && !ingress.isChild) settles.push({ wake, registration });
          else found.push({ wake, registration });
        }
        // Each settle commits on its own before the cursor moves. After a crash the
        // page is read again and the inbox drops what was already queued.
        let settled = 0;
        for (const item of settles) {
          if (await settleLive(settleContext(), item.registration, item.wake, checked)) settled += 1;
          if (input.signal?.aborted) return;
        }
        const now = iso(clock);
        const accepted = store.transaction(() => {
          const rows = store.listRegistrations();
          let count = settled;
          for (const item of found) {
            const index = rows.findIndex((row) => sameRegistration(row, item.registration));
            const registration = index >= 0 ? rows[index] : item.registration;
            if (!registration) continue;
            const filtered = isFilteredWatch(config, item.wake.body);
            if (filtered) {
              if (store.hasInboxDedupKey(item.wake.dedupKey)) continue;
              store.rememberWake(item.wake, now);
              logFiltered(config, now, item.wake.body, "routine pull request activity");
            } else {
              const routed = withRouting(item.wake, registration);
              if (!store.acceptWake(routed, now, targetFor(config, registration, routed.body.projectId))) continue;
            }
            const next = nextRegistration(registration, item.wake);
            store.upsertRegistration(next);
            retireIfDone(store, config, next, watchMode, log, now);
            if (index >= 0) rows[index] = next;
            if (!filtered) count += 1;
          }
          store.saveCursor(eventType, page.cursor, now);
          if (page.truncated) store.setGapPending(true);
          store.notePoll(now);
          return count;
        });
        publish(config, store, now);
        log.log(
          `poll type=${eventType} events=${page.events.length} accepted=${accepted} hasMore=${page.hasMore} truncated=${page.truncated}`,
        );
        await drain(input, cooled, guard);
        if (page.truncated) {
          // Live events on this page are already out. Now recover what the gap hid.
          const deferred = await compensate(input, store.listRegistrations(), false, cooled, session, watchMode, guard, cycleState);
          if (input.signal?.aborted) return;
          if (!deferred) store.setGapPending(false);
        }
        if (activeParents.size > 0) {
          await recheckHeldWorkstreams(settleContext(), {
            trigger: "child_activity",
            forceAll: true,
            threadIds: activeParents,
            checked,
          });
          if (input.signal?.aborted) return;
          publish(config, store, iso(clock));
          await drain(input, cooled, guard);
        }
        cursor = page.cursor;
        const delay = waitFor(page.nextPollMs, config, page.hasMore);
        if (page.hasMore) {
          if (delay > 0) await clock.sleep(delay, input.signal);
          continue;
        }
        waitMs = delay;
        break;
      }
    }
    if ((await recheckHeldWorkstreams(settleContext(), { trigger: "periodic", forceAll: false, checked })) > 0) {
      if (input.signal?.aborted) return;
      publish(config, store, iso(clock));
      await drain(input, cooled, guard);
    }
    if (await checkActiveThreads(input, session, cycleState, checked, watchMode)) {
      publish(config, store, iso(clock));
      await drain(input, cooled, guard);
    }
    if (input.signal?.aborted) return;
    checked.clear();
    await clock.sleep(capForActive(capForHeld(waitMs, config, store), input), input.signal);
  }
}

/**
 * Read threads for what T3 sends no event for: a secret card, or a run that
 * failed before it started. Every other settle stays with the event and gap
 * paths. Returns true when a registration changed.
 */
async function checkActiveThreads(
  input: LoopInput,
  session: EventsSession,
  state: CycleState,
  checked: ReadonlySet<string>,
  watch: PollSelection["watch"],
): Promise<boolean> {
  const { config, store, clock } = input;
  const lastChecks = state.lastActiveCheckAt;
  const registered = new Set(store.listRegistrations().map(registrationKey));
  for (const key of lastChecks.keys()) {
    if (!registered.has(key)) lastChecks.delete(key);
  }
  let changed = false;
  for (const registration of readableRegistrations(input)) {
    if (input.signal?.aborted) return changed;
    const key = registrationKey(registration);
    if (checked.has(key)) continue;
    const now = clock.now();
    // The first sight only starts the interval, so a restart does not read every active thread at once.
    const last = lastChecks.get(key) ?? now;
    lastChecks.set(key, last);
    if (now - last < checkIntervalFor(config, registration)) continue;
    lastChecks.set(key, now);
    let read: ThreadReadResult;
    try {
      read = await session.readThread({ environmentId: registration.environmentId, threadId: registration.threadId });
    } catch (error) {
      if (input.signal?.aborted || !(error instanceof TransientError)) throw error;
      continue;
    }
    if (input.signal?.aborted) return changed;
    if (!read.available) continue;
    const owed = owedFailures(input, registration, read.view)
      .filter(({ body }) => !isStaleSnapshotSettle(config, body, clock.now()))
      .map(({ body }) => body.runId);
    const view = await withOlderErrors({ session, signal: input.signal }, registration, read.view, owed);
    if (input.signal?.aborted) return changed;
    if (acceptActiveView(input, registration, view, watch)) changed = true;
  }
  return changed;
}

/** The failed runs in a view that this registration may send and that no wake reported yet. */
function owedFailures(input: LoopInput, registration: Registration, view: ThreadReadView): SettledWake[] {
  const { config, store } = input;
  if (!config.includeSubagentChildren && isChildThread({ ...view, threadId: registration.threadId })) return [];
  return failedRunWakesFromSnapshot(registration, view, iso(input.clock)).filter(
    (wake) => allows(config.whitelist, registration, wake.body.runId) && !store.hasInboxDedupKey(wake.dedupKey),
  );
}

/**
 * Queue the failed runs and the secret requests that a read shows. Events and gap
 * snapshots carry every other settle and question. Returns true when the
 * registration changed.
 */
function acceptActiveView(
  input: LoopInput,
  matched: Registration,
  view: ThreadReadView,
  watch: PollSelection["watch"],
): boolean {
  const { config, store } = input;
  if (!config.includeSubagentChildren && isChildThread({ ...view, threadId: matched.threadId })) return false;
  const now = iso(input.clock);
  return store.transaction(() => {
    // The thread can be unregistered while the read is in flight.
    const current = store.listRegistrations().find((row) => sameRegistration(row, matched));
    if (!current) return false;
    let next = current.lastKnownStatus === "turn_ended" && startedNewRound(current, view) ? newRound(current) : current;
    const failures = owedFailures(input, next, view);
    for (const failed of failures) {
      const { runId } = failed.body;
      markNeedsAlexian(failed, runScopedView(view, runId));
      if (isStaleSnapshotSettle(config, failed.body, input.clock.now())) {
        recordStaleSettle(input, failed, now);
      } else {
        const routed = withRouting(failed, withFreshLabels(next, view));
        store.acceptWake(routed, now, targetFor(config, next, routed.body.projectId), true);
      }
      next = nextRegistration(next, failed, view);
      // The thread already moved on, so the later run still has to settle.
      if (next.runId === null && hasNewerRun(next.threadId, view, runId)) next = { ...next, lastKnownStatus: "running" };
    }
    // A question that is still open has to outlive these wakes.
    if (failures.length > 0 && hasPendingInput(view, pickRun(current, view) ?? null)) {
      next = { ...next, lastKnownStatus: "needs_input" };
    }
    for (const wake of pendingInputWakesFromSnapshot(current, view, now)) {
      if (wake.body.eventType !== "thread.needs_input" || wake.body.kind !== "secret_request") continue;
      if (!allows(config.whitelist, current, wake.body.runId)) continue;
      markNeedsAlexian(wake, view);
      const routed = withRouting(wake, current);
      const accepted = store.acceptWake(routed, now, targetFor(config, current, routed.body.projectId));
      if (accepted || next.lastKnownStatus !== "needs_input") next = nextRegistration(next, wake, view);
    }
    const resumed =
      current.lastKnownStatus === "needs_input" &&
      !hasPendingInput(view, pickRun(current, view) ?? null) &&
      (view.activeRunId !== null || view.status === "running");
    if (resumed) next = { ...next, lastKnownStatus: "running" };
    if (next === current) return false;
    store.upsertRegistration(next);
    // Open delegated work can start another run, so the thread stays registered for it.
    const workOpen = next.runId === null && isWaitingForDelegatedWork(view);
    if (failures.length > 0 && !workOpen) retireIfDone(store, config, next, watch, input.log, now);
    return true;
  });
}

/** Check one live settled turn. Returns true when a wake was queued for it. */
async function settleLive(
  ctx: SettleContext,
  matched: Registration,
  wake: SettledWake,
  checked: Set<string>,
): Promise<boolean> {
  const { store } = ctx;
  if (store.hasInboxDedupKey(wake.dedupKey)) return false;
  let registration = store.listRegistrations().find((row) => sameRegistration(row, matched));
  if (!registration) {
    // An earlier turn on this page can retire the thread. The later turn is still owed.
    if (!store.getRetiredThread(matched.environmentId, matched.threadId)) return false;
    registration = matched;
    store.upsertRegistration(registration);
  }
  if (wake.body.outcome === "failed" && isBehindHold(ctx, registration, wake)) {
    return deliverLateFailure(ctx, registration, wake);
  }
  checked.add(registrationKey(registration));
  const behind = wake.body.outcome !== "failed" && isBehindHold(ctx, registration, wake);
  const held = holdSettle(store, registration, wake, iso(ctx.clock), ctx.log);
  const announced = behind ? announceOlderSettle(ctx, held, wake) : announceHeldSettle(ctx, held);
  return (await evaluateHeldSettle(ctx, held)) || announced;
}

async function readPage(
  input: LoopInput,
  session: EventsSession,
  eventType: Parameters<EventsSession["poll"]>[0]["name"],
  argumentsObject: PollArguments,
  cursor: string | null,
  cooled: WakeCooldown,
  guard: DeliveryGuard,
  state: CycleState,
  replace: (opened: { session: EventsSession; ready: PollSelection }) => void,
  watchOf: () => PollSelection["watch"],
): Promise<Awaited<ReturnType<EventsSession["poll"]>> | undefined> {
  let current = session;
  let requestCursor = cursor;
  let recoveredStale = false;
  const { config, clock, log } = input;
  for (;;) {
    if (input.signal?.aborted) return undefined;
    try {
      return await pollOnce(
        current,
        {
          name: eventType,
          arguments: argumentsObject,
          cursor: requestCursor,
          maxEvents: config.pollMaxEvents,
          ...(recoveredStale || config.pollMaxAgeMs === null ? {} : { maxAgeMs: config.pollMaxAgeMs }),
        },
        clock,
        log,
        input.signal,
      );
    } catch (error) {
      if (input.signal?.aborted) return undefined;
      if (error instanceof StaleCursorError && !recoveredStale) {
        recoveredStale = true;
        requestCursor = null;
        log.log(`stale cursor type=${eventType}`);
        input.store.setGapPending(true);
        const rows = input.store.listRegistrations();
        const deferred = await compensate(input, rows, false, cooled, current, watchOf(), guard, state);
        if (input.signal?.aborted) return undefined;
        if (!deferred) input.store.setGapPending(false);
        continue;
      }
      if (error instanceof TransientError && input.reconnect) {
        const opened = await reopen(input, current);
        current = opened.session;
        replace(opened);
        noteReady(opened.ready, log);
        continue;
      }
      throw error;
    }
  }
}

function pruneIfDue(input: LoopInput, state: CycleState): void {
  const now = input.clock.now();
  if (state.lastPruneAt !== undefined && now - state.lastPruneAt < PRUNE_INTERVAL_MS) return;
  state.lastPruneAt = now;
  const cutoff = historyCutoff(now, input.config.retentionDays);
  input.store.pruneHistory(cutoff.outboxBefore, cutoff.inboxBefore);
}

/** T3 shows a turn after the one that this registration recorded as ended. */
function startedNewRound(
  row: Registration,
  thread: { status?: string | null; latestRunId: string | null; activeRunId?: string | null },
): boolean {
  if (thread.status === "running" || thread.activeRunId) return true;
  return (
    thread.latestRunId !== null && row.settledRunId !== null && !sameRunId(thread.latestRunId, row.settledRunId)
  );
}

function newRound(row: Registration): Registration {
  return { ...row, lastKnownStatus: "running", lastOutcome: null, lastNoticeClass: null, prWatchEnded: false };
}

async function autoEnroll(
  input: LoopInput,
  session: EventsSession,
  state: CycleState,
  noteSkip: () => void,
): Promise<void> {
  const rules = input.config.enrollment;
  if (!enrollmentConfigured(rules)) return;
  const nowMs = input.clock.now();
  if (
    state.lastAutoEnrollAt !== undefined &&
    nowMs - state.lastAutoEnrollAt < input.config.autoEnrollIntervalMs
  ) {
    return;
  }
  state.lastAutoEnrollAt = nowMs;
  let listed: ThreadListResult;
  try {
    listed = await session.listThreads({
      environmentId: input.config.environmentId,
      projectIds: rules.projectIds,
    });
  } catch (error) {
    if (error instanceof ReauthRequiredError) throw error;
    if (input.signal?.aborted) throw error;
    noteSkip();
    return;
  }
  if (!listed.available) {
    noteSkip();
    return;
  }
  const existing = input.store.listRegistrations();
  const now = iso(input.clock);
  let added = 0;
  let resumed = 0;
  input.store.transaction(() => {
    for (const thread of listed.threads) {
      const environmentId = thread.environmentId || input.config.environmentId;
      const candidate = { ...thread, environmentId };
      if (!environmentId || !candidate.threadId) continue;
      if (!enrollmentMatches(rules, candidate) || !enrollmentVisible(input.config.whitelist, candidate)) continue;
      if (!input.config.includeSubagentChildren && isChildThread(candidate)) continue;
      const rows = existing.filter(
        (row) => row.environmentId === environmentId && row.threadId === candidate.threadId,
      );
      if (rows.length > 0) {
        const ended = rows.find((row) => row.runId === null && row.lastKnownStatus === "turn_ended");
        if (!ended || !startedNewRound(ended, candidate)) continue;
        input.store.upsertRegistration(newRound(ended));
        resumed += 1;
        continue;
      }
      const retired = input.store.getRetiredThread(environmentId, candidate.threadId);
      if (retired) {
        const latest = candidate.latestRunId;
        if (latest && latest !== retired.retiredRunId) {
          input.store.clearRetiredThread(environmentId, candidate.threadId);
        } else {
          continue;
        }
      }
      input.store.upsertRegistration(
        emptyRegistration({
          environmentId,
          threadId: candidate.threadId,
          runId: null,
          projectId: candidate.projectId,
          title: candidate.title,
          link: candidate.link,
          registeredAt: now,
        }),
      );
      added += 1;
    }
  });
  if (added > 0) input.log.log(`auto-enroll added=${added}`);
  if (added > 0 || resumed > 0) {
    publish(input.config, input.store, now);
  }
}

function isNewSettle(input: LoopInput, wake: SettledWake): boolean {
  if (isStaleSnapshotSettle(input.config, wake.body, input.clock.now())) return false;
  return !input.store.hasInboxDedupKey(wake.dedupKey);
}

/** Record a settle that is too old to announce, so that no later snapshot replays it. */
function recordStaleSettle(input: LoopInput, wake: SettledWake, now: string): void {
  if (input.store.hasInboxDedupKey(wake.dedupKey)) return;
  input.store.rememberWake(wake, now);
  logFiltered(input.config, now, wake.body, "stale snapshot, recorded without a wake");
}

/** The settle that a snapshot shows while delegated work withholds it. A child thread is never held, nor is a failed run. */
function withheldSettle(
  config: Config,
  registration: Registration,
  view: ThreadReadView,
  now: string,
): SettledWake | undefined {
  if (isChildThread(registration)) return undefined;
  if (!isWaitingForDelegatedWork(view, pickRun(registration, view) ?? null)) return undefined;
  const settle = settledWakeFromSnapshot(registration, view, now);
  if (!settle || settle.body.outcome === "failed") return undefined;
  if (!allows(config.whitelist, registration, settle.body.runId)) return undefined;
  markNeedsAlexian(settle, runScopedView(view, settle.body.runId));
  return settle;
}

function acceptSnapshotWakes(
  input: LoopInput,
  registration: Registration,
  wakes: readonly Wake[],
  view: ThreadReadView,
  watch: PollSelection["watch"],
  now: string,
  readAgain = false,
): void {
  const { config, store } = input;
  let next = registration;
  for (const wake of wakes) {
    if (isSettledWake(wake) && isStaleSnapshotSettle(config, wake.body, input.clock.now())) {
      recordStaleSettle(input, wake, now);
    } else {
      const routed = withRouting(wake, withFreshLabels(next, view));
      store.acceptWake(routed, now, targetFor(config, registration, routed.body.projectId));
    }
    next = nextRegistration(next, wake, view);
  }
  if (readAgain) next = { ...next, snapshotted: false };
  store.upsertRegistration(next);
  retireIfDone(store, config, next, watch, input.log, now);
}

async function compensate(
  input: LoopInput,
  registrations: readonly Registration[],
  onlyUnsnapshotted: boolean,
  cooled: WakeCooldown,
  session: EventsSession,
  watch: PollSelection["watch"],
  guard: DeliveryGuard,
  state: CycleState,
): Promise<boolean> {
  const now = iso(input.clock);
  let deferred = false;
  const reads: Array<{ registration: Registration; view: Parameters<typeof wakesFromSnapshot>[1] }> = [];
  for (const registration of registrations) {
    if (input.signal?.aborted) return deferred;
    if (!input.config.includeSubagentChildren && isChildThread(registration)) continue;
    if (onlyUnsnapshotted && registration.snapshotted) continue;
    if (!allowsSnapshotRead(input.config.whitelist, registration)) continue;
    let read: ThreadReadResult;
    try {
      read = await session.readThread({
        environmentId: registration.environmentId,
        threadId: registration.threadId,
      });
    } catch (error) {
      if (input.signal?.aborted) throw error;
      if (error instanceof ReauthRequiredError) throw error;
      if (error instanceof TransientError) {
        deferred = true;
        continue;
      }
      throw error;
    }
    if (!read.available) {
      input.log.log("thread snapshot skipped, t3_thread_read is unavailable");
      continue;
    }
    state.lastActiveCheckAt.set(registrationKey(registration), input.clock.now());
    reads.push({ registration, view: read.view });
  }
  const { config, store, log } = input;
  const pending: Array<{ held: HeldWorkstream; view: ThreadReadView; deferRetire: boolean }> = [];
  store.transaction(() => {
    const freshRows = store.listRegistrations();
    for (const item of reads) {
      const current = freshRows.find((row) => sameRegistration(row, item.registration)) ?? item.registration;
      if (!config.includeSubagentChildren && isChildThread({ ...item.view, threadId: current.threadId })) {
        store.upsertRegistration(runningRegistration(current, item.view));
        continue;
      }
      const found = wakesFromSnapshot(current, item.view, now);
      for (const wake of found) {
        markNeedsAlexian(wake, isSettledWake(wake) ? runScopedView(item.view, wake.body.runId) : item.view);
      }
      const held = isHeld(store, current, log);
      const visible = found.filter((wake) => allows(config.whitelist, current, wake.body.runId));
      // A held thread already owes its settle. The recheck delivers it.
      const wakes = held ? visible.filter((wake) => !isSettledWake(wake)) : visible;
      const withheld = held ? undefined : withheldSettle(config, current, item.view, now);
      const settle = withheld ?? wakes.find(isSettledWake);
      if (settle && !isChildThread(current) && isNewSettle(input, settle)) {
        const inputs = wakes.filter((wake) => !isSettledWake(wake));
        const deferRetire = inputs.length > 0;
        pending.push({ held: holdSettle(store, current, settle, now, log), view: item.view, deferRetire });
        const row = store.listRegistrations().find((entry) => sameRegistration(entry, current)) ?? current;
        // The question is stored first, while the hold keeps the thread registered.
        if (deferRetire) {
          acceptSnapshotWakes(input, row, inputs, item.view, watch, now);
        } else if (withheld) {
          store.upsertRegistration(runningRegistration(row, item.view));
        } else {
          const lastKnownStatus = row.lastKnownStatus === "unknown" ? "running" : row.lastKnownStatus;
          store.upsertRegistration({ ...row, lastKnownStatus, snapshotted: true });
        }
        continue;
      }
      if (withheld) recordStaleSettle(input, withheld, now);
      // Nothing is held for these, so only another snapshot can find the settle they still owe.
      const readAgain =
        !held &&
        (hasDeferredWaitingRun(current, item.view, config.whitelist) ||
          (isChildThread(current) && hasDeferredTerminalSettle(current, item.view, config.whitelist)));
      if (wakes.length === 0) {
        if (found.length === 0 || held) {
          const refreshed = runningRegistration(current, item.view);
          // The held turn already began the round this snapshot shows, so a watch that ended since then counts.
          const next = held
            ? { ...refreshed, prWatchEnded: current.prWatchEnded }
            : { ...refreshed, snapshotted: !readAgain };
          store.upsertRegistration(next);
          retireIfDone(store, config, next, watch, log, now);
        }
        continue;
      }
      acceptSnapshotWakes(input, current, wakes, item.view, watch, now, readAgain);
    }
  });
  if (pending.length > 0) await drain(input, cooled, guard);
  const context: SettleContext = { config, store, clock: input.clock, log, signal: input.signal, session, watch };
  for (const item of pending) {
    announceHeldSettle(context, item.held);
    await evaluateHeldSettle(context, item.held, { facts: item.view, deferRetire: item.deferRetire });
    if (input.signal?.aborted) return deferred;
  }
  publish(config, store, iso(input.clock));
  await drain(input, cooled, guard);
  return deferred;
}

function publish(config: Config, store: Store, now: string): void {
  writeRegistry(config.registryPath, store.listRegistrations(), now);
}

function releaseClaimed(store: Store, rows: ReadonlyArray<{ id: number }>): void {
  for (const row of rows) store.releaseOutbox(row.id);
}

function targetKey(name: string | null): string {
  return name && name.trim() !== "" ? name : "";
}

async function drain(input: LoopInput, cooled: WakeCooldown, guard: DeliveryGuard): Promise<void> {
  const budgetMs = input.config.drainBudgetMs ?? DEFAULT_DRAIN_BUDGET_MS;
  const started = input.clock.now();
  const budgetSpent = () => input.clock.now() - started >= budgetMs;
  for (;;) {
    if (input.signal?.aborted || budgetSpent()) return;
    const claimed = input.store.claimPendingOutbox(DRAIN_CLAIM_BATCH, iso(input.clock), OUTBOX_LEASE_MS);
    if (claimed.length === 0) return;
    for (let index = 0; index < claimed.length; index += 1) {
      const row = claimed[index];
      if (!row) continue;
      if (input.signal?.aborted || budgetSpent()) {
        releaseClaimed(input.store, claimed.slice(index));
        return;
      }
      const nowMs = input.clock.now();
      const key = targetKey(row.webhookTarget);
      if (cooled.has(row.dedupKey, nowMs)) {
        // Already delivered or terminally failed in this process. Accepting the
        // duplicate keeps the row out of the claim window on later drains.
        input.store.acceptDuplicate(row.id, iso(input.clock));
        continue;
      }
      let body: Wake["body"];
      try {
        body = JSON.parse(row.bodyJson) as Wake["body"];
      } catch {
        input.store.markOutbox(row.id, "failed", iso(input.clock), "bad outbox json");
        continue;
      }
      if (!row.settleChecked && isStaleSnapshotSettle(input.config, body, nowMs)) {
        // Queued by a version without the age guard.
        input.store.acceptDuplicate(row.id, iso(input.clock));
        logFiltered(input.config, iso(input.clock), body, "stale snapshot backlog");
        continue;
      }
      const deferral = guard.deferReason(key, nowMs);
      if (deferral) {
        input.store.deferOutbox(row.id, iso(input.clock), new Date(deferral.until).toISOString(), deferral.reason);
        continue;
      }
      if (!input.store.canSend(input.config.maxSendsPerHour, nowMs, HOUR_MS)) {
        input.log.log("rate limit reached, outbox left pending");
        releaseClaimed(input.store, claimed.slice(index));
        return;
      }
      const delivery = resolveWebhookDelivery(input.config, row.webhookTarget);
      if (!delivery) {
        const label = row.webhookTarget && row.webhookTarget.length > 0 ? row.webhookTarget : "default";
        input.store.markOutbox(row.id, "failed", iso(input.clock), `webhook target unresolved: ${label}`);
        continue;
      }
      const defaultTarget = row.webhookTarget === null || row.webhookTarget.trim() === "";
      const channel = defaultTarget ? defaultChannelConfig(input.config, delivery) : undefined;
      let result: PostWakeResult;
      try {
        if (channel) {
          result = await postChannelWake({
            channel,
            body,
            dedupKey: row.dedupKey,
            fetchImpl: input.fetchImpl,
            clock: input.clock,
            log: input.log,
            timeoutMs: input.config.webhookTimeoutMs,
            signal: input.signal,
          });
        } else {
          result = await postWake({
            url: delivery.url,
            secret: delivery.secret,
            body,
            dedupKey: row.dedupKey,
            fetchImpl: input.fetchImpl,
            clock: input.clock,
            log: input.log,
            timeoutMs: input.config.webhookTimeoutMs,
            signal: input.signal,
          });
        }
      } catch (error) {
        releaseClaimed(input.store, claimed.slice(index));
        throw error;
      }
      const now = iso(input.clock);
      const retrying =
        result.outcome === "failed" &&
        result.retryable &&
        row.attempts + 1 < input.config.outboxMaxAttempts;
      if (result.outcome === "accepted") {
        guard.noteAccepted(key);
        cooled.add(row.dedupKey, input.clock.now());
        input.store.transaction(() => {
          input.store.recordSend(input.clock.now());
          input.store.markOutbox(row.id, "accepted", now, null);
        });
        continue;
      }
      if (retrying && result.outcome === "failed") {
        guard.noteRetryableFailure(key, input.clock.now());
        const delay = outboxDelayMs(row.attempts, result.retryAfterMs);
        const nextAttemptAt = new Date(input.clock.now() + delay).toISOString();
        input.store.rescheduleOutbox(row.id, now, nextAttemptAt, result.error);
        continue;
      }
      cooled.add(row.dedupKey, input.clock.now());
      input.store.markOutbox(row.id, "failed", now, result.error);
    }
  }
}
