import { hasPendingInput, isWaitingForDelegatedWork, type ThreadReadView } from "./domain.ts";
import { isOutcome, type Outcome } from "./notice.ts";
import { parseRunOrdinalForThread, sameRunId } from "./run-id.ts";

export { canonicalRunIdKey, maxOwnedRunId, parseRunOrdinalForThread, sameRunId } from "./run-id.ts";

/** What `t3_thread_wait` with `untilDelegatedWorkSettled` answered. */
export type ThreadWaitView = {
  threadId: string | null;
  runId: string | null;
  status: string | null;
  timedOut: boolean | null;
  resultRunId: string | null;
  resultRunStatus: string | null;
  pendingQuestionRequestIds: string[];
};

export type WorkstreamVerdict =
  | { kind: "proven"; resultRunId: string; outcome: Outcome; occurredAt: string | null }
  | { kind: "pending_input"; requestIds: string[]; reason: string }
  | { kind: "hold"; reason: string }
  | { kind: "fallback"; reason: string }
  | { kind: "rejected"; reason: string };

const TERMINAL_STATUSES = new Set(["completed", "failed", "interrupted", "cancelled", "rolled_back"]);

function nonEmptyString(value: unknown): string | null {
  return typeof value === "string" && value.length > 0 ? value : null;
}

function uniqueStrings(values: readonly unknown[]): string[] {
  return [...new Set(values.filter((value): value is string => typeof value === "string" && value.length > 0))];
}

/** Undefined without a boolean `timedOut`, because nothing else says whether the wait finished. */
export function parseThreadWait(raw: unknown): ThreadWaitView | undefined {
  if (raw === null || typeof raw !== "object" || Array.isArray(raw)) return undefined;
  const record = raw as Record<string, unknown>;
  if (typeof record.timedOut !== "boolean") return undefined;
  const result = record.resultRun;
  let resultRunId = nonEmptyString(result);
  let resultRunStatus: string | null = null;
  if (result !== null && typeof result === "object" && !Array.isArray(result)) {
    const run = result as Record<string, unknown>;
    resultRunId = nonEmptyString(run.runId);
    resultRunStatus = nonEmptyString(run.status);
  }
  return {
    threadId: nonEmptyString(record.threadId),
    runId: nonEmptyString(record.runId),
    status: nonEmptyString(record.status),
    timedOut: record.timedOut,
    resultRunId,
    resultRunStatus,
    pendingQuestionRequestIds: Array.isArray(record.pendingQuestionRequestIds)
      ? uniqueStrings(record.pendingQuestionRequestIds)
      : [],
  };
}

export function isTerminalRunStatus(status: string | null): status is string {
  return status !== null && TERMINAL_STATUSES.has(status);
}

export function isSettledThreadStatus(status: string | null): boolean {
  return status === "idle" || isTerminalRunStatus(status);
}

function toOutcome(status: string | null | undefined): Outcome | null {
  if (!status) return null;
  if (status === "rolled_back") return "cancelled";
  return isOutcome(status) ? status : null;
}

/** Two reports about one run, where only one says it completed. An absent report contradicts nothing. */
function disagree(left: string | null | undefined, right: string | null | undefined): boolean {
  return Boolean(left) && Boolean(right) && (left === "completed") !== (right === "completed");
}

/**
 * The wait and the read both say that the thread's latest run failed. Delegated
 * work that is still open, such as an awaited pull request watch, cannot change that.
 */
function provesLatestRunFailed(threadId: string, wait: ThreadWaitView, read: ThreadReadView): boolean {
  if (read.activeRunId !== null || wait.resultRunId === null) return false;
  if (parseRunOrdinalForThread(threadId, wait.resultRunId) === null) return false;
  if (toOutcome(wait.resultRunStatus ?? wait.status) !== "failed") return false;
  const latestRunId = read.latestRunId ?? wait.resultRunId;
  const latestRun = read.recentRuns.find((run) => sameRunId(run.runId, latestRunId));
  return (latestRun?.status ?? read.status) === "failed";
}

/**
 * Decide whether T3 proved that a thread and its delegated work settled.
 * `seenBeforeRunId` is the latest run known before the wait was sent. T3 may
 * name an earlier run as the answer when that later run ended without a reply.
 * `minRequiredRunId` is the latest run anyone reported. A read that does not
 * reach it is older than the turn it is asked to prove.
 */
export function evaluateWorkstreamProof(input: {
  threadId: string;
  wait: ThreadWaitView;
  read: ThreadReadView;
  seenBeforeRunId: string | null;
  minRequiredRunId: string | null;
  fallbackOutcome: Outcome;
}): WorkstreamVerdict {
  const { threadId, wait, read, seenBeforeRunId, minRequiredRunId } = input;

  if (wait.threadId !== null && wait.threadId !== threadId) {
    return { kind: "rejected", reason: "t3_thread_wait answered for a different thread" };
  }
  if (wait.timedOut === null) return { kind: "rejected", reason: "t3_thread_wait missing boolean timedOut" };

  // A blocking question ends a wait with timedOut=false and no resultRun, so
  // this check has to come before both of those.
  const requestIds = uniqueStrings([
    ...wait.pendingQuestionRequestIds,
    ...read.pendingQuestionRequestIds,
    ...read.pendingRequests.map((request) => request.requestId),
  ]);
  if (requestIds.length > 0 || hasPendingInput(read)) {
    return { kind: "pending_input", requestIds, reason: "blocking input pending" };
  }

  if (wait.timedOut) return { kind: "hold", reason: "delegated work still active" };
  if (!isSettledThreadStatus(wait.status)) return { kind: "hold", reason: "wait status is not settled" };

  // Work that the read shows outranks a missing or foreign answer, which could end the hold early.
  const failed = provesLatestRunFailed(threadId, wait, read);
  if (!failed && isWaitingForDelegatedWork(read)) return { kind: "hold", reason: "delegated work still active" };
  // T3 also reports `waiting` for a thread whose run failed while delegated work is open.
  const readSettled = isSettledThreadStatus(read.status) || (failed && read.status === "waiting");
  if (read.activeRunId !== null || !readSettled) {
    return { kind: "hold", reason: "follow-up read shows active run" };
  }
  if (wait.resultRunId === null) {
    return { kind: "fallback", reason: "t3_thread_wait returned timedOut=false without resultRun" };
  }
  const resultRunId = wait.resultRunId;
  const resultOrd = parseRunOrdinalForThread(threadId, resultRunId);
  if (resultOrd === null) return { kind: "rejected", reason: "resultRun does not belong to thread" };
  if (wait.resultRunStatus !== null && !isTerminalRunStatus(wait.resultRunStatus)) {
    return { kind: "hold", reason: "resultRun is not terminal" };
  }

  const latestRunId = read.latestRunId;
  const resultRun = read.recentRuns.find((run) => sameRunId(run.runId, resultRunId));
  const latestRun = latestRunId === null ? undefined : read.recentRuns.find((run) => sameRunId(run.runId, latestRunId));
  if (latestRun && !isTerminalRunStatus(latestRun.status)) return { kind: "hold", reason: "latest run is still active" };
  if (resultRun && !isTerminalRunStatus(resultRun.status)) {
    return { kind: "hold", reason: "resultRun is still active in follow-up read" };
  }

  const headerStatus = isTerminalRunStatus(read.status) ? read.status : null;
  if (disagree(headerStatus, latestRun?.status)) {
    return { kind: "hold", reason: "thread header disagrees with latest run status" };
  }
  if (disagree(wait.resultRunStatus, resultRun?.status)) {
    return { kind: "hold", reason: "follow-up read disagrees with resultRun status" };
  }

  const minOrd = minRequiredRunId === null ? null : parseRunOrdinalForThread(threadId, minRequiredRunId);
  const seenBefore = (runId: string) => seenBeforeRunId !== null && sameRunId(seenBeforeRunId, runId);
  if (latestRunId === null) {
    const owned = read.recentRuns.flatMap(({ runId }) => {
      const ordinal = parseRunOrdinalForThread(threadId, runId);
      return ordinal === null ? [] : [{ runId, ordinal }];
    });
    const reached = owned.length > 0 ? Math.max(...owned.map((run) => run.ordinal)) : resultOrd;
    if (minOrd !== null && reached < minOrd) return { kind: "hold", reason: "proof lags behind observed run" };
    const newer = owned.some((run) => run.ordinal > resultOrd && !seenBefore(run.runId));
    if (newer) return { kind: "hold", reason: "newer run present in recentRuns" };
  } else {
    const latestOrd = parseRunOrdinalForThread(threadId, latestRunId);
    if (latestOrd === null) return { kind: "rejected", reason: "follow-up latest run does not belong to thread" };
    if (minOrd !== null && latestOrd < minOrd) {
      return { kind: "hold", reason: "follow-up read lags behind observed run" };
    }
    if (resultOrd > latestOrd) return { kind: "hold", reason: "follow-up read lags behind resultRun" };
    if (resultOrd < latestOrd && !seenBefore(latestRunId)) {
      return { kind: "hold", reason: "newer run started after wait" };
    }
    if (
      resultOrd === latestOrd &&
      (disagree(wait.resultRunStatus, latestRun?.status) || disagree(wait.resultRunStatus, headerStatus))
    ) {
      return { kind: "hold", reason: "follow-up read disagrees with proof status" };
    }
  }

  const resultOutcome =
    toOutcome(wait.resultRunStatus) ??
    toOutcome(resultRun?.status) ??
    toOutcome(wait.status) ??
    toOutcome(latestRun?.status) ??
    toOutcome(headerStatus) ??
    input.fallbackOutcome;
  const latestOutcome = toOutcome(latestRun?.status) ?? toOutcome(headerStatus);
  // An idle thread has no outcome of its own, so it cannot override a completed run.
  const failure = [latestOutcome, toOutcome(wait.status)].find((value) => value !== null && value !== "completed");
  return {
    kind: "proven",
    resultRunId,
    // Success needs the answering run, the latest run, and the wait to all say so.
    outcome: resultOutcome === "completed" ? (failure ?? resultOutcome) : resultOutcome,
    occurredAt: resultRun?.completedAt ?? latestRun?.completedAt ?? null,
  };
}
