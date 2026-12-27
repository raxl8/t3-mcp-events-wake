import {
  hasBlockingBackgroundTasks,
  pickLatestRun,
  type Registration,
  type ThreadBackgroundTaskView,
  type ThreadReadView,
  type Wake,
} from "./domain.ts";
import { activityAfter, type Activity } from "./notice.ts";
import { isSettledThreadStatus, isTerminalRunStatus, sameRunId } from "./workstream.ts";

export function emptyRegistration(input: {
  environmentId: string;
  threadId: string;
  runId: string | null;
  projectId: string | null;
  title: string | null;
  link: string | null;
  registeredAt: string;
}): Registration {
  return {
    ...input,
    chatId: null,
    conversationId: null,
    sessionId: null,
    replyTo: null,
    webhookTarget: null,
    prWatchEnded: false,
    settledRunId: null,
    lastEventType: null,
    lastEventId: null,
    lastKnownStatus: "unknown",
    lastOutcome: null,
    lastNoticeClass: null,
    snapshotted: false,
  };
}

export function readActivity(stored: string): Activity {
  if (stored === "settled") return "turn_ended";
  if (stored === "running" || stored === "needs_input" || stored === "turn_ended" || stored === "unknown") {
    return stored;
  }
  return "unknown";
}

export function nextRegistration(
  registration: Registration,
  wake: Wake,
  view?: { projectId: string | null; title: string | null; link: string | null },
): Registration {
  const lastOutcome = wake.body.eventType === "thread.run_settled" ? wake.body.outcome : registration.lastOutcome;
  let settledRunId = registration.settledRunId;
  let prWatchEnded = registration.prWatchEnded;
  if (wake.body.eventType === "thread.run_settled") {
    if (settledRunId === null || !sameRunId(settledRunId, wake.body.runId)) prWatchEnded = false;
    settledRunId = wake.body.runId;
  } else if (wake.body.eventType === "thread.needs_input") {
    settledRunId = null;
  } else if (wake.body.eventType === "pr.watch_wake" && wake.body.watchEnded) {
    prWatchEnded = true;
  }
  return {
    ...registration,
    projectId: view?.projectId ?? wake.body.projectId ?? registration.projectId,
    title: view?.title ?? registration.title,
    link: view?.link ?? registration.link,
    lastEventType: wake.body.eventType,
    lastEventId: wake.body.eventId,
    lastKnownStatus: activityAfter(registration.lastKnownStatus, wake.body.notice),
    lastOutcome,
    lastNoticeClass: wake.body.notice.class,
    // A live question or pull request wake says nothing about a settle that a snapshot still owes.
    snapshotted: wake.body.eventType === "thread.run_settled" || view !== undefined || registration.snapshotted,
    settledRunId,
    prWatchEnded,
  };
}

type SnapshotFacts = {
  projectId: string | null;
  title: string | null;
  link: string | null;
  activeRunId?: string | null;
  status?: string | null;
  latestRunId?: string | null;
  recentRuns?: ThreadReadView["recentRuns"];
  pendingBackgroundTasks?: ThreadBackgroundTaskView[];
};

function latestRunIsOpen(view: SnapshotFacts): boolean {
  const { activeRunId = null, latestRunId = null, recentRuns = [] } = view;
  const run = pickLatestRun({ activeRunId, latestRunId, recentRuns });
  return run !== undefined && !isTerminalRunStatus(run.status);
}

/** The thread moved past its recorded settle. A registration for one run ignores the thread's other runs. */
function hasNewerRound(registration: Registration, view: SnapshotFacts): boolean {
  if (registration.runId !== null) return false;
  if (view.activeRunId) return true;
  if (hasBlockingBackgroundTasks(view)) return true;
  if (view.status && !isSettledThreadStatus(view.status)) return true;
  if (latestRunIsOpen(view)) return true;
  return Boolean(
    view.latestRunId && registration.settledRunId && !sameRunId(view.latestRunId, registration.settledRunId),
  );
}

/** Refresh a registration from a snapshot that produced no wake. A caller that needs another snapshot clears `snapshotted`. */
export function runningRegistration(registration: Registration, view: SnapshotFacts): Registration {
  const refreshed: Registration = {
    ...registration,
    projectId: view.projectId ?? registration.projectId,
    title: view.title ?? registration.title,
    link: view.link ?? registration.link,
    lastKnownStatus: registration.lastKnownStatus === "unknown" ? "running" : registration.lastKnownStatus,
    snapshotted: true,
  };
  if (!hasNewerRound(registration, view)) return refreshed;
  // The earlier settle no longer allows retirement. settledRunId stays, or the next gap would replay that run.
  return { ...refreshed, lastKnownStatus: "running", lastOutcome: null, lastNoticeClass: null, prWatchEnded: false };
}
