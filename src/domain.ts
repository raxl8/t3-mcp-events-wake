import {
  classifyInput,
  classifyTurn,
  classifyWatch,
  isInputKind,
  isOutcome,
  isWatchOutcome,
  OUTCOMES,
  type Activity,
  type InputKind,
  type InputNotice,
  type NoticeClass,
  type Outcome,
  type PullRequestKey,
  type TurnNotice,
  type WatchNotice,
  type WatchOutcome,
} from "./notice.ts";
import { canonicalRunIdKey, parseRunOrdinalForThread, sameRunId } from "./run-id.ts";

export {
  INPUT_KINDS,
  OUTCOMES,
  isInputKind,
  isOutcome,
} from "./notice.ts";
export type { Activity, InputKind, Outcome, WatchOutcome } from "./notice.ts";

export const EVENTS_EXTENSION = "io.modelcontextprotocol/events";
export const PROTOCOL_REVISION = "2026-07-28";

export const REQUIRED_EVENT_TYPES = ["thread.run_settled", "thread.needs_input"] as const;
export type RequiredEventType = (typeof REQUIRED_EVENT_TYPES)[number];

export const PR_WATCH_WAKE = "pr.watch_wake" as const;

export type PollEventType = RequiredEventType | typeof PR_WATCH_WAKE;

export const TERMINAL_RUN_STATUSES = new Set<string>(OUTCOMES);

export type WakeSource = "events" | "snapshot";

type BodyBase = {
  schemaVersion: 1;
  source: WakeSource;
  eventId: string | null;
  occurredAt: string;
  environmentId: string;
  projectId: string | null;
  threadId: string;
  untrusted: true;
  /** Set when the source event or thread asks for a named person. */
  needsAlexian?: true;
};

export type RunSettledBody = BodyBase & {
  eventType: "thread.run_settled";
  runId: string;
  requestId: null;
  outcome: Outcome;
  kind: null;
  /** Why the run failed, as T3 reported it. Set only when `outcome` is `failed` and T3 gave a reason. */
  error?: string;
  notice: TurnNotice;
};

export type NeedsInputBody = BodyBase & {
  eventType: "thread.needs_input";
  runId: string | null;
  requestId: string | null;
  outcome: null;
  kind: InputKind;
  /** What the request asks for. `title` is the thread's own title. */
  requestTitle?: string;
  notice: InputNotice;
};

export type WatchBody = BodyBase & {
  eventType: "pr.watch_wake";
  source: "events";
  eventId: string;
  runId: null;
  requestId: null;
  outcome: null;
  kind: null;
  watchOutcome: WatchOutcome;
  summary: string;
  watchEnded: boolean;
  notice: WatchNotice;
};

export type WakeRouting = {
  chatId?: string;
  conversationId?: string;
  sessionId?: string;
  replyTo?: string;
  title?: string;
  link?: string;
};

export type ReauthAlertBody = {
  schemaVersion: 1;
  source: "daemon";
  eventType: "daemon.reauth_required";
  occurredAt: string;
  environmentId: string;
  httpStatus: 401 | 403;
  hint: string;
  untrusted: true;
  reauthUrl?: string;
};

export type DaemonPingBody = {
  schemaVersion: 1;
  source: "daemon";
  eventType: "daemon.ping";
  occurredAt: string;
  environmentId: string;
  untrusted: true;
};

export type WebhookBody = (RunSettledBody | NeedsInputBody | WatchBody) & WakeRouting;

export type Wake = {
  dedupKey: string;
  body: WebhookBody;
};

export type SettledWake = Wake & { body: RunSettledBody & WakeRouting };

export function isSettledWake(wake: Wake): wake is SettledWake {
  return wake.body.eventType === "thread.run_settled";
}

export type Registration = {
  environmentId: string;
  threadId: string;
  runId: string | null;
  projectId: string | null;
  title: string | null;
  link: string | null;
  chatId: string | null;
  conversationId: string | null;
  sessionId: string | null;
  replyTo: string | null;
  webhookTarget: string | null;
  prWatchEnded: boolean;
  settledRunId: string | null;
  registeredAt: string;
  lastEventType: PollEventType | null;
  lastEventId: string | null;
  lastKnownStatus: Activity;
  lastOutcome: Outcome | null;
  lastNoticeClass: NoticeClass | null;
  snapshotted: boolean;
};

export type Whitelist = {
  environmentIds: readonly string[];
  threadIds: readonly string[];
  runIds: readonly string[];
};

export function settledDedupKey(threadId: string, runId: string): string {
  return `settled:${threadId}:${canonicalRunIdKey(threadId, runId)}`;
}

export function inputDedupKey(threadId: string, requestId: string): string {
  return `input:${threadId}:${requestId}`;
}

export function snapshotInputDedupKey(threadId: string, runId: string | null): string {
  return `snapshot-input:${threadId}:${runId ?? ""}`;
}

export function watchDedupKey(eventId: string): string {
  return `watch:${eventId}`;
}

export function isPollEventType(value: string): value is PollEventType {
  return value === "thread.run_settled" || value === "thread.needs_input" || value === PR_WATCH_WAKE;
}

export function allows(
  whitelist: Whitelist,
  registration: Registration,
  runId: string | null,
): boolean {
  if (
    whitelist.environmentIds.length > 0 &&
    !whitelist.environmentIds.includes(registration.environmentId)
  ) {
    return false;
  }
  if (whitelist.threadIds.length > 0 && !whitelist.threadIds.includes(registration.threadId)) {
    return false;
  }
  if (whitelist.runIds.length > 0 && (runId === null || !whitelist.runIds.includes(runId))) {
    return false;
  }
  return true;
}

export function matchRegistration(
  registrations: readonly Registration[],
  whitelist: Whitelist,
  threadId: string,
  runId: string | null,
  scope: "run" | "thread" = "run",
): Registration | undefined {
  return registrations.find((registration) => {
    if (registration.threadId !== threadId) return false;
    if (scope === "thread") return allows(whitelist, registration, registration.runId);
    if (registration.runId !== null && runId !== null && registration.runId !== runId) return false;
    if (registration.runId !== null && runId === null) return false;
    return allows(whitelist, registration, runId ?? registration.runId);
  });
}

export type PollEvent = {
  eventId: string;
  timestamp: string;
  data: unknown;
};

export type PollPage = {
  events: PollEvent[];
  cursor: string | null;
  hasMore: boolean;
  truncated: boolean;
  nextPollMs: number | null;
};

export type Ingress =
  | { disposition: "wake"; wake: Wake; registration: Registration; isChild?: true }
  | { disposition: "child_activity"; parentThreadId: string; childThreadId: string }
  | { disposition: "ignore" }
  | { disposition: "unknown"; eventType: string; threadId: string };

function asRecord(value: unknown): Record<string, unknown> | undefined {
  if (value !== null && typeof value === "object" && !Array.isArray(value)) {
    return value as Record<string, unknown>;
  }
  return undefined;
}

function asString(value: unknown): string | null {
  return typeof value === "string" && value.length > 0 ? value : null;
}

function asBoolean(value: unknown): boolean {
  return value === true;
}

const MAX_ERROR_LENGTH = 1000;

/** One line of text without control characters. Null when nothing is left. */
function cleanText(value: unknown): string | null {
  if (typeof value !== "string") return null;
  const text = value
    .replace(/\p{Cc}/gu, (char) => (/\s/.test(char) ? " " : ""))
    .replace(/\s+/g, " ")
    .trim();
  return text.length > 0 ? text : null;
}

/** One bounded line for a wake, from the parts of an error that T3 sent. Null when they hold no text. */
export function formatErrorText(parts: { title?: unknown; text?: unknown; code?: unknown }): string | null {
  const title = cleanText(parts.title);
  const text = cleanText(parts.text);
  const code = cleanText(typeof parts.code === "number" ? String(parts.code) : parts.code);
  const message =
    title && text && !text.toLowerCase().startsWith(title.toLowerCase()) ? `${title}: ${text}` : (text ?? title);
  if (!message) return null;
  const full = code && !message.includes(code) ? `${message} (${code})` : message;
  if (full.length <= MAX_ERROR_LENGTH) return full;
  // The cut can fall inside a surrogate pair.
  return `${full.slice(0, MAX_ERROR_LENGTH - 3).replace(/[\uD800-\uDBFF]$/, "")}...`;
}

/** The error a run or an event reports about itself. */
function ownError(source: Record<string, unknown>): string | null {
  for (const value of [
    source.error,
    asRecord(source.error)?.message,
    source.errorMessage,
    asRecord(source.failure)?.message,
  ]) {
    const text = formatErrorText({ text: value });
    if (text) return text;
  }
  return null;
}

export const CHILD_THREAD_PREFIXES = ["thread:delegated-task:", "thread:subagent:"] as const;

export type ThreadLineage = {
  parentThreadId?: string | null;
  relationshipToParent?: string | null;
  delegatedFrom?: unknown;
};

function hasDelegatedFrom(value: unknown): boolean {
  return (typeof value === "object" && value !== null) || (typeof value === "string" && value.length > 0);
}

/** Delegated-task and subagent threads. A user fork has a parent too, but is a top-level thread. */
export function isChildThread(thread: { threadId: string } & ThreadLineage): boolean {
  return (
    CHILD_THREAD_PREFIXES.some((prefix) => thread.threadId.startsWith(prefix)) ||
    thread.relationshipToParent === "subagent" ||
    thread.relationshipToParent === "delegatedFrom" ||
    hasDelegatedFrom(thread.delegatedFrom)
  );
}

/** Lineage fields from the first record that has each one. Records may nest them under `lineage`. */
export function readLineage(...sources: ReadonlyArray<Record<string, unknown> | undefined>): ThreadLineage {
  const records = sources.flatMap((source) => (source ? [source, asRecord(source.lineage) ?? {}] : []));
  const firstString = (key: string) => records.map((record) => asString(record[key])).find((value) => value !== null);
  const parentThreadId = firstString("parentThreadId");
  const relationshipToParent = firstString("relationshipToParent");
  const delegatedFrom = records.map((record) => record.delegatedFrom).find(hasDelegatedFrom);
  return {
    ...(parentThreadId ? { parentThreadId } : {}),
    ...(relationshipToParent ? { relationshipToParent } : {}),
    ...(delegatedFrom === undefined ? {} : { delegatedFrom }),
  };
}

const URL_FIELD_KEYS = new Set(["url", "link", "prUrl", "htmlUrl"]);

function explicitUrls(value: unknown): string[] {
  const found: string[] = [];
  const visit = (node: unknown): void => {
    const record = asRecord(node);
    if (!record) return;
    for (const [key, child] of Object.entries(record)) {
      if (typeof child === "string" && URL_FIELD_KEYS.has(key) && child.startsWith("https://")) {
        found.push(child);
        continue;
      }
      if (Array.isArray(child) && (key === "urls" || key === "links" || key === "pullRequests")) {
        for (const item of child) {
          if (typeof item === "string" && item.startsWith("https://")) found.push(item);
          else visit(item);
        }
        continue;
      }
      if (key !== "actor") visit(child);
    }
  };
  visit(value);
  return found;
}

function parsePullRequests(value: unknown): PullRequestKey[] {
  if (!Array.isArray(value)) return [];
  const keys: PullRequestKey[] = [];
  for (const entry of value) {
    const record = asRecord(entry);
    if (!record) continue;
    const host = asString(record.host);
    const repository = asString(record.repository);
    const number = record.number;
    if (!host || !repository || typeof number !== "number" || !Number.isInteger(number)) continue;
    keys.push({ host, repository, number });
  }
  return keys;
}

function registeredThread(registrations: readonly Registration[], threadId: string): boolean {
  return registrations.some((registration) => registration.threadId === threadId);
}

export function ingestEvent(input: {
  claimedType: PollEventType;
  event: PollEvent;
  registrations: readonly Registration[];
  whitelist: Whitelist;
  includeSubagentChildren: boolean;
}): Ingress {
  const data = asRecord(input.event.data);
  if (!data) return { disposition: "ignore" };
  const typed = asString(data.type);
  if (typed && typed !== input.claimedType) {
    const threadId = asString(data.threadId);
    if (threadId && registeredThread(input.registrations, threadId)) {
      return { disposition: "unknown", eventType: typed, threadId };
    }
    return { disposition: "ignore" };
  }
  const threadId = asString(data.threadId);
  const lineage = readLineage(data);
  const isChild =
    asBoolean(data.isSubagentChild) || (threadId !== null && isChildThread({ threadId, ...lineage }));
  if (isChild) {
    const childRegistered = threadId !== null && registeredThread(input.registrations, threadId);
    if (input.claimedType === "thread.needs_input" && !(input.includeSubagentChildren && childRegistered)) {
      const forwarded = childInputWake(input.event, data, lineage.parentThreadId ?? null, input);
      if (forwarded) return forwarded;
    }
    if (!input.includeSubagentChildren) {
      const parentThreadId = lineage.parentThreadId;
      if (
        input.claimedType === "thread.run_settled" &&
        threadId !== null &&
        parentThreadId &&
        matchRegistration(input.registrations, input.whitelist, parentThreadId, null, "thread")
      ) {
        return { disposition: "child_activity", parentThreadId, childThreadId: threadId };
      }
      return { disposition: "ignore" };
    }
  }
  if (input.claimedType === PR_WATCH_WAKE) return ingestWatch(input.event, data, input);
  const ingress = ingestRequired(input.claimedType, input.event, data, input);
  return isChild && ingress.disposition === "wake" ? { ...ingress, isChild: true } : ingress;
}

/** A question from a delegated child blocks its parent, so it wakes the registered parent. */
function childInputWake(
  event: PollEvent,
  data: Record<string, unknown>,
  parentThreadId: string | null,
  input: { registrations: readonly Registration[]; whitelist: Whitelist },
): Ingress | undefined {
  if (!parentThreadId) return undefined;
  const parent = matchRegistration(input.registrations, input.whitelist, parentThreadId, null, "thread");
  const eventId = asString(event.eventId);
  const occurredAt = asString(data.occurredAt) ?? asString(event.timestamp);
  const requestId = asString(data.requestId);
  const kind = asString(data.kind);
  if (!parent || !eventId || !occurredAt || !requestId || !kind || !isInputKind(kind)) return undefined;
  return {
    disposition: "wake",
    registration: parent,
    wake: inputWake(parent, {
      source: "events",
      eventId,
      occurredAt,
      projectId: asString(data.projectId) ?? parent.projectId,
      runId: null,
      requestId,
      kind,
      requestTitle: asString(data.requestTitle),
    }),
  };
}

/** Without a request id the key cannot match a later event for the same request, which can wake again. */
export function inputWake(
  registration: Registration,
  facts: {
    source: WakeSource;
    eventId: string | null;
    occurredAt: string;
    projectId: string | null;
    runId: string | null;
    requestId: string | null;
    kind: InputKind;
    requestTitle?: string | null;
  },
): Wake {
  const { threadId, environmentId } = registration;
  const requestTitle = facts.requestTitle?.trim();
  return {
    dedupKey:
      facts.requestId === null
        ? snapshotInputDedupKey(threadId, facts.runId)
        : inputDedupKey(threadId, facts.requestId),
    body: {
      schemaVersion: 1,
      source: facts.source,
      eventType: "thread.needs_input",
      eventId: facts.eventId,
      occurredAt: facts.occurredAt,
      environmentId,
      projectId: facts.projectId,
      threadId,
      runId: facts.runId,
      requestId: facts.requestId,
      outcome: null,
      kind: facts.kind,
      ...(requestTitle ? { requestTitle } : {}),
      untrusted: true,
      notice: classifyInput(facts.kind, facts.requestId),
    },
  };
}

function ingestRequired(
  eventType: RequiredEventType,
  event: PollEvent,
  data: Record<string, unknown>,
  input: {
    registrations: readonly Registration[];
    whitelist: Whitelist;
  },
): Ingress {
  const eventId = asString(event.eventId);
  const threadId = asString(data.threadId);
  const occurredAt = asString(data.occurredAt) ?? asString(event.timestamp);
  if (!eventId || !threadId || !occurredAt) return { disposition: "ignore" };
  const runId = asString(data.runId);
  const requestId = asString(data.requestId);
  const outcomeRaw = asString(data.outcome);
  const kindRaw = asString(data.kind);
  if (eventType === "thread.run_settled") {
    if (!runId || !outcomeRaw || !isOutcome(outcomeRaw)) return { disposition: "ignore" };
  }
  if (eventType === "thread.needs_input") {
    if (!requestId || !kindRaw || !isInputKind(kindRaw)) return { disposition: "ignore" };
  }
  const registration = matchRegistration(input.registrations, input.whitelist, threadId, runId, "run");
  if (!registration) return { disposition: "ignore" };
  const projectId = asString(data.projectId) ?? registration.projectId;
  if (eventType === "thread.run_settled" && runId && outcomeRaw && isOutcome(outcomeRaw)) {
    const error = outcomeRaw === "failed" ? ownError(data) : null;
    const notice = classifyTurn({
      explicitUrls: explicitUrls(data),
      registrationLink: registration.link,
    });
    return {
      disposition: "wake",
      registration,
      wake: {
        dedupKey: settledDedupKey(threadId, runId),
        body: {
          schemaVersion: 1,
          source: "events",
          eventType: "thread.run_settled",
          eventId,
          occurredAt,
          environmentId: registration.environmentId,
          projectId,
          threadId,
          runId,
          requestId: null,
          outcome: outcomeRaw,
          kind: null,
          ...(error ? { error } : {}),
          untrusted: true,
          notice,
        },
      },
    };
  }
  if (eventType === "thread.needs_input" && requestId && kindRaw && isInputKind(kindRaw)) {
    return {
      disposition: "wake",
      registration,
      wake: inputWake(registration, {
        source: "events",
        eventId,
        occurredAt,
        projectId,
        runId,
        requestId,
        kind: kindRaw,
        requestTitle: asString(data.requestTitle),
      }),
    };
  }
  return { disposition: "ignore" };
}

function ingestWatch(
  event: PollEvent,
  data: Record<string, unknown>,
  input: {
    registrations: readonly Registration[];
    whitelist: Whitelist;
  },
): Ingress {
  const eventId = asString(event.eventId);
  const threadId = asString(data.threadId);
  const occurredAt = asString(data.occurredAt) ?? asString(event.timestamp);
  if (!eventId || !threadId || !occurredAt) return { disposition: "ignore" };
  const registration = matchRegistration(input.registrations, input.whitelist, threadId, null, "thread");
  if (!registration) return { disposition: "ignore" };
  const summary = typeof data.summary === "string" ? data.summary : "";
  const outcomeRaw = asString(data.outcome);
  const watchOutcome = outcomeRaw && isWatchOutcome(outcomeRaw) ? outcomeRaw : "unknown";
  const notice = classifyWatch({
    summary,
    pullRequests: parsePullRequests(data.pullRequests),
    explicitUrls: explicitUrls(data),
  });
  return {
    disposition: "wake",
    registration,
    wake: {
      dedupKey: watchDedupKey(eventId),
      body: {
        schemaVersion: 1,
        source: "events",
        eventType: "pr.watch_wake",
        eventId,
        occurredAt,
        environmentId: registration.environmentId,
        projectId: asString(data.projectId) ?? registration.projectId,
        threadId,
        runId: null,
        requestId: null,
        outcome: null,
        kind: null,
        watchOutcome,
        summary,
        watchEnded: data.watchEnded === true,
        untrusted: true,
        notice,
      },
    },
  };
}

/** Background work still open on a thread, as T3 reported it. */
export type ThreadBackgroundTaskView = {
  taskId: string | null;
  runId: string | null;
  kind: string | null;
  awaited: boolean;
  childThreadId: string | null;
};

function parsePendingBackgroundTasks(
  record: Record<string, unknown>,
  thread: Record<string, unknown>,
): ThreadBackgroundTaskView[] {
  const raw = Array.isArray(thread.pendingBackgroundTasks)
    ? thread.pendingBackgroundTasks
    : Array.isArray(record.pendingBackgroundTasks)
      ? record.pendingBackgroundTasks
      : [];
  const tasks: ThreadBackgroundTaskView[] = [];
  for (const entry of raw) {
    const item = asRecord(entry);
    if (!item) continue;
    tasks.push({
      taskId: asString(item.taskId),
      runId: asString(item.runId),
      kind: asString(item.kind),
      awaited: item.awaited === true,
      childThreadId: asString(item.childThreadId),
    });
  }
  return tasks;
}

function parseWaitingForInput(
  record: Record<string, unknown>,
  thread: Record<string, unknown>,
): boolean | undefined {
  if (typeof thread.waitingForInput === "boolean") return thread.waitingForInput;
  return typeof record.waitingForInput === "boolean" ? record.waitingForInput : undefined;
}

export type ThreadListItem = {
  environmentId: string;
  threadId: string;
  projectId: string | null;
  title: string | null;
  link: string | null;
  latestRunId: string | null;
  status?: string;
  waitingForInput?: boolean;
  pendingBackgroundTasks?: ThreadBackgroundTaskView[];
} & ThreadLineage;

export function parseThreadList(raw: unknown, fallbackEnvironmentId: string): ThreadListItem[] {
  const record = asRecord(raw);
  const entries = Array.isArray(raw)
    ? raw
    : Array.isArray(record?.threads)
      ? record.threads
      : Array.isArray(record?.items)
        ? record.items
        : [];
  const items: ThreadListItem[] = [];
  for (const entry of entries) {
    const row = asRecord(entry);
    if (!row) continue;
    const thread = asRecord(row.thread) ?? row;
    const threadId = asString(thread.threadId) ?? asString(thread.id);
    if (!threadId) continue;
    const status = asString(thread.status);
    const waitingForInput = parseWaitingForInput(row, thread);
    const pendingBackgroundTasks = parsePendingBackgroundTasks(row, thread);
    items.push({
      environmentId: asString(thread.environmentId) ?? fallbackEnvironmentId,
      threadId,
      projectId: asString(thread.projectId),
      title: asString(thread.title),
      link: asString(thread.link),
      latestRunId: asString(thread.latestRunId),
      ...(status === null ? {} : { status }),
      ...(waitingForInput === undefined ? {} : { waitingForInput }),
      ...(pendingBackgroundTasks.length > 0 ? { pendingBackgroundTasks } : {}),
      ...readLineage(thread, row),
    });
  }
  return items;
}

export type ThreadRunView = {
  runId: string;
  status: string;
  completedAt: string | null;
  error?: string;
};

/** The latest `error` activity item of one run. Null `runId` means that T3 did not name the run. */
export type ThreadRunErrorView = {
  runId: string | null;
  message: string;
  position?: number;
};

export type PendingRequestView = {
  requestId: string;
  kind: InputKind;
  title?: string;
  runId?: string;
};

export type ThreadReadView = {
  projectId: string | null;
  title: string | null;
  link: string | null;
  status: string | null;
  latestRunId: string | null;
  activeRunId: string | null;
  pendingRequestCount: number;
  pendingRequests: PendingRequestView[];
  pendingQuestionRequestIds: string[];
  recentRuns: ThreadRunView[];
  pendingBackgroundTasks?: ThreadBackgroundTaskView[];
  waitingForInput?: boolean;
  /** The payload had a field that says whether input is pending, so status alone does not decide it. */
  hasExplicitPendingRequestInfo?: boolean;
  runErrors?: ThreadRunErrorView[];
  /** The thread has activity items before the page this view came from. */
  hasEarlierItems?: boolean;
} & ThreadLineage;

function parseQuestionIds(...values: readonly unknown[]): string[] {
  const ids = values.flatMap((value) => (Array.isArray(value) ? value : []));
  return [...new Set(ids.filter((id): id is string => typeof id === "string" && id.length > 0))];
}

function parsePendingRequests(
  record: Record<string, unknown>,
  thread: Record<string, unknown>,
): PendingRequestView[] {
  const raw = Array.isArray(thread.pendingRequests)
    ? thread.pendingRequests
    : Array.isArray(record.pendingRequests)
      ? record.pendingRequests
      : [];
  const requests: PendingRequestView[] = [];
  for (const entry of raw) {
    const item = asRecord(entry);
    if (!item) continue;
    const requestId = asString(item.requestId);
    if (!requestId) continue;
    const kindRaw = asString(item.kind);
    const kind = kindRaw && isInputKind(kindRaw) ? kindRaw : "user_input";
    requests.push({ requestId, kind });
  }
  return requests;
}

function activityItems(record: Record<string, unknown>, thread: Record<string, unknown>): unknown[] {
  if (Array.isArray(record.items)) return record.items;
  return Array.isArray(thread.items) ? thread.items : [];
}

/** Add secret cards to a list of requests. A card that T3 also lists as an ordinary request stays one request. */
export function withSecretRequests(
  requests: readonly PendingRequestView[],
  secrets: readonly PendingRequestView[],
): PendingRequestView[] {
  const merged = [...requests];
  for (const secret of secrets) {
    const index = merged.findIndex((request) => request.requestId === secret.requestId);
    if (index < 0) merged.push(secret);
    else merged[index] = { ...secret, ...merged[index], kind: "secret_request" };
  }
  return merged;
}

/** T3 sets `earlierPosition` when older items exist. Its `hasMore` is about newer ones. */
function earlierPosition(record: Record<string, unknown>): number | null {
  const position = record.earlierPosition;
  return typeof position === "number" && Number.isInteger(position) && position > 0 ? position : null;
}

/** Where the page before this one ends, and the run of this page's oldest item. Null when either is missing. */
function earlierPage(raw: unknown): { position: number; oldestRunId: string | null } | null {
  const record = asRecord(raw);
  const position = record ? earlierPosition(record) : null;
  if (!record || position === null) return null;
  const items = activityItems(record, asRecord(record.thread) ?? record)
    .map(asRecord)
    .filter((item) => item !== undefined);
  const [first, ...rest] = items;
  if (!first) return null;
  const positionOf = (item: Record<string, unknown>) =>
    typeof item.position === "number" ? item.position : Number.POSITIVE_INFINITY;
  const oldest = rest.reduce((left, right) => (positionOf(right) < positionOf(left) ? right : left), first);
  return { position, oldestRunId: asString(oldest.runId) };
}

/**
 * Where the page of items before this one ends. Null when there is no such
 * page, or when this page already reaches back past the start of `runId`.
 */
export function earlierItemsPosition(raw: unknown, runId: string): number | null {
  const page = earlierPage(raw);
  if (!page) return null;
  return page.oldestRunId === null || sameRunId(page.oldestRunId, runId) ? page.position : null;
}

/**
 * Where the page of items before this one ends, while that page can hold items
 * of `missingRunIds`. A run without an ordinal in this thread could be anywhere.
 */
export function earlierPositionForRuns(
  raw: unknown,
  threadId: string,
  missingRunIds: readonly string[],
): number | null {
  const page = missingRunIds.length > 0 ? earlierPage(raw) : null;
  if (!page) return null;
  const oldest = page.oldestRunId === null ? null : parseRunOrdinalForThread(threadId, page.oldestRunId);
  const reachable = missingRunIds.some((runId) => {
    const ordinal = parseRunOrdinalForThread(threadId, runId);
    return oldest === null || ordinal === null || oldest >= ordinal;
  });
  return reachable ? page.position : null;
}

/**
 * Secret cards that wait on a person. T3 lists them only as activity items and
 * leaves them out of `pendingRequestCount`, so only the item's type and status decide.
 */
function parsePendingSecretRequests(
  record: Record<string, unknown>,
  thread: Record<string, unknown>,
): PendingRequestView[] {
  const requests: PendingRequestView[] = [];
  for (const entry of activityItems(record, thread)) {
    const item = asRecord(entry);
    if (item?.type !== "secret_request" || item.status !== "waiting") continue;
    const requestId = asString(item.itemId) ?? asString(item.requestId) ?? asString(item.id);
    if (!requestId) continue;
    const title = asString(item.title)?.trim();
    const runId = asString(item.runId);
    requests.push({ requestId, kind: "secret_request", ...(title ? { title } : {}), ...(runId ? { runId } : {}) });
  }
  return requests;
}

function sameErrorRun(left: string | null, right: string | null): boolean {
  return left === null || right === null ? left === right : sameRunId(left, right);
}

/** One error for each run: the one at the highest position, else the one from `newer`, else the last one listed. */
export function withRunErrors(
  older: readonly ThreadRunErrorView[],
  newer: readonly ThreadRunErrorView[],
): ThreadRunErrorView[] {
  const merged: ThreadRunErrorView[] = [];
  for (const entry of [...older, ...newer]) {
    const index = merged.findIndex((known) => sameErrorRun(known.runId, entry.runId));
    const known = merged[index];
    if (!known) merged.push(entry);
    else if (known.position === undefined || (entry.position ?? -1) >= known.position) merged[index] = entry;
  }
  return merged;
}

/** Only T3's own `error` items count. Assistant and tool text can mention errors that ended no run. */
function parseRunErrors(record: Record<string, unknown>, thread: Record<string, unknown>): ThreadRunErrorView[] {
  const errors: ThreadRunErrorView[] = [];
  for (const entry of activityItems(record, thread)) {
    const item = asRecord(entry);
    if (item?.type !== "error") continue;
    const failure = asRecord(item.failure);
    const message = formatErrorText({
      title: item.title,
      text: [item.text, failure?.message, item.message].find((value) => cleanText(value) !== null),
      code: failure?.code ?? item.code,
    });
    if (!message) continue;
    const { position } = item;
    errors.push({
      runId: asString(item.runId),
      message,
      ...(typeof position === "number" && Number.isFinite(position) ? { position } : {}),
    });
  }
  return withRunErrors([], errors);
}

/** The view without the runs and errors of other runs. An error that names no run could be from any of them. */
export function runScopedView(view: ThreadReadView, runId: string): ThreadReadView {
  return {
    ...view,
    runErrors: (view.runErrors ?? []).filter((entry) => entry.runId !== null && sameRunId(entry.runId, runId)),
    recentRuns: view.recentRuns.filter((run) => sameRunId(run.runId, runId)),
  };
}

/** Why a run failed. Only an error that T3 ties to this run counts. */
export function errorForRun(view: ThreadReadView, runId: string): string | undefined {
  const own = runScopedView(view, runId);
  return own.runErrors?.[0]?.message ?? own.recentRuns[0]?.error;
}

/** The failed runs whose reason can be on a page before the one this view came from. */
export function runsMissingErrors(view: ThreadReadView, runIds: readonly string[]): string[] {
  return view.hasEarlierItems === true ? runIds.filter((runId) => errorForRun(view, runId) === undefined) : [];
}

/** The view with the run errors that a longer read of the same thread found. Everything else stays as it was read. */
export function withErrorsFrom(view: ThreadReadView, longer: ThreadReadView): ThreadReadView {
  return { ...view, runErrors: withRunErrors(view.runErrors ?? [], longer.runErrors ?? []) };
}

export function parseThreadRead(raw: unknown): ThreadReadView | undefined {
  const record = asRecord(raw);
  if (!record) return undefined;
  const thread = asRecord(record.thread) ?? record;
  const runsRaw = Array.isArray(record.recentRuns) ? record.recentRuns : [];
  const recentRuns: ThreadRunView[] = [];
  for (const entry of runsRaw) {
    const run = asRecord(entry);
    const runId = run ? asString(run.runId) : null;
    const status = run ? asString(run.status) : null;
    if (!run || !runId || !status) continue;
    const error = ownError(run);
    recentRuns.push({
      runId,
      status,
      completedAt: asString(run.completedAt),
      ...(error ? { error } : {}),
    });
  }
  const runErrors = parseRunErrors(record, thread);
  const pending =
    thread.pendingRequestCount !== undefined ? thread.pendingRequestCount : record.pendingRequestCount;
  const hasPendingCount = typeof pending === "number" && Number.isFinite(pending);
  const waitingForInput = parseWaitingForInput(record, thread);
  const hasExplicitPendingRequestInfo =
    hasPendingCount ||
    waitingForInput !== undefined ||
    [record, thread].some(
      (source) =>
        Array.isArray(source.pendingRequests) ||
        Array.isArray(source.pendingQuestionRequestIds) ||
        Array.isArray(source.pendingBackgroundTasks),
    );
  const pendingRequests = parsePendingRequests(record, thread);
  const pendingQuestionRequestIds = parseQuestionIds(
    thread.pendingQuestionRequestIds,
    record.pendingQuestionRequestIds,
  );
  for (const requestId of pendingQuestionRequestIds) {
    if (pendingRequests.some((request) => request.requestId === requestId)) continue;
    pendingRequests.push({ requestId, kind: "user_input" });
  }
  return {
    projectId: asString(thread.projectId),
    title: asString(thread.title),
    link: asString(thread.link),
    status: asString(thread.status),
    latestRunId: asString(thread.latestRunId),
    activeRunId: asString(thread.activeRunId),
    pendingRequestCount: hasPendingCount && pending > 0 ? pending : 0,
    pendingRequests: withSecretRequests(pendingRequests, parsePendingSecretRequests(record, thread)),
    pendingQuestionRequestIds,
    recentRuns,
    pendingBackgroundTasks: parsePendingBackgroundTasks(record, thread),
    waitingForInput,
    hasExplicitPendingRequestInfo,
    ...(runErrors.length > 0 ? { runErrors } : {}),
    ...(earlierPosition(record) !== null ? { hasEarlierItems: true } : {}),
    ...readLineage(thread, record),
  };
}

/**
 * Per T3's `OrchestratorMcpThreadBackgroundTask` contract, a command or monitor
 * holds the thread only when it is awaited. Every other kind always holds it.
 */
export function hasBlockingBackgroundTasks(view: Pick<ThreadReadView, "pendingBackgroundTasks">): boolean {
  return (view.pendingBackgroundTasks ?? []).some(
    (task) => task.awaited || (task.kind !== "command" && task.kind !== "monitor"),
  );
}

/** The run a thread is on: the active one, else the latest, else the first one listed. */
export function pickLatestRun(
  view: Pick<ThreadReadView, "activeRunId" | "latestRunId" | "recentRuns">,
): ThreadRunView | undefined {
  const preferred = view.activeRunId ?? view.latestRunId;
  if (!preferred) return view.recentRuns[0];
  return view.recentRuns.find((run) => sameRunId(run.runId, preferred)) ?? view.recentRuns[0];
}

export function pickRun(registration: Registration, view: ThreadReadView): ThreadRunView | undefined {
  const pinned = registration.runId;
  if (pinned) return view.recentRuns.find((run) => sameRunId(run.runId, pinned));
  return pickLatestRun(view);
}

/** Null means that the registered run is not in the view. Omitting the run means the latest one. */
type RunStatus = Pick<ThreadRunView, "status"> | null;

/**
 * Whether the thread waits on a person. T3 also reports `waiting` for a thread
 * that waits only on delegated work, so that status counts only when the
 * payload has no field that says more.
 */
export function hasPendingInput(view: ThreadReadView, run: RunStatus = pickLatestRun(view) ?? null): boolean {
  if (
    view.pendingQuestionRequestIds.length > 0 ||
    view.pendingRequests.length > 0 ||
    view.pendingRequestCount > 0 ||
    view.waitingForInput === true
  ) {
    return true;
  }
  const hasExplicitInfo =
    view.hasExplicitPendingRequestInfo === true ||
    view.waitingForInput === false ||
    (view.pendingBackgroundTasks !== undefined && view.pendingBackgroundTasks.length > 0);
  if (hasExplicitInfo) return false;
  return view.status === "waiting" || run?.status === "waiting";
}

/** Can be true together with `hasPendingInput`, when a question is open while delegated work runs. */
export function isWaitingForDelegatedWork(
  view: ThreadReadView,
  run: RunStatus = pickLatestRun(view) ?? null,
): boolean {
  return (
    (!hasPendingInput(view, run) && (view.status === "waiting" || run?.status === "waiting")) ||
    hasBlockingBackgroundTasks(view)
  );
}

/** The settle that a snapshot shows and the registration has not recorded, even while delegated work withholds it. */
export function settledWakeFromSnapshot(
  registration: Registration,
  view: ThreadReadView,
  occurredAt: string,
): SettledWake | undefined {
  const run = pickRun(registration, view);
  if (!run || !isOutcome(run.status)) return undefined;
  if (registration.settledRunId !== null && sameRunId(run.runId, registration.settledRunId)) return undefined;
  return snapshotSettle(registration, view, { ...run, status: run.status }, occurredAt);
}

function snapshotSettle(
  registration: Registration,
  view: ThreadReadView,
  run: ThreadRunView & { status: Outcome },
  occurredAt: string,
): SettledWake {
  const error = run.status === "failed" ? errorForRun(view, run.runId) : undefined;
  return {
    dedupKey: settledDedupKey(registration.threadId, run.runId),
    body: {
      schemaVersion: 1,
      source: "snapshot",
      eventType: "thread.run_settled",
      eventId: null,
      occurredAt: run.completedAt ?? occurredAt,
      environmentId: registration.environmentId,
      projectId: view.projectId ?? registration.projectId,
      threadId: registration.threadId,
      runId: run.runId,
      requestId: null,
      outcome: run.status,
      kind: null,
      ...(error ? { error } : {}),
      untrusted: true,
      notice: classifyTurn({
        explicitUrls: view.link ? [view.link] : [],
        registrationLink: registration.link,
      }),
    },
  };
}

/**
 * One wake for each failed run after the recorded settle, oldest first. A retry
 * can hide a run that failed before it started, and T3 sends no event for it.
 */
export function failedRunWakesFromSnapshot(
  registration: Registration,
  view: ThreadReadView,
  occurredAt: string,
): SettledWake[] {
  const { threadId, runId: pinned, settledRunId } = registration;
  const ordinalOf = (runId: string) => parseRunOrdinalForThread(threadId, runId);
  const settledOrdinal = settledRunId === null ? null : ordinalOf(settledRunId);
  const isOwed = (runId: string): boolean => {
    if (pinned !== null && !sameRunId(runId, pinned)) return false;
    const ordinal = ordinalOf(runId);
    if (pinned === null && settledOrdinal !== null && ordinal !== null) return ordinal > settledOrdinal;
    return settledRunId === null || !sameRunId(runId, settledRunId);
  };
  const runs = [...view.recentRuns].sort(
    (left, right) => (ordinalOf(left.runId) ?? 0) - (ordinalOf(right.runId) ?? 0),
  );
  return runs.flatMap((run, index) => {
    if (run.status !== "failed" || !isOwed(run.runId)) return [];
    // A run without an end time ended before the next run did, so an old one still counts as old.
    const endedBy = runs.slice(index).find((later) => later.completedAt !== null)?.completedAt;
    return [snapshotSettle(registration, view, { ...run, status: "failed" }, endedBy ?? occurredAt)];
  });
}

/**
 * The registered run ended but delegated work withholds its wake. T3 reported
 * that run already, so only a hold or another snapshot can deliver it. A failed
 * run is never withheld.
 */
export function hasDeferredTerminalSettle(
  registration: Registration,
  view: ThreadReadView,
  whitelist: Whitelist,
): boolean {
  if (!isWaitingForDelegatedWork(view, pickRun(registration, view) ?? null)) return false;
  const settled = settledWakeFromSnapshot(registration, view, "");
  return (
    settled !== undefined &&
    settled.body.outcome !== "failed" &&
    allows(whitelist, registration, settled.body.runId)
  );
}

/**
 * The registered run has not ended and is parked on delegated work, so another
 * snapshot has to follow it. A run that is still executing announces its own end.
 */
export function hasDeferredWaitingRun(
  registration: Registration,
  view: ThreadReadView,
  whitelist: Whitelist,
): boolean {
  const run = pickRun(registration, view);
  if (!run || TERMINAL_RUN_STATUSES.has(run.status)) return false;
  const parked = view.status === "waiting" || run.status === "waiting";
  return parked && isWaitingForDelegatedWork(view, run) && allows(whitelist, registration, run.runId);
}

/** Whether a request can belong to the registered run. A request without a run id can. */
export function requestIsForRegistration(
  registration: Pick<Registration, "runId">,
  request: Pick<PendingRequestView, "runId">,
): boolean {
  return registration.runId === null || !request.runId || sameRunId(registration.runId, request.runId);
}

/** One wake for each request that a snapshot shows open for the registered run. */
export function pendingInputWakesFromSnapshot(
  registration: Registration,
  view: ThreadReadView,
  occurredAt: string,
): Wake[] {
  const run = pickRun(registration, view) ?? null;
  if (!hasPendingInput(view, run)) return [];
  const facts = {
    source: "snapshot",
    eventId: null,
    occurredAt,
    projectId: view.projectId ?? registration.projectId,
  } as const;
  const fallbackRunId = run?.runId ?? registration.runId ?? view.latestRunId ?? view.activeRunId;
  if (view.pendingRequests.length === 0) {
    return [inputWake(registration, { ...facts, runId: fallbackRunId, requestId: null, kind: "user_input" })];
  }
  return view.pendingRequests
    .filter((request) => requestIsForRegistration(registration, request))
    .map((request) =>
      inputWake(registration, {
        ...facts,
        runId: request.runId ?? fallbackRunId,
        requestId: request.requestId,
        kind: request.kind,
        requestTitle: request.title,
      }),
    );
}

export function wakesFromSnapshot(
  registration: Registration,
  view: ThreadReadView,
  occurredAt: string,
): Wake[] {
  const run = pickRun(registration, view) ?? null;
  const settled =
    run?.status === "failed" || !isWaitingForDelegatedWork(view, run)
      ? settledWakeFromSnapshot(registration, view, occurredAt)
      : undefined;
  const inputs = pendingInputWakesFromSnapshot(registration, view, occurredAt);
  return settled ? [settled, ...inputs] : inputs;
}
