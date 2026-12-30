import type { PollPage, ThreadListItem, ThreadReadView } from "./domain.ts";
import type { PollRequest, PollSelection } from "./protocol.ts";
import type { ThreadWaitView } from "./workstream.ts";

export class ReauthRequiredError extends Error {
  readonly status: 401 | 403;
  constructor(status: 401 | 403) {
    super("re-authorization is required");
    this.name = "ReauthRequiredError";
    this.status = status;
  }
}

export class TransientError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "TransientError";
  }
}

export class StaleCursorError extends Error {
  constructor() {
    super("cursor expired");
    this.name = "StaleCursorError";
  }
}

export type ThreadReadResult =
  | { available: false }
  | { available: true; view: ThreadReadView };

export type ThreadReadInput = {
  environmentId: string;
  threadId: string;
  /** Failed runs whose reason is wanted, so older pages are read until each one is found. */
  errorRunIds?: readonly string[];
};

export type ThreadListResult =
  | { available: false }
  | { available: true; threads: ThreadListItem[] };

export type ThreadWaitInput = {
  environmentId: string;
  threadId: string;
  runId?: string | null;
  timeoutMs: number;
};

export type ThreadWaitResult =
  | { available: true; view: ThreadWaitView }
  | { available: false; reason: "unsupported" | "error"; transient?: boolean; message?: string };

export type EventsSession = {
  assertReady(): Promise<PollSelection>;
  poll(request: PollRequest): Promise<PollPage>;
  readThread(input: ThreadReadInput): Promise<ThreadReadResult>;
  waitThread(input: ThreadWaitInput): Promise<ThreadWaitResult>;
  listThreads(input: { environmentId: string; projectIds: readonly string[] }): Promise<ThreadListResult>;
  close(): Promise<void>;
};

export function isStaleCursorMessage(message: string): boolean {
  return /\b(?:cursor(?:\s+has)?\s+expired|cursor\s+is\s+(?:stale|invalid|unknown|rejected)|(?:stale|unknown|invalid|rejected)\s+cursor)\b/i.test(
    message,
  );
}
