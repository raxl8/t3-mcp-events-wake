import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

import type { Config } from "../src/config.ts";
import { parseThreadList, parseThreadRead, type PollEvent, type PollEventType } from "../src/domain.ts";
import { runCycles } from "../src/loop.ts";
import type { PollArguments, PollSelection } from "../src/protocol.ts";
import { createLogger } from "../src/redact.ts";
import { TransientError, type EventsSession, type ThreadReadInput, type ThreadWaitInput, type ThreadWaitResult } from "../src/session.ts";
import { Store, emptyRegistration } from "../src/store.ts";
import { requestThreadRead, requestThreadWait } from "../src/tool-call.ts";

export const ENV_ID = "00000000-0000-4000-8000-000000000001";
export const PROJECT_ID = "00000000-0000-4000-8000-000000000004";
export const PARENT = "mcp:launch:abc";
export const CHILD = "thread:delegated-task:child-1";
export const START = Date.parse("2026-12-27T12:00:00.000Z");

export const run = (ordinal: number, threadId = PARENT) =>
  `run:thread:${encodeURIComponent(threadId)}:ordinal:${ordinal}`;

export type Post = Record<string, unknown> & {
  eventType: string;
  source: string;
  eventId: string | null;
  threadId: string;
  runId: string | null;
  requestId: string | null;
  outcome: string | null;
};

type Page = { type: PollEventType; events?: PollEvent[]; truncated?: boolean };

/** `t3_thread_read` payload for a thread whose runs have these statuses, oldest first. */
export function readPayload(statuses: string[], extra: Record<string, unknown> = {}, threadId = PARENT) {
  const last = statuses.at(-1) ?? "idle";
  const active = last === "running" ? run(statuses.length, threadId) : null;
  return {
    thread: {
      threadId,
      projectId: PROJECT_ID,
      status: active ? "running" : "idle",
      latestRunId: statuses.length > 0 ? run(statuses.length, threadId) : null,
      activeRunId: active,
      pendingRequestCount: 0,
      ...extra,
    },
    recentRuns: statuses.map((status, index) => ({
      runId: run(index + 1, threadId),
      status,
      completedAt: status === "running" ? null : new Date(START - 60_000 + index * 1000).toISOString(),
    })),
  };
}

/** One page of a thread's items as T3 returns it. `hasMore` is about newer items, `earlierPosition` about older ones. */
export function livePage(items: readonly unknown[], size: number, before = items.length) {
  const start = Math.max(0, before - size);
  return {
    items: items.slice(start, before),
    hasMore: before < items.length,
    ...(start > 0 ? { earlierPosition: start } : {}),
  };
}

export const PAGED_READ_TOOL = {
  name: "t3_thread_read",
  inputSchema: { properties: { view: {}, limit: {}, beforePosition: {} } },
};

export const working = { threadId: PARENT, runId: run(2), status: "completed", timedOut: true };
export const answered = (ordinal: number, status = "completed") => ({
  threadId: PARENT,
  runId: run(ordinal),
  status,
  timedOut: false,
  resultRun: { runId: run(ordinal), status },
});

export function settledEvent(ordinal: number, extra: Record<string, unknown> = {}, threadId = PARENT): PollEvent {
  return {
    eventId: `evt-${threadId}-${ordinal}`,
    timestamp: new Date(START).toISOString(),
    data: {
      type: "thread.run_settled",
      occurredAt: new Date(START).toISOString(),
      projectId: PROJECT_ID,
      threadId,
      parentThreadId: null,
      isSubagentChild: false,
      runId: run(ordinal, threadId),
      outcome: "completed",
      ...extra,
    },
  };
}

export function inputEvent(requestId: string, extra: Record<string, unknown> = {}, threadId = PARENT): PollEvent {
  const event = settledEvent(1, { type: "thread.needs_input", requestId, kind: "user_input", ...extra }, threadId);
  return { ...event, eventId: `evt-${threadId}-${requestId}` };
}

export function watchEvent(id: string, summary: string, extra: Record<string, unknown> = {}): PollEvent {
  const event = settledEvent(1, { type: "pr.watch_wake", summary, outcome: "updated", ...extra });
  return { ...event, eventId: id };
}

/** Which events a T3 server returns for a poll's arguments. */
function milestoneMatches(event: PollEvent, args: PollArguments): boolean {
  const data = event.data as Record<string, unknown>;
  if (data.isSubagentChild === true && args.includeSubagentChildren !== true) return false;
  if (args.threadIds?.length && !args.threadIds.includes(String(data.threadId))) return false;
  if (args.projectIds?.length && !args.projectIds.includes(String(data.projectId))) return false;
  return true;
}

/** A T3 server whose answers a test changes between cycles. Answers go through the real parsers. */
export class FakeT3 implements EventsSession {
  pages: Page[] = [];
  /** A payload for `t3_thread_wait`, or a finished result such as an error. */
  wait: unknown = { result: { available: false, reason: "unsupported" } satisfies ThreadWaitResult };
  read: unknown = undefined;
  /** Every item of the thread. When set, reads page through it and take only the header from `read`. */
  history: { items: readonly unknown[]; size: number } | undefined;
  /** The `beforePosition` of each page, one list for each read of `history`. */
  readonly pagesRead: Array<Array<number | undefined>> = [];
  threads: unknown[] = [];
  nextPollMs: number | null = null;
  watch: PollSelection["watch"] = "polling";
  readonly waits: ThreadWaitInput[] = [];
  readonly reads: string[] = [];
  /** False models a server that ignores the poll arguments. */
  filters = true;
  /** Thrown once by the next poll of this type. */
  failPoll: { type: PollEventType; error: Error } | undefined;
  onRead: (threadId: string) => void = () => undefined;

  async assertReady(): Promise<PollSelection> {
    const pollTypes: PollEventType[] = ["thread.run_settled", "thread.needs_input", "pr.watch_wake"];
    return { pollTypes, watch: this.watch, unknownNames: [] };
  }

  async poll(request: Parameters<EventsSession["poll"]>[0]) {
    if (this.failPoll?.type === request.name) {
      const { error } = this.failPoll;
      this.failPoll = undefined;
      throw error;
    }
    const index = this.pages.findIndex((page) => page.type === request.name);
    const page = index >= 0 ? this.pages.splice(index, 1)[0] : undefined;
    return {
      events: (page?.events ?? []).filter((event) => !this.filters || milestoneMatches(event, request.arguments)),
      cursor: "cursor",
      hasMore: false,
      truncated: page?.truncated === true,
      nextPollMs: this.nextPollMs,
    };
  }

  async waitThread(input: ThreadWaitInput): Promise<ThreadWaitResult> {
    this.waits.push(input);
    const answer = this.wait as { result?: ThreadWaitResult };
    if (answer.result) return answer.result;
    return requestThreadWait(
      {
        listTools: async () => ({ tools: [{ name: "t3_thread_wait" }] }),
        callTool: async () => ({ structuredContent: this.wait }),
        mapError: (error) => (error instanceof Error ? error : new TransientError(String(error))),
      },
      input,
    );
  }

  async readThread(input: ThreadReadInput) {
    this.reads.push(input.threadId);
    this.onRead(input.threadId);
    if (this.read instanceof Error) throw this.read;
    const { history } = this;
    if (history) {
      const pages: Array<number | undefined> = [];
      this.pagesRead.push(pages);
      return requestThreadRead(
        {
          listTools: async () => ({ tools: [PAGED_READ_TOOL] }),
          callTool: async ({ arguments: args }) => {
            const before = args.beforePosition as number | undefined;
            pages.push(before);
            return { structuredContent: { ...(this.read as object), ...livePage(history.items, history.size, before) } };
          },
          mapError: (error) => error as Error,
        },
        input,
      );
    }
    const view = parseThreadRead(this.read);
    return view ? { available: true as const, view } : { available: false as const };
  }

  async listThreads() {
    return { available: true as const, threads: parseThreadList({ threads: this.threads }, ENV_ID) };
  }

  async close(): Promise<void> {}
}

export class Bridge {
  readonly t3 = new FakeT3();
  readonly posts: Post[] = [];
  readonly lines: string[] = [];
  readonly sleeps: number[] = [];
  readonly config: Config;
  readonly dir: string;
  store: Store;
  now = START;

  constructor(dir: string, config: Partial<Config>) {
    this.dir = dir;
    this.config = {
      t3McpUrl: "https://example.invalid/mcp",
      oauthTokenPath: join(dir, "tokens.json"),
      oauthCallbackPort: 9,
      oauthRedirectUrl: "http://127.0.0.1:9/callback",
      oauthTimeoutMs: 1000,
      webhookUrl: "https://example.invalid/hook",
      webhookSecret: "fixture-secret",
      databasePath: join(dir, "wake.sqlite"),
      registryPath: join(dir, "registry.json"),
      filteredLogPath: join(dir, "logs", "filtered.log"),
      environmentId: ENV_ID,
      whitelist: { environmentIds: [], threadIds: [], runIds: [] },
      workflowRunIds: [],
      pollIntervalMs: 3000,
      pollMinIntervalMs: 1000,
      pollMaxEvents: 50,
      pollMaxAgeMs: null,
      includeSubagentChildren: false,
      maxSendsPerHour: 1000,
      mcpRequestTimeoutMs: 1000,
      webhookTimeoutMs: 1000,
      webhookTargets: {},
      webhookTargetByProject: {},
      webhookTargetByEnvironment: {},
      enrollment: { projectIds: [], titlePrefixes: [], environmentIds: [] },
      autoUnregister: false,
      autoEnrollIntervalMs: 0,
      outboxMaxAttempts: 5,
      startupReconnectMaxAttempts: 0,
      reauthAlertEnabled: false,
      retentionDays: 30,
      ...config,
    };
    this.store = new Store(this.config.databasePath);
    this.store.setBootstrapped(new Date(START).toISOString());
  }

  register(threadId = PARENT, extra: Partial<Parameters<Store["upsertRegistration"]>[0]> = {}): void {
    const base = emptyRegistration({
      environmentId: ENV_ID,
      threadId,
      runId: null,
      projectId: PROJECT_ID,
      title: "fixture",
      link: null,
      registeredAt: new Date(START).toISOString(),
    });
    this.store.upsertRegistration({ ...base, snapshotted: true, ...extra });
  }

  /** Queue pages, run whole cycles, and return only the wakes those cycles posted. */
  async cycle(pages: Page[] = [], maxCycles = 1, signal?: AbortSignal): Promise<Post[]> {
    this.t3.pages.push(...pages);
    const before = this.posts.length;
    await runCycles({
      config: this.config,
      session: this.t3,
      store: this.store,
      clock: {
        now: () => this.now,
        sleep: async (ms) => {
          this.sleeps.push(ms);
          this.now += ms;
        },
      },
      log: createLogger([], (line) => this.lines.push(line)),
      fetchImpl: async (_url, init) => {
        this.posts.push(JSON.parse(String(init?.body)) as Post);
        return new Response("{}", { status: 200 });
      },
      maxCycles,
      signal,
    });
    return this.posts.slice(before);
  }

  settle(event: PollEvent, maxCycles = 1): Promise<Post[]> {
    return this.cycle([{ type: "thread.run_settled", events: [event] }], maxCycles);
  }

  /** Restart on the same database, after an optional change made while the process is down. */
  reopen(whileDown: () => void = () => undefined): void {
    this.store.close();
    whileDown();
    this.store = new Store(this.config.databasePath);
  }

  held() {
    return this.store.listHeldWorkstreams();
  }

  logged(pattern: RegExp): boolean {
    return this.lines.some((line) => pattern.test(line));
  }
}

export async function withBridge(
  use: (bridge: Bridge) => Promise<void>,
  config: Partial<Config> = {},
): Promise<void> {
  const dir = await mkdtemp(join(tmpdir(), "t3-wake-settle-"));
  const bridge = new Bridge(dir, config);
  try {
    await use(bridge);
  } finally {
    bridge.store.close();
    await rm(dir, { recursive: true, force: true });
  }
}
