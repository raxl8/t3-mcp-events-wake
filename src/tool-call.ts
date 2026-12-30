import {
  earlierItemsPosition,
  earlierPositionForRuns,
  errorForRun,
  parseThreadRead,
  withRunErrors,
  withSecretRequests,
} from "./domain.ts";
import { THREAD_READ_TOOL, THREAD_WAIT_TOOL, schemaHasInput, threadReadArguments } from "./protocol.ts";
import {
  ReauthRequiredError,
  TransientError,
  type ThreadReadInput,
  type ThreadReadResult,
  type ThreadWaitInput,
  type ThreadWaitResult,
} from "./session.ts";
import { parseThreadWait } from "./workstream.ts";

export type ToolResult = {
  structuredContent?: unknown;
  content?: Array<{ type?: string; text?: string }>;
  isError?: boolean;
};

function textContent(result: ToolResult): string | undefined {
  return result.content?.find((block) => block.type === "text")?.text;
}

export function toolPayload(result: ToolResult): unknown {
  if (result.structuredContent !== undefined) return result.structuredContent;
  const text = textContent(result);
  if (!text) return undefined;
  try {
    return JSON.parse(text) as unknown;
  } catch {
    return undefined;
  }
}

const UNSUPPORTED =
  /method not found|unknown tool|tool\b.*\bnot (?:found|available)|(?:unknown|unsupported|unrecognized|unexpected|invalid) (?:parameter|argument|key|property)/i;

function isUnsupported(raw: unknown, mapped: Error): boolean {
  const code = raw !== null && typeof raw === "object" && "code" in raw ? raw.code : undefined;
  return code === -32601 || UNSUPPORTED.test(mapped.message);
}

const MAX_THREAD_READ_EXTRA_PAGES = 4;
/** A failed run can be several turns back, so the search for its reason goes further. */
const MAX_ERROR_LOOKUP_EXTRA_PAGES = 8;

/**
 * Read a thread. While a run is active, also read older pages of its items,
 * because a secret card can wait behind more activity than one page holds.
 * `errorRunIds` also reads older pages until each of those runs has its reason. A
 * first page that fails throws the error as it came. An older page that fails
 * ends the search and keeps what was read, unless T3 wants a new sign-in.
 */
export async function requestThreadRead(
  rpc: {
    listTools(): Promise<{ tools?: Array<{ name?: string; inputSchema?: unknown }> }>;
    callTool(params: { name: string; arguments: Record<string, unknown> }): Promise<ToolResult>;
    mapError(error: unknown): Error;
  },
  input: ThreadReadInput,
): Promise<ThreadReadResult> {
  const listed = await rpc.listTools();
  const tool = listed.tools?.find((item) => item.name === THREAD_READ_TOOL);
  if (!tool) return { available: false };
  const readPage = async (beforePosition?: number) =>
    toolPayload(
      await rpc.callTool({
        name: THREAD_READ_TOOL,
        arguments: threadReadArguments(tool.inputSchema, { ...input, beforePosition }),
      }),
    );
  let payload = await readPage();
  const view = parseThreadRead(payload);
  if (!view) return { available: false };
  const { activeRunId } = view;
  const { errorRunIds = [] } = input;
  const maxPages = Math.max(
    activeRunId !== null ? MAX_THREAD_READ_EXTRA_PAGES : 0,
    errorRunIds.length > 0 ? MAX_ERROR_LOOKUP_EXTRA_PAGES : 0,
  );
  if (maxPages === 0 || !schemaHasInput(tool.inputSchema, "beforePosition")) return { available: true, view };

  let { pendingRequests, runErrors = [] } = view;
  let previous = Number.POSITIVE_INFINITY;
  for (let page = 0; page < maxPages; page += 1) {
    const found = { ...view, runErrors };
    const missingRunIds = errorRunIds.filter((runId) => errorForRun(found, runId) === undefined);
    const activePosition =
      activeRunId !== null && page < MAX_THREAD_READ_EXTRA_PAGES ? earlierItemsPosition(payload, activeRunId) : null;
    const position = activePosition ?? earlierPositionForRuns(payload, input.threadId, missingRunIds);
    if (position === null || position >= previous) break;
    previous = position;
    try {
      payload = await readPage(position);
    } catch (error) {
      const mapped = rpc.mapError(error);
      if (mapped instanceof ReauthRequiredError) throw mapped;
      break;
    }
    const older = parseThreadRead(payload);
    runErrors = withRunErrors(older?.runErrors ?? [], runErrors);
    pendingRequests = withSecretRequests(
      pendingRequests,
      (older?.pendingRequests ?? []).filter((request) => request.kind === "secret_request"),
    );
  }
  return { available: true, view: { ...view, pendingRequests, ...(runErrors.length > 0 ? { runErrors } : {}) } };
}

/** Ask T3 whether a thread and its delegated work settled. Only a re-authorization failure throws. */
export async function requestThreadWait(
  rpc: {
    listTools(): Promise<{ tools?: Array<{ name?: string }> }>;
    callTool(params: { name: string; arguments: Record<string, unknown> }): Promise<ToolResult>;
    mapError(error: unknown): Error;
  },
  input: ThreadWaitInput,
): Promise<ThreadWaitResult> {
  try {
    const listed = await rpc.listTools();
    if (listed.tools?.some((tool) => tool.name === THREAD_WAIT_TOOL) !== true) {
      return { available: false, reason: "unsupported", message: "t3_thread_wait is unavailable" };
    }
    const result = await rpc.callTool({
      name: THREAD_WAIT_TOOL,
      arguments: {
        environmentId: input.environmentId,
        threadId: input.threadId,
        untilDelegatedWorkSettled: true,
        timeoutMs: input.timeoutMs,
        ...(input.runId ? { runId: input.runId } : {}),
      },
    });
    if (result.isError === true) {
      return {
        available: false,
        reason: "error",
        transient: false,
        message: textContent(result) ?? "t3_thread_wait returned an error",
      };
    }
    const view = parseThreadWait(toolPayload(result));
    if (!view) {
      // Counted like any failed check, so a server that keeps answering this way reaches the fallback.
      return { available: false, reason: "error", transient: true, message: "invalid t3_thread_wait payload" };
    }
    return { available: true, view };
  } catch (error) {
    const mapped = rpc.mapError(error);
    if (mapped instanceof ReauthRequiredError) throw mapped;
    if (mapped instanceof TransientError) {
      return { available: false, reason: "error", transient: true, message: mapped.message };
    }
    if (isUnsupported(error, mapped)) return { available: false, reason: "unsupported", message: mapped.message };
    return { available: false, reason: "error", transient: false, message: mapped.message };
  }
}
