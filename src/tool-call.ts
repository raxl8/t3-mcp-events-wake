import { THREAD_WAIT_TOOL } from "./protocol.ts";
import { ReauthRequiredError, TransientError, type ThreadWaitInput, type ThreadWaitResult } from "./session.ts";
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
