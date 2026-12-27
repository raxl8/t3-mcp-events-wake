import { appendFileSync, mkdirSync } from "node:fs";
import { dirname } from "node:path";

import { DEFAULT_BRIDGE_WAKE_FILTER, DEFAULT_SNAPSHOT_WAKE_MAX_AGE_MS, type Config } from "./config.ts";
import type { Wake } from "./domain.ts";

const PR_OPEN_OR_MERGE = /\b(opened|merged)\b/i;
const NEEDS_ALEXIAN = /NEEDS ALEXIAN/i;

/** Flag a wake whose source event or thread text asks for Alexian. A flagged wake is never filtered. */
export function markNeedsAlexian(wake: Wake, raw: unknown): void {
  if (NEEDS_ALEXIAN.test(JSON.stringify(raw) ?? "")) wake.body.needsAlexian = true;
}

export function isFilteredWatch(config: Config, body: Wake["body"]): boolean {
  return (
    (config.bridgeWakeFilter ?? DEFAULT_BRIDGE_WAKE_FILTER) === "meaningful" &&
    body.eventType === "pr.watch_wake" &&
    !PR_OPEN_OR_MERGE.test(body.summary) &&
    body.needsAlexian !== true
  );
}

/** A settle found by snapshot recovery long after the run ended. It is history, not news. */
export function isStaleSnapshotSettle(config: Config, body: Wake["body"], nowMs: number): boolean {
  const maxAgeMs = config.snapshotWakeMaxAgeMs ?? DEFAULT_SNAPSHOT_WAKE_MAX_AGE_MS;
  if (maxAgeMs <= 0 || body.source !== "snapshot" || body.eventType !== "thread.run_settled") return false;
  // An unreadable date gives NaN, which is never greater, so the wake is kept.
  return nowMs - Date.parse(body.occurredAt) > maxAgeMs;
}

export function logFiltered(config: Config, now: string, body: Wake["body"], reason: string): void {
  const path = config.filteredLogPath;
  if (!path) return;
  const entry = {
    timestamp: now,
    threadId: body.threadId,
    eventType: body.eventType,
    reason,
    summary: body.eventType === "pr.watch_wake" ? body.summary.slice(0, 300) : `run ${body.runId ?? "unknown"}`,
    needsAlexian: body.needsAlexian === true,
  };
  try {
    mkdirSync(dirname(path), { recursive: true });
    appendFileSync(path, `${JSON.stringify(entry)}\n`, { mode: 0o600 });
  } catch {
    // The drop log is a convenience. A full or read-only disk must not stop the loop.
  }
}
