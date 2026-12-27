function safeDecodeURIComponent(value: string): string | null {
  try {
    return decodeURIComponent(value);
  } catch {
    return null;
  }
}

/** The run's ordinal when `runId` is a run of `threadId`, raw or URL-encoded. Null for any other run. */
export function parseRunOrdinalForThread(threadId: string, runId: string): number | null {
  const match = /^run:(.+):ordinal:([1-9]\d*)$/.exec(runId);
  const segment = match?.[1];
  // "run:thread:ordinal:1" is the long form with its thread id missing, not a run of a thread named "thread".
  if (!segment || segment === "thread") return null;
  // A thread id can itself start with "thread:", so the short form is tried as well as the long one.
  const embedded = segment.startsWith("thread:") ? [segment, segment.slice("thread:".length)] : [segment];
  const owned = embedded.some((id) => id === threadId || safeDecodeURIComponent(id) === threadId);
  if (!owned) return null;
  const ordinal = Number(match[2]);
  return Number.isSafeInteger(ordinal) ? ordinal : null;
}

export function sameRunId(left: string, right: string): boolean {
  if (left === right) return true;
  const decoded = safeDecodeURIComponent(left);
  return decoded !== null && decoded === safeDecodeURIComponent(right);
}

/** One spelling for every form of a run id the thread owns. Any other id is returned as it is. */
export function canonicalRunIdKey(threadId: string, runId: string): string {
  const ordinal = parseRunOrdinalForThread(threadId, runId);
  return ordinal === null ? runId : `run:thread:${encodeURIComponent(threadId)}:ordinal:${ordinal}`;
}

/** The later of two runs of a thread. A run the thread owns wins over one it does not. */
export function maxOwnedRunId(threadId: string, left: string | null, right: string | null): string | null {
  const leftOrdinal = left === null ? null : parseRunOrdinalForThread(threadId, left);
  const rightOrdinal = right === null ? null : parseRunOrdinalForThread(threadId, right);
  if (leftOrdinal === null && rightOrdinal === null) return right ?? left;
  if (leftOrdinal === null) return right;
  if (rightOrdinal === null) return left;
  return rightOrdinal > leftOrdinal ? right : left;
}
