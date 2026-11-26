/** Milliseconds a `Retry-After` header asks for (delta-seconds or HTTP date); 0 when absent or unparsable. */
function retryAfterMs(header: string | null, now: Date): number {
  if (!header) return 0;
  const v = header.trim();
  if (/^\d+$/.test(v)) return Number(v) * 1000;
  const at = Date.parse(v);
  return Number.isNaN(at) ? 0 : Math.max(0, at - now.getTime());
}

/** Wait before retry number `attempt` (0-based): full jitter, but never less than Retry-After, never more than `capMs`. */
export function backoffMs(
  attempt: number,
  baseMs: number,
  capMs: number,
  retryAfter: string | null,
  now: Date,
  random: () => number,
): number {
  const exp = Math.min(capMs, baseMs * 2 ** attempt);
  const wait = Math.floor(random() * exp);
  return Math.min(capMs, Math.max(wait, retryAfterMs(retryAfter, now)));
}
